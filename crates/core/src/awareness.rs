//! 静默环境感知池（Awareness Pool）：
//! 接收来自 B站巡逻、抖音哨兵、PC 活跃状态、深夜熬夜提醒等外部感知事件，
//! 不主动刷屏打扰用户，只在 TTL 有效期内静默注入下一轮对话或心跳的 Segment 3 尾部。

use chrono::{DateTime, Duration, Utc};
use serde::{Deserialize, Serialize};
use std::collections::VecDeque;
use std::sync::Arc;
use tokio::sync::RwLock;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AwarenessItem {
    pub source: String,
    pub summary: String,
    pub observed_at: DateTime<Utc>,
    pub expires_at: DateTime<Utc>,
}

pub struct AwarenessPool {
    items: RwLock<VecDeque<AwarenessItem>>,
    max_items: usize,
}

impl AwarenessPool {
    pub fn new(max_items: usize) -> Arc<Self> {
        Arc::new(Self {
            items: RwLock::new(VecDeque::with_capacity(max_items)),
            max_items: max_items.max(4),
        })
    }

    /// 写入一条环境感知事件；同 source 自动覆盖更新，避免重复堆积
    pub async fn push(&self, source: impl Into<String>, summary: impl Into<String>, ttl_secs: i64) {
        let source = source.into();
        let summary = summary.into().trim().to_string();
        if summary.is_empty() {
            return;
        }
        let now = Utc::now();
        let expires_at = now + Duration::seconds(ttl_secs.clamp(60, 86_400));
        let mut q = self.items.write().await;
        q.retain(|item| item.expires_at > now && item.source != source);
        while q.len() >= self.max_items {
            q.pop_front();
        }
        q.push_back(AwarenessItem {
            source,
            summary,
            observed_at: now,
            expires_at,
        });
    }

    /// 读取当前所有未过期的静默感知条目
    pub async fn active_items(&self) -> Vec<AwarenessItem> {
        let now = Utc::now();
        let mut q = self.items.write().await;
        q.retain(|item| item.expires_at > now);
        q.iter().cloned().collect()
    }

    pub async fn clear(&self) {
        self.items.write().await.clear();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn awareness_pool_dedups_by_source() {
        let pool = AwarenessPool::new(10);
        pool.push("pc_activity", "主人正在看调试台", 600).await;
        pool.push("pc_activity", "主人切去打游戏了", 600).await;
        pool.push("bili_duty", "B站收到 2 条新回复", 600).await;
        let items = pool.active_items().await;
        assert_eq!(items.len(), 2);
        assert!(items.iter().any(|i| i.summary.contains("打游戏")));
    }
}
