//! 双 Agent 群聊发言权协调器与 A2A 自动轮次预算护栏：
//! 防止多 Agent 同群或在 A2A 通道中互相回复陷入死循环，同时允许自然偶发吐槽与互动。

use cheshire_core::config::CompanionSection;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::Mutex;

pub struct TurnCoordinator {
    /// 群聊中最近一次由同伴 Bot 触发我方回复的时间
    group_peer_last: Mutex<HashMap<String, Instant>>,
    /// 每个 A2A context_id 在最近 10 分钟窗口内已自动交互的轮次数
    a2a_budgets: Mutex<HashMap<String, (u32, Instant)>>,
}

impl TurnCoordinator {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            group_peer_last: Mutex::new(HashMap::new()),
            a2a_budgets: Mutex::new(HashMap::new()),
        })
    }

    /// 群聊发言权判定：若发消息的是另一位同伴 Bot，则执行冷却保护防抢话刷屏
    pub async fn allow_group_message(
        &self,
        group_id: &str,
        sender_id: &str,
        cfg: &CompanionSection,
    ) -> bool {
        let is_peer_bot = cfg.peer_bot_ids.iter().any(|id| id == sender_id);
        if !is_peer_bot {
            return true;
        }
        let cooldown = Duration::from_secs(cfg.group_turn_cooldown_secs.max(3));
        let mut map = self.group_peer_last.lock().await;
        let now = Instant::now();
        if let Some(prev) = map.get(group_id)
            && now.duration_since(*prev) < cooldown
        {
            return false;
        }
        map.insert(group_id.to_string(), now);
        true
    }

    /// A2A 自动互聊轮次预算判定（每 10 分钟安静后自动重置计数）
    pub async fn allow_a2a_turn(&self, context_id: &str, max_auto_turns: u32) -> bool {
        if max_auto_turns == 0 {
            return true;
        }
        let mut map = self.a2a_budgets.lock().await;
        let now = Instant::now();
        let entry = map
            .entry(context_id.to_string())
            .or_insert((0, now));
        if now.duration_since(entry.1) > Duration::from_secs(600) {
            entry.0 = 0;
        }
        if entry.0 >= max_auto_turns {
            return false;
        }
        entry.0 += 1;
        entry.1 = now;
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn a2a_budget_caps_infinite_loops() {
        let coord = TurnCoordinator::new();
        assert!(coord.allow_a2a_turn("ctx-1", 2).await);
        assert!(coord.allow_a2a_turn("ctx-1", 2).await);
        assert!(!coord.allow_a2a_turn("ctx-1", 2).await);
    }
}
