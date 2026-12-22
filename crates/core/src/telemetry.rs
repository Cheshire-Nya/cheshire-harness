//! 实时运行态遥测与 SSE 事件广播（供内置 Web 调试台与 Cheshire Hub 消费）。

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::VecDeque;
use std::sync::Arc;
use tokio::sync::{RwLock, broadcast};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ToolTraceItem {
    pub timestamp: DateTime<Utc>,
    pub session_id: String,
    pub tool_name: String,
    pub duration_ms: u64,
    pub is_error: bool,
    pub preview: String,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct KvMetrics {
    pub frozen_prefix_sha256: String,
    pub memory_snapshot_sha256: String,
    pub prefix_hits: u64,
    pub prefix_misses: u64,
    pub last_prompt_tokens: usize,
    pub last_cached_tokens: usize,
    pub last_completion_tokens: usize,
    pub last_ttft_ms: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TelemetrySnapshot {
    pub agent_id: String,
    pub agent_name: String,
    pub started_at: DateTime<Utc>,
    pub uptime_secs: i64,
    pub rss_mb: f64,
    pub active_turns: usize,
    pub owner_active_turns: usize,
    pub total_turns: u64,
    pub interrupted_turns: u64,
    pub silent_heartbeats: u64,
    pub woken_heartbeats: u64,
    pub qqbot_connected: bool,
    pub qqbot_reconnects: u64,
    pub rerank_calls: u64,
    pub last_rerank_ms: u64,
    pub last_recall_candidates: usize,
    pub last_recall_kept: usize,
    pub last_vector_hits: usize,
    pub background_jobs_active: usize,
    pub idle_consolidations: u64,
    pub kv: KvMetrics,
    pub last_hook_state: Option<String>,
    pub recent_tools: Vec<ToolTraceItem>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "event", rename_all = "snake_case")]
pub enum TelemetryEvent {
    TurnStarted {
        session_id: String,
        channel: String,
        user_preview: String,
        timestamp: DateTime<Utc>,
    },
    ThinkingDelta {
        session_id: String,
        delta: String,
    },
    ContentDelta {
        session_id: String,
        delta: String,
    },
    ToolExecuted {
        trace: ToolTraceItem,
    },
    TurnFinished {
        session_id: String,
        ttft_ms: u64,
        total_ms: u64,
        prompt_tokens: usize,
        completion_tokens: usize,
        cached_tokens: usize,
        interrupted: bool,
    },
    Heartbeat {
        woke: bool,
        detail: String,
        timestamp: DateTime<Utc>,
    },
    ChannelStatus {
        channel: String,
        connected: bool,
        detail: String,
    },
    Custom {
        kind: String,
        payload: Value,
    },
}

struct TelemetryInner {
    agent_id: String,
    agent_name: String,
    started_at: DateTime<Utc>,
    active_turns: usize,
    owner_active_turns: usize,
    total_turns: u64,
    interrupted_turns: u64,
    silent_heartbeats: u64,
    woken_heartbeats: u64,
    qqbot_connected: bool,
    qqbot_reconnects: u64,
    rerank_calls: u64,
    last_rerank_ms: u64,
    last_recall_candidates: usize,
    last_recall_kept: usize,
    last_vector_hits: usize,
    background_jobs_active: usize,
    idle_consolidations: u64,
    kv: KvMetrics,
    last_hook_state: Option<String>,
    recent_tools: VecDeque<ToolTraceItem>,
}

pub struct TelemetryHub {
    inner: RwLock<TelemetryInner>,
    tx: broadcast::Sender<TelemetryEvent>,
}

impl TelemetryHub {
    pub fn new(agent_id: impl Into<String>, agent_name: impl Into<String>) -> Arc<Self> {
        let (tx, _) = broadcast::channel(512);
        Arc::new(Self {
            inner: RwLock::new(TelemetryInner {
                agent_id: agent_id.into(),
                agent_name: agent_name.into(),
                started_at: Utc::now(),
                active_turns: 0,
                owner_active_turns: 0,
                total_turns: 0,
                interrupted_turns: 0,
                silent_heartbeats: 0,
                woken_heartbeats: 0,
                qqbot_connected: false,
                qqbot_reconnects: 0,
                rerank_calls: 0,
                last_rerank_ms: 0,
                last_recall_candidates: 0,
                last_recall_kept: 0,
                last_vector_hits: 0,
                background_jobs_active: 0,
                idle_consolidations: 0,
                kv: KvMetrics::default(),
                last_hook_state: None,
                recent_tools: VecDeque::with_capacity(64),
            }),
            tx,
        })
    }

    pub fn subscribe(&self) -> broadcast::Receiver<TelemetryEvent> {
        self.tx.subscribe()
    }

    pub fn emit(&self, ev: TelemetryEvent) {
        let _ = self.tx.send(ev);
    }

    pub async fn record_turn_start(
        &self,
        session_id: &str,
        channel: &str,
        user_preview: &str,
        is_owner: bool,
    ) {
        let mut g = self.inner.write().await;
        g.active_turns += 1;
        if is_owner {
            g.owner_active_turns += 1;
        }
        g.total_turns += 1;
        drop(g);
        self.emit(TelemetryEvent::TurnStarted {
            session_id: session_id.to_string(),
            channel: channel.to_string(),
            user_preview: user_preview.chars().take(120).collect(),
            timestamp: Utc::now(),
        });
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn record_turn_end(
        &self,
        session_id: &str,
        ttft_ms: u64,
        total_ms: u64,
        prompt_tokens: usize,
        completion_tokens: usize,
        cached_tokens: usize,
        interrupted: bool,
        is_owner: bool,
    ) {
        let mut g = self.inner.write().await;
        g.active_turns = g.active_turns.saturating_sub(1);
        if is_owner {
            g.owner_active_turns = g.owner_active_turns.saturating_sub(1);
        }
        if interrupted {
            g.interrupted_turns += 1;
        }
        g.kv.last_ttft_ms = ttft_ms;
        g.kv.last_prompt_tokens = prompt_tokens;
        g.kv.last_completion_tokens = completion_tokens;
        g.kv.last_cached_tokens = cached_tokens;
        drop(g);
        self.emit(TelemetryEvent::TurnFinished {
            session_id: session_id.to_string(),
            ttft_ms,
            total_ms,
            prompt_tokens,
            completion_tokens,
            cached_tokens,
            interrupted,
        });
    }

    pub async fn record_prefix_hashes(&self, frozen_sha: &str, memory_sha: &str) {
        let mut g = self.inner.write().await;
        if !g.kv.frozen_prefix_sha256.is_empty() && g.kv.frozen_prefix_sha256 == frozen_sha {
            g.kv.prefix_hits += 1;
        } else {
            if !g.kv.frozen_prefix_sha256.is_empty() {
                g.kv.prefix_misses += 1;
            }
            g.kv.frozen_prefix_sha256 = frozen_sha.to_string();
        }
        g.kv.memory_snapshot_sha256 = memory_sha.to_string();
    }

    pub async fn record_tool_trace(&self, trace: ToolTraceItem) {
        let mut g = self.inner.write().await;
        if g.recent_tools.len() >= 50 {
            g.recent_tools.pop_front();
        }
        g.recent_tools.push_back(trace.clone());
        drop(g);
        self.emit(TelemetryEvent::ToolExecuted { trace });
    }

    pub async fn record_hook_state(&self, snapshot: String) {
        let mut g = self.inner.write().await;
        g.last_hook_state = Some(snapshot);
    }

    pub async fn record_heartbeat(&self, woke: bool, detail: String) {
        let mut g = self.inner.write().await;
        if woke {
            g.woken_heartbeats += 1;
        } else {
            g.silent_heartbeats += 1;
        }
        drop(g);
        self.emit(TelemetryEvent::Heartbeat {
            woke,
            detail,
            timestamp: Utc::now(),
        });
    }

    pub async fn record_rerank(
        &self,
        used_rerank: bool,
        duration_ms: u64,
        candidates: usize,
        kept: usize,
        vector_hits: usize,
    ) {
        let mut g = self.inner.write().await;
        if used_rerank {
            g.rerank_calls += 1;
            g.last_rerank_ms = duration_ms;
        }
        g.last_recall_candidates = candidates;
        g.last_recall_kept = kept;
        g.last_vector_hits = vector_hits;
    }

    pub async fn set_background_jobs_active(&self, active: usize) {
        self.inner.write().await.background_jobs_active = active;
    }

    pub async fn record_idle_consolidation(&self) {
        self.inner.write().await.idle_consolidations += 1;
    }

    pub async fn set_qqbot_status(&self, connected: bool, is_reconnect: bool, detail: String) {
        let mut g = self.inner.write().await;
        g.qqbot_connected = connected;
        if is_reconnect {
            g.qqbot_reconnects += 1;
        }
        drop(g);
        self.emit(TelemetryEvent::ChannelStatus {
            channel: "qqbot".to_string(),
            connected,
            detail,
        });
    }

    pub async fn snapshot(&self) -> TelemetrySnapshot {
        let g = self.inner.read().await;
        let uptime_secs = (Utc::now() - g.started_at).num_seconds().max(0);
        TelemetrySnapshot {
            agent_id: g.agent_id.clone(),
            agent_name: g.agent_name.clone(),
            started_at: g.started_at,
            uptime_secs,
            rss_mb: read_process_rss_mb(),
            active_turns: g.active_turns,
            owner_active_turns: g.owner_active_turns,
            total_turns: g.total_turns,
            interrupted_turns: g.interrupted_turns,
            silent_heartbeats: g.silent_heartbeats,
            woken_heartbeats: g.woken_heartbeats,
            qqbot_connected: g.qqbot_connected,
            qqbot_reconnects: g.qqbot_reconnects,
            rerank_calls: g.rerank_calls,
            last_rerank_ms: g.last_rerank_ms,
            last_recall_candidates: g.last_recall_candidates,
            last_recall_kept: g.last_recall_kept,
            last_vector_hits: g.last_vector_hits,
            background_jobs_active: g.background_jobs_active,
            idle_consolidations: g.idle_consolidations,
            kv: g.kv.clone(),
            last_hook_state: g.last_hook_state.clone(),
            recent_tools: g.recent_tools.iter().cloned().collect(),
        }
    }
}

/// 读取当前进程常驻物理内存（Linux `/proc/self/statm`，MB）
pub fn read_process_rss_mb() -> f64 {
    #[cfg(target_os = "linux")]
    {
        if let Ok(raw) = std::fs::read_to_string("/proc/self/statm")
            && let Some(rss_pages) = raw.split_whitespace().nth(1)
            && let Ok(pages) = rss_pages.parse::<u64>()
        {
            return (pages as f64 * 4096.0) / (1024.0 * 1024.0);
        }
    }
    0.0
}
