//! 100% 协议兼容 OpenClaw 的 A2A (/a2a/v1 & /.well-known/agent-card.json) 实现：
//! - JSON-RPC 2.0: SendMessage (message/send) / GetTask (tasks/get)
//! - 常量时间 SHA-256 Bearer Token 鉴权 + 滑动窗口速率限制 + 同步/异步 Task 状态机。

use axum::Json;
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::response::IntoResponse;
use cheshire_companion::CompanionRuntime;
use cheshire_core::InboundMessage;
use chrono::Utc;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::{Mutex, Notify};
use tracing::{info, warn};
use uuid::Uuid;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct A2aTaskStatus {
    pub state: String,
    pub timestamp: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub message: Option<Value>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct A2aTask {
    pub id: String,
    #[serde(rename = "contextId")]
    pub context_id: String,
    pub status: A2aTaskStatus,
    pub artifacts: Vec<Value>,
    pub history: Vec<Value>,
}

struct TaskEntry {
    task: A2aTask,
    owner_peer: String,
    notify: Arc<Notify>,
}

pub struct A2aState {
    runtime: Arc<CompanionRuntime>,
    tasks: Mutex<HashMap<String, TaskEntry>>,
    msg_key_index: Mutex<HashMap<String, String>>,
    rate_windows: Mutex<HashMap<String, VecDeque<Instant>>>,
}

impl A2aState {
    pub fn new(runtime: Arc<CompanionRuntime>) -> Arc<Self> {
        Arc::new(Self {
            runtime,
            tasks: Mutex::new(HashMap::new()),
            msg_key_index: Mutex::new(HashMap::new()),
            rate_windows: Mutex::new(HashMap::new()),
        })
    }

    async fn resolve_peer(&self, headers: &HeaderMap) -> Option<String> {
        let auth = headers
            .get(axum::http::header::AUTHORIZATION)?
            .to_str()
            .ok()?;
        let token = auth
            .strip_prefix("Bearer ")
            .or_else(|| auth.strip_prefix("bearer "))?
            .trim();
        if token.is_empty() {
            return None;
        }
        let incoming_hash = Sha256::digest(token.as_bytes());
        let cfg = self.runtime.config().snapshot().await;
        for (peer_name, peer_cfg) in &cfg.channels.a2a.peers {
            let expected_hash = Sha256::digest(peer_cfg.token.as_bytes());
            if constant_time_eq(&incoming_hash, &expected_hash) {
                return Some(peer_name.clone());
            }
        }
        None
    }

    async fn check_rate_limit(&self, peer: &str, limit_per_min: u32) -> bool {
        if limit_per_min == 0 {
            return false;
        }
        let now = Instant::now();
        let mut windows = self.rate_windows.lock().await;
        let q = windows.entry(peer.to_string()).or_default();
        while let Some(&front) = q.front() {
            if now.duration_since(front) >= Duration::from_secs(60) {
                q.pop_front();
            } else {
                break;
            }
        }
        if q.len() >= limit_per_min as usize {
            return true;
        }
        q.push_back(now);
        false
    }

    async fn create_or_get_task(
        &self,
        peer: &str,
        context_id: String,
        message_id: &str,
    ) -> (A2aTask, Arc<Notify>, bool) {
        let dedup_key = format!("{peer}:{message_id}");
        let mut idx = self.msg_key_index.lock().await;
        let mut tasks = self.tasks.lock().await;

        if let Some(existing_id) = idx.get(&dedup_key)
            && let Some(entry) = tasks.get(existing_id)
        {
            return (entry.task.clone(), Arc::clone(&entry.notify), false);
        }

        // 控制内存上限，防止长期运行任务表无限增长
        if tasks.len() > 2000 {
            let keys_to_drop: Vec<String> = tasks.keys().take(400).cloned().collect();
            for k in keys_to_drop {
                tasks.remove(&k);
            }
            idx.retain(|_, v| tasks.contains_key(v));
        }

        let task = A2aTask {
            id: Uuid::new_v4().to_string(),
            context_id,
            status: A2aTaskStatus {
                state: "TASK_STATE_WORKING".into(),
                timestamp: Utc::now().to_rfc3339(),
                message: None,
            },
            artifacts: Vec::new(),
            history: Vec::new(),
        };
        let notify = Arc::new(Notify::new());
        idx.insert(dedup_key, task.id.clone());
        tasks.insert(
            task.id.clone(),
            TaskEntry {
                task: task.clone(),
                owner_peer: peer.to_string(),
                notify: Arc::clone(&notify),
            },
        );
        (task, notify, true)
    }

    async fn complete_task(&self, task_id: &str, reply_text: &str) {
        let mut tasks = self.tasks.lock().await;
        if let Some(entry) = tasks.get_mut(task_id) {
            let trimmed = reply_text.trim();
            if !trimmed.is_empty() {
                entry.task.artifacts = vec![json!({
                    "artifactId": Uuid::new_v4().to_string(),
                    "parts": [{ "text": trimmed }]
                })];
                entry.task.status = A2aTaskStatus {
                    state: "TASK_STATE_COMPLETED".into(),
                    timestamp: Utc::now().to_rfc3339(),
                    message: None,
                };
            } else {
                entry.task.status = A2aTaskStatus {
                    state: "TASK_STATE_COMPLETED".into(),
                    timestamp: Utc::now().to_rfc3339(),
                    message: Some(json!({
                        "messageId": Uuid::new_v4().to_string(),
                        "contextId": entry.task.context_id,
                        "role": "ROLE_AGENT",
                        "parts": [{ "text": "Agent completed without reply text" }]
                    })),
                };
            }
            entry.notify.notify_waiters();
        }
    }

    async fn fail_task(&self, task_id: &str, err_msg: &str) {
        let mut tasks = self.tasks.lock().await;
        if let Some(entry) = tasks.get_mut(task_id) {
            entry.task.status = A2aTaskStatus {
                state: "TASK_STATE_FAILED".into(),
                timestamp: Utc::now().to_rfc3339(),
                message: Some(json!({
                    "messageId": Uuid::new_v4().to_string(),
                    "contextId": entry.task.context_id,
                    "role": "ROLE_AGENT",
                    "parts": [{ "text": err_msg }]
                })),
            };
            entry.notify.notify_waiters();
        }
    }

    async fn get_task(&self, task_id: &str, peer: &str) -> Option<A2aTask> {
        let tasks = self.tasks.lock().await;
        tasks
            .get(task_id)
            .filter(|e| e.owner_peer == peer)
            .map(|e| e.task.clone())
    }
}

/// GET /.well-known/agent-card.json & /.well-known/agent.json
pub async fn handle_agent_card(
    State(state): State<Arc<A2aState>>,
    headers: HeaderMap,
) -> impl IntoResponse {
    let cfg = state.runtime.config().snapshot().await;
    let host = headers
        .get("host")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("localhost");
    let proto = headers
        .get("x-forwarded-proto")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("http");
    let origin = cfg
        .channels
        .a2a
        .advertised_url
        .clone()
        .unwrap_or_else(|| format!("{proto}://{host}"));
    let url = format!("{}/a2a/v1", origin.trim_end_matches('/'));
    let exposed = if cfg.channels.a2a.expose_agents.is_empty() {
        vec![cfg.agent.id.clone()]
    } else {
        cfg.channels.a2a.expose_agents.clone()
    };

    let skills: Vec<Value> = exposed
        .iter()
        .map(|id| {
            json!({
                "id": id,
                "name": id,
                "description": format!("Cheshire Harness agent {id}."),
                "tags": ["cheshire-harness", "openclaw-compatible"]
            })
        })
        .collect();

    Json(json!({
        "name": cfg.agent.name,
        "description": "Cheshire Harness Rust agent gateway using the Agent2Agent protocol.",
        "supportedInterfaces": [{
            "url": url,
            "protocolBinding": "JSONRPC",
            "protocolVersion": "1.0"
        }],
        "version": env!("CARGO_PKG_VERSION"),
        "capabilities": {
            "streaming": false,
            "pushNotifications": false
        },
        "defaultInputModes": ["text/plain"],
        "defaultOutputModes": ["text/plain"],
        "skills": skills
    }))
}

/// POST /a2a/v1 (支持单条与批量 JSON-RPC 2.0)
pub async fn handle_a2a_rpc(
    State(state): State<Arc<A2aState>>,
    headers: HeaderMap,
    body: axum::body::Bytes,
) -> impl IntoResponse {
    let cfg = state.runtime.config().snapshot().await;
    if !cfg.channels.a2a.enabled {
        return (
            StatusCode::NOT_FOUND,
            Json(json!({ "error": "A2A channel is disabled" })),
        );
    }

    let Some(peer) = state.resolve_peer(&headers).await else {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({ "error": "Unauthorized; configure channels.a2a.peers with a matching Bearer token" })),
        );
    };

    let parsed: Value = match serde_json::from_slice(&body) {
        Ok(v) => v,
        Err(_) => {
            return (StatusCode::OK, Json(rpc_error(Value::Null, -32700, "Parse error")));
        }
    };

    if let Some(batch) = parsed.as_array() {
        if batch.is_empty() {
            return (
                StatusCode::OK,
                Json(rpc_error(Value::Null, -32600, "Invalid JSON-RPC request")),
            );
        }
        if batch.len() > 30 {
            return (
                StatusCode::OK,
                Json(rpc_error(Value::Null, -32000, "A2A batch exceeds the 30 request limit")),
            );
        }
        let mut results = Vec::with_capacity(batch.len());
        for item in batch {
            if let Some(resp) = process_single_rpc(&state, &peer, item).await {
                results.push(resp);
            }
        }
        return (StatusCode::OK, Json(Value::Array(results)));
    }

    match process_single_rpc(&state, &peer, &parsed).await {
        Some(resp) => (StatusCode::OK, Json(resp)),
        None => (StatusCode::OK, Json(Value::Null)),
    }
}

async fn process_single_rpc(state: &Arc<A2aState>, peer: &str, req: &Value) -> Option<Value> {
    let id = req.get("id").cloned().unwrap_or(Value::Null);
    let is_notification = req.get("id").is_none();
    let cfg = state.runtime.config().snapshot().await;

    if state
        .check_rate_limit(peer, cfg.channels.a2a.rate_limit_per_minute)
        .await
    {
        return if is_notification {
            None
        } else {
            Some(rpc_error(id, -32000, "Peer is rate limited"))
        };
    }

    let Some(method) = req.get("method").and_then(Value::as_str) else {
        return Some(rpc_error(id, -32600, "Invalid JSON-RPC request"));
    };
    let params = req.get("params").cloned().unwrap_or(Value::Null);

    let normalized = match method {
        "SendMessage" | "message/send" => "SendMessage",
        "GetTask" | "tasks/get" => "GetTask",
        "CancelTask" | "tasks/cancel" | "ListTasks" | "SendStreamingMessage" | "SubscribeToTask" => {
            return Some(rpc_error(
                id,
                -32004,
                "Unsupported operation; supported methods are SendMessage and GetTask",
            ));
        }
        _ => {
            return Some(rpc_error(id, -32601, &format!("Method not found: {method}")));
        }
    };

    if normalized == "GetTask" {
        let Some(task_id) = params.get("id").and_then(Value::as_str) else {
            return Some(rpc_error(id, -32602, "Invalid task params: id is required"));
        };
        return match state.get_task(task_id, peer).await {
            Some(task) => Some(json!({ "jsonrpc": "2.0", "id": id, "result": task })),
            None => Some(rpc_error(id, -32001, "Task not found")),
        };
    }

    // SendMessage
    let Some(message) = params.get("message") else {
        return Some(rpc_error(
            id,
            -32602,
            "Invalid SendMessage params: message and parts required",
        ));
    };
    let Some(parts) = message.get("parts").and_then(Value::as_array) else {
        return Some(rpc_error(
            id,
            -32602,
            "Invalid SendMessage params: message and parts required",
        ));
    };

    let text = extract_parts_text(parts);
    if text.trim().is_empty() {
        return Some(rpc_error(
            id,
            -32602,
            "Message must contain at least one usable text part",
        ));
    }

    let message_id = message
        .get("messageId")
        .and_then(Value::as_str)
        .map(ToString::to_string)
        .unwrap_or_else(|| Uuid::new_v4().to_string());
    let context_id = message
        .get("contextId")
        .and_then(Value::as_str)
        .map(ToString::to_string)
        .unwrap_or_else(|| format!("ctx-{}", Uuid::new_v4()));
    let return_immediately = params
        .get("configuration")
        .and_then(|c| c.get("returnImmediately"))
        .and_then(Value::as_bool)
        .unwrap_or(false);

    // A2A 自动互聊轮次护栏：防止双 Agent 夜间陷入无限互回
    if !state
        .runtime
        .coordinator()
        .allow_a2a_turn(&context_id, cfg.channels.a2a.max_auto_turns)
        .await
    {
        return Some(rpc_error(
            id,
            -32000,
            "A2A auto-turn budget reached for this context; cooling down to prevent ping-pong loops",
        ));
    }

    let (task, notify, is_new) = state
        .create_or_get_task(peer, context_id.clone(), &message_id)
        .await;

    if is_new {
        let st = Arc::clone(state);
        let peer_owned = peer.to_string();
        let tid = task.id.clone();
        let cid = context_id.clone();
        let mid = message_id.clone();
        tokio::spawn(async move {
            info!(peer = %peer_owned, task_id = %tid, "收到 A2A 入站消息，开始调度推理");
            let inbound = InboundMessage {
                id: mid,
                channel: "a2a".into(),
                session_id: format!("a2a:{peer_owned}:{cid}"),
                sender_id: peer_owned.clone(),
                sender_name: Some(format!("A2A:{peer_owned}")),
                text,
                attachments: Vec::new(),
                reply_meta: json!({ "peer": peer_owned, "task_id": tid }),
                quote: None,
                bypass_debounce: true,
                timestamp: Utc::now(),
            };
            match st.runtime.request(inbound, None).await {
                Ok(delivery) => {
                    st.complete_task(&tid, &delivery.result.reply_text).await;
                }
                Err(err) => {
                    warn!(task_id = %tid, "A2A 任务执行失败: {err:#}");
                    st.fail_task(&tid, &format!("{err:#}")).await;
                }
            }
        });
    }

    if !return_immediately {
        let wait_ms = cfg.channels.a2a.reply_timeout_ms;
        let _ = tokio::time::timeout(Duration::from_millis(wait_ms), notify.notified()).await;
    }

    let final_task = state.get_task(&task.id, peer).await.unwrap_or(task);
    if is_notification {
        None
    } else {
        Some(json!({
            "jsonrpc": "2.0",
            "id": id,
            "result": { "task": final_task }
        }))
    }
}

fn extract_parts_text(parts: &[Value]) -> String {
    let mut lines = Vec::new();
    for p in parts {
        if let Some(t) = p.get("text").and_then(Value::as_str) {
            lines.push(t.to_string());
        } else if let Some(data) = p.get("data") {
            lines.push(data.to_string());
        }
    }
    lines.join("\n")
}

fn rpc_error(id: Value, code: i32, message: &str) -> Value {
    json!({
        "jsonrpc": "2.0",
        "id": id,
        "error": {
            "code": code,
            "message": message
        }
    })
}

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (x, y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}
