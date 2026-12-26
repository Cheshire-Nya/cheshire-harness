//! 统一 axum HTTP 服务器：
//! - `/health` & `/api/telemetry` & `/api/events` (SSE) — 供外部监控面板与调试台监控
//! - `/api/chat` & `/api/sessions` (`GET/DELETE/compact`) & `/api/config/tunables` & `/api/jobs` & `/api/awareness`
//! - `/.well-known/agent-card.json` & `/.well-known/agent.json` & `/a2a/v1` — 100% 兼容 OpenClaw A2A
//! - `/webhooks/event` — 外部哨兵事件（ambient 静默环境感知 / active 立即唤醒）

use crate::a2a::{A2aState, handle_a2a_rpc, handle_agent_card};
use crate::browser_api::{
    handle_browser_action, handle_browser_activate_tab, handle_browser_close_tab,
    handle_browser_new_tab, handle_browser_screenshot, handle_browser_status, handle_browser_ws,
};
use crate::control_api::{
    handle_approve_ticket_v2, handle_browse_memories, handle_compute_probe, handle_create_reminder,
    handle_delete_memory_chunk, handle_diagnostics, handle_get_config_toml, handle_get_full_config,
    handle_get_skill_content, handle_list_approvals_v2, handle_list_skills, handle_list_tools,
    handle_list_workspace_files, handle_manage_security_users, handle_memory_stats,
    handle_mutate_cron, handle_patch_full_config, handle_patch_security_rules,
    handle_read_workspace_file, handle_reload_config, handle_revoke_session_grant,
    handle_run_cron_now, handle_sync_memory, handle_toggle_tool, handle_write_workspace_file,
};
use crate::web_console::CONSOLE_HTML;
use anyhow::Result;
use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{Html, IntoResponse};
use axum::routing::{delete, get, post};
use axum::{Json, Router};
use base64::Engine;
use base64::engine::general_purpose::STANDARD as B64;
use cheshire_companion::{CompanionRuntime, trigger_heartbeat_once};
use cheshire_core::{ComputeGuard, InboundAttachment, InboundMessage, ReminderStore, SessionStore};
use cheshire_memory::SqliteMemoryStore;
use cheshire_tools::JobManager;
use chrono::Utc;
use futures_util::stream::Stream;
use serde::Deserialize;
use serde_json::{Value, json};
use std::convert::Infallible;
use std::sync::Arc;
use tokio_util::sync::CancellationToken;
use tower_http::cors::CorsLayer;
use tracing::{info, warn};
use uuid::Uuid;

#[derive(Clone)]
pub struct AppState {
    pub runtime: Arc<CompanionRuntime>,
    pub memory: Arc<SqliteMemoryStore>,
    pub store: Arc<dyn SessionStore>,
    pub reminders: Arc<dyn ReminderStore>,
    pub jobs: Arc<JobManager>,
    pub compute_guard: Arc<ComputeGuard>,
    pub shutdown: CancellationToken,
}

pub async fn serve_http(
    runtime: Arc<CompanionRuntime>,
    memory: Arc<SqliteMemoryStore>,
    jobs: Arc<JobManager>,
    compute_guard: Arc<ComputeGuard>,
    shutdown: CancellationToken,
) -> Result<()> {
    let cfg = runtime.config().snapshot().await;
    let bind_addr = cfg.server.bind.clone();
    let base_path = cfg.server.base_path.trim().trim_end_matches('/').to_string();

    let a2a = A2aState::new(Arc::clone(&runtime));
    let store: Arc<dyn SessionStore> = memory.clone();
    let reminders: Arc<dyn ReminderStore> = memory.clone();
    let app_state = AppState {
        runtime: Arc::clone(&runtime),
        memory,
        store,
        reminders,
        jobs,
        compute_guard,
        shutdown: shutdown.clone(),
    };

    let api_router = Router::new()
        .route("/health", get(handle_health))
        .route("/api/telemetry", get(handle_telemetry))
        .route("/api/events", get(handle_sse))
        .route("/api/sessions", get(handle_list_sessions))
        .route("/api/sessions/{id}", get(handle_get_session))
        .route("/api/sessions/{id}", delete(handle_clear_session))
        .route("/api/sessions/{id}/compact", post(handle_compact_session))
        .route("/api/reminders", get(handle_list_reminders).post(handle_create_reminder))
        .route("/api/reminders/{id}", delete(handle_cancel_reminder))
        .route("/api/cron", post(handle_mutate_cron))
        .route("/api/cron/run", post(handle_run_cron_now))
        .route("/api/approvals", get(handle_list_approvals_v2))
        .route("/api/approvals/{id}/approve", post(handle_approve_ticket_v2))
        .route("/api/approvals/{id}/reject", post(handle_reject_ticket))
        .route("/api/approvals/session-grants", delete(handle_revoke_session_grant))
        .route("/api/security/audit", get(handle_security_audit))
        .route("/api/security/users", get(handle_security_users).post(handle_manage_security_users))
        .route("/api/security/rules", post(handle_patch_security_rules))
        .route("/api/security/compute", get(handle_compute_probe))
        .route("/api/config", get(handle_get_full_config).post(handle_patch_full_config))
        .route("/api/config/toml", get(handle_get_config_toml))
        .route("/api/config/reload", post(handle_reload_config))
        .route("/api/config/tunables", get(handle_get_tunables).post(handle_set_tunables))
        .route("/api/diagnostics", get(handle_diagnostics))
        .route("/api/tools", get(handle_list_tools))
        .route("/api/tools/toggle", post(handle_toggle_tool))
        .route("/api/skills", get(handle_list_skills))
        .route("/api/skills/{name}", get(handle_get_skill_content))
        .route("/api/memory/stats", get(handle_memory_stats))
        .route("/api/memory/chunks", get(handle_browse_memories))
        .route("/api/memory/chunks/{id}", delete(handle_delete_memory_chunk))
        .route("/api/memory/sync", post(handle_sync_memory))
        .route("/api/workspace/files", get(handle_list_workspace_files))
        .route("/api/workspace/file", get(handle_read_workspace_file).post(handle_write_workspace_file))
        .route("/api/hooks/heartbeat", post(handle_trigger_heartbeat))
        .route("/api/awareness", get(handle_get_awareness).delete(handle_clear_awareness))
        .route("/api/jobs", get(handle_list_jobs))
        .route("/api/chat", post(handle_console_chat))
        .route("/api/browser/status", get(handle_browser_status))
        .route("/api/browser/tabs/new", post(handle_browser_new_tab))
        .route("/api/browser/tabs/{id}/activate", post(handle_browser_activate_tab))
        .route("/api/browser/tabs/{id}", delete(handle_browser_close_tab))
        .route("/api/browser/tabs/{id}/screenshot", get(handle_browser_screenshot))
        .route("/api/browser/tabs/{id}/action", post(handle_browser_action))
        .route("/ws/browser", get(handle_browser_ws))
        .route("/webhooks/event", post(handle_webhook_event))
        .route("/", get(handle_console_html))
        .route("/console", get(handle_console_html))
        .with_state(app_state);

    let a2a_router = Router::new()
        .route("/.well-known/agent-card.json", get(handle_agent_card))
        .route("/.well-known/agent.json", get(handle_agent_card))
        .route("/a2a/v1", post(handle_a2a_rpc))
        .with_state(a2a);

    let mut router = Router::new().merge(api_router.clone()).merge(a2a_router);
    if !base_path.is_empty() && base_path.starts_with('/') {
        router = router.nest(&base_path, api_router);
    }
    let router = router.layer(CorsLayer::permissive());

    let listener = tokio::net::TcpListener::bind(&bind_addr).await?;
    info!(addr = %bind_addr, base_path = %base_path, "Cheshire Harness HTTP 服务已启动");

    let sd_server = shutdown.clone();
    let mut server_task = tokio::spawn(async move {
        axum::serve(listener, router)
            .with_graceful_shutdown(async move {
                sd_server.cancelled().await;
            })
            .await
    });

    tokio::select! {
        res = &mut server_task => {
            res??;
        }
        _ = shutdown.cancelled() => {
            match tokio::time::timeout(std::time::Duration::from_secs(3), &mut server_task).await {
                Ok(Ok(Ok(()))) => info!("HTTP 服务已优雅关闭"),
                Ok(Ok(Err(e))) => return Err(e.into()),
                Ok(Err(join_err)) => warn!("HTTP 服务任务退出异常: {join_err}"),
                Err(_) => {
                    warn!("HTTP 优雅停机超过 3s（存在未关闭长连接），强制结束残余连接");
                    server_task.abort();
                }
            }
        }
    }
    Ok(())
}

async fn handle_health(State(st): State<AppState>) -> impl IntoResponse {
    let snap = st.runtime.engine().telemetry().snapshot().await;
    Json(json!({
        "ok": true,
        "service": "cheshire-harness",
        "version": env!("CARGO_PKG_VERSION"),
        "agent_id": snap.agent_id,
        "agent_name": snap.agent_name,
        "rss_mb": snap.rss_mb,
        "uptime_secs": snap.uptime_secs,
        "qqbot_connected": snap.qqbot_connected,
        "rerank_calls": snap.rerank_calls,
        "last_rerank_ms": snap.last_rerank_ms,
        "background_jobs_active": snap.background_jobs_active
    }))
}

async fn handle_telemetry(State(st): State<AppState>) -> impl IntoResponse {
    let snap = st.runtime.engine().telemetry().snapshot().await;
    Json(snap)
}

async fn handle_console_html(State(st): State<AppState>) -> impl IntoResponse {
    let cfg = st.runtime.config().snapshot().await;
    if !cfg.server.console_enabled {
        return (StatusCode::NOT_FOUND, Html("Console disabled")).into_response();
    }
    Html(CONSOLE_HTML).into_response()
}

async fn handle_sse(
    State(st): State<AppState>,
) -> Sse<impl Stream<Item = Result<Event, Infallible>>> {
    let mut rx = st.runtime.engine().telemetry().subscribe();
    let shutdown = st.shutdown.clone();
    let stream = async_stream(move |tx| async move {
        loop {
            tokio::select! {
                _ = shutdown.cancelled() => break,
                ev = rx.recv() => {
                    match ev {
                        Ok(ev) => {
                            if let Ok(json_str) = serde_json::to_string(&ev)
                                && tx.send(Ok(Event::default().data(json_str))).await.is_err()
                            {
                                break;
                            }
                        }
                        Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => continue,
                        Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
                    }
                }
            }
        }
    });
    Sse::new(stream).keep_alive(KeepAlive::default())
}

fn async_stream<F, Fut>(f: F) -> impl Stream<Item = Result<Event, Infallible>>
where
    F: FnOnce(tokio::sync::mpsc::Sender<Result<Event, Infallible>>) -> Fut,
    Fut: std::future::Future<Output = ()> + Send + 'static,
{
    let (tx, rx) = tokio::sync::mpsc::channel(64);
    tokio::spawn(f(tx));
    futures_util::stream::unfold(rx, |mut rx| async move {
        let item = rx.recv().await?;
        Some((item, rx))
    })
}

async fn handle_list_sessions(State(st): State<AppState>) -> impl IntoResponse {
    match st.store.list_sessions().await {
        Ok(list) => (StatusCode::OK, Json(json!({ "sessions": list }))),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "error": format!("{e:#}") })),
        ),
    }
}

async fn handle_get_session(
    State(st): State<AppState>,
    Path(id): Path<String>,
) -> impl IntoResponse {
    match st.store.load_messages(&id, 120).await {
        Ok(msgs) => (StatusCode::OK, Json(json!({ "session_id": id, "messages": msgs }))),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "error": format!("{e:#}") })),
        ),
    }
}

async fn handle_clear_session(
    State(st): State<AppState>,
    Path(id): Path<String>,
) -> impl IntoResponse {
    st.runtime
        .engine()
        .approvals()
        .revoke_session_grant(&id, None)
        .await;
    match st.store.clear_session(&id).await {
        Ok(_) => (StatusCode::OK, Json(json!({ "ok": true, "session_id": id }))),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "error": format!("{e:#}") })),
        ),
    }
}

async fn handle_compact_session(
    State(st): State<AppState>,
    Path(id): Path<String>,
) -> impl IntoResponse {
    match st.runtime.engine().compact_session_now(&id).await {
        Ok(dropped) => (
            StatusCode::OK,
            Json(json!({ "ok": true, "session_id": id, "dropped_messages": dropped })),
        ),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "error": format!("{e:#}") })),
        ),
    }
}

async fn handle_get_tunables(State(st): State<AppState>) -> impl IntoResponse {
    let cfg = st.runtime.config().snapshot().await;
    Json(json!({
        "debounce_ms": cfg.companion.debounce_ms,
        "debounce_max_ms": cfg.companion.debounce_max_ms,
        "stream_bubbles": cfg.companion.stream_bubbles,
        "idle_consolidate_enabled": cfg.companion.idle_consolidate_enabled,
        "rerank_min_score": cfg.memory.rerank_min_score,
        "recall_candidates": cfg.memory.recall_candidates,
        "recall_top_k": cfg.memory.recall_top_k
    }))
}

#[derive(Deserialize)]
struct UpdateTunablesRequest {
    debounce_ms: Option<u64>,
    debounce_max_ms: Option<u64>,
    stream_bubbles: Option<bool>,
    idle_consolidate_enabled: Option<bool>,
    rerank_min_score: Option<f64>,
}

async fn handle_set_tunables(
    State(st): State<AppState>,
    Json(req): Json<UpdateTunablesRequest>,
) -> impl IntoResponse {
    let res = st
        .runtime
        .config()
        .update_and_persist(|cfg| {
            if let Some(v) = req.debounce_ms {
                cfg.companion.debounce_ms = v.clamp(500, 30_000);
            }
            if let Some(v) = req.debounce_max_ms {
                cfg.companion.debounce_max_ms = v.clamp(cfg.companion.debounce_ms, 120_000);
            }
            if let Some(v) = req.stream_bubbles {
                cfg.companion.stream_bubbles = v;
            }
            if let Some(v) = req.idle_consolidate_enabled {
                cfg.companion.idle_consolidate_enabled = v;
            }
            if let Some(v) = req.rerank_min_score {
                cfg.memory.rerank_min_score = v.clamp(-20.0, 20.0);
            }
        })
        .await;
    match res {
        Ok(cfg) => (
            StatusCode::OK,
            Json(json!({
                "ok": true,
                "debounce_ms": cfg.companion.debounce_ms,
                "debounce_max_ms": cfg.companion.debounce_max_ms,
                "stream_bubbles": cfg.companion.stream_bubbles,
                "idle_consolidate_enabled": cfg.companion.idle_consolidate_enabled,
                "rerank_min_score": cfg.memory.rerank_min_score
            })),
        ),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "error": format!("{e:#}") })),
        ),
    }
}

async fn handle_trigger_heartbeat(State(st): State<AppState>) -> impl IntoResponse {
    let (woke, detail) = trigger_heartbeat_once(&st.runtime).await;
    Json(json!({ "ok": true, "woke": woke, "detail": detail }))
}

async fn handle_get_awareness(State(st): State<AppState>) -> impl IntoResponse {
    let items = st.runtime.engine().awareness().active_items().await;
    Json(json!({ "items": items }))
}

async fn handle_clear_awareness(State(st): State<AppState>) -> impl IntoResponse {
    st.runtime.engine().awareness().clear().await;
    Json(json!({ "ok": true }))
}

async fn handle_list_jobs(State(st): State<AppState>) -> impl IntoResponse {
    let jobs = st.jobs.list_jobs().await;
    Json(json!({ "jobs": jobs }))
}

#[derive(Deserialize)]
struct ListRemindersQuery {
    #[serde(default)]
    include_done: bool,
}

async fn handle_list_reminders(
    State(st): State<AppState>,
    Query(q): Query<ListRemindersQuery>,
) -> impl IntoResponse {
    match st.reminders.list_reminders(q.include_done).await {
        Ok(list) => (StatusCode::OK, Json(json!({ "reminders": list }))),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "error": format!("{e:#}") })),
        ),
    }
}

async fn handle_cancel_reminder(
    State(st): State<AppState>,
    Path(id): Path<String>,
) -> impl IntoResponse {
    match st.reminders.cancel_reminder(&id).await {
        Ok(ok) => (StatusCode::OK, Json(json!({ "ok": ok, "id": id }))),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "error": format!("{e:#}") })),
        ),
    }
}

async fn handle_reject_ticket(
    State(st): State<AppState>,
    Path(id): Path<String>,
) -> impl IntoResponse {
    let Some(ticket) = st.runtime.engine().approvals().take_by_id(&id).await else {
        return (
            StatusCode::NOT_FOUND,
            Json(json!({ "ok": false, "error": format!("未找到未过期的审批单 {id}") })),
        );
    };
    st.runtime
        .engine()
        .record_approval_rejection(&ticket, "console-owner")
        .await;
    (
        StatusCode::OK,
        Json(json!({ "ok": true, "id": ticket.id, "status": "rejected" })),
    )
}

#[derive(Deserialize)]
struct LimitQuery {
    #[serde(default = "default_audit_limit")]
    limit: usize,
}

fn default_audit_limit() -> usize {
    50
}

async fn handle_security_audit(
    State(st): State<AppState>,
    Query(q): Query<LimitQuery>,
) -> impl IntoResponse {
    let Some(store) = st.runtime.engine().security_store() else {
        return (StatusCode::OK, Json(json!({ "audits": [] })));
    };
    match store.list_security_audits(q.limit).await {
        Ok(audits) => (StatusCode::OK, Json(json!({ "audits": audits }))),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "error": format!("{e:#}") })),
        ),
    }
}

async fn handle_security_users(
    State(st): State<AppState>,
    Query(q): Query<LimitQuery>,
) -> impl IntoResponse {
    let cfg = st.runtime.config().snapshot().await;
    let known = match st.runtime.engine().security_store() {
        Some(store) => store.list_known_users(q.limit).await.unwrap_or_default(),
        None => Vec::new(),
    };
    Json(json!({
        "owner_ids": cfg.security.owner_ids,
        "trusted_user_ids": cfg.security.trusted_user_ids,
        "user_aliases": cfg.security.user_aliases,
        "known_users": known
    }))
}

#[derive(Deserialize)]
struct ConsoleChatRequest {
    #[serde(default = "default_console_session")]
    session_id: String,
    #[serde(default)]
    text: String,
    #[serde(default)]
    images: Vec<String>,
    #[serde(default)]
    channel: Option<String>,
    #[serde(default)]
    sender_id: Option<String>,
    #[serde(default)]
    mentioned_user_ids: Vec<String>,
}

fn default_console_session() -> String {
    "console:main".to_string()
}

async fn handle_console_chat(
    State(st): State<AppState>,
    Json(req): Json<ConsoleChatRequest>,
) -> impl IntoResponse {
    let attachments: Vec<InboundAttachment> = req
        .images
        .into_iter()
        .filter(|u| !u.trim().is_empty())
        .map(|url| InboundAttachment::ImageUrl { url })
        .collect();

    let channel = req.channel.unwrap_or_else(|| "console".into());
    let sender_id = req.sender_id.unwrap_or_else(|| "console-user".into());
    let mut meta = json!({ "source": if channel == "console" { "console" } else { "api_sim" } });
    if !req.mentioned_user_ids.is_empty() {
        meta["mentioned_user_ids"] = json!(req.mentioned_user_ids);
    }

    let inbound = InboundMessage {
        id: Uuid::new_v4().to_string(),
        channel,
        session_id: req.session_id,
        sender_id,
        sender_name: Some("控制台调试".into()),
        text: req.text,
        attachments,
        reply_meta: meta,
        quote: None,
        bypass_debounce: true,
        timestamp: Utc::now(),
    };

    match st.runtime.request(inbound, None).await {
        Ok(delivery) => {
            let voices: Vec<Value> = delivery
                .voice_audios
                .into_iter()
                .map(|(bytes, mime, text, instruct)| {
                    json!({
                        "text": text,
                        "instruct": instruct,
                        "mime": mime,
                        "audio_base64": B64.encode(bytes)
                    })
                })
                .collect();
            let images: Vec<Value> = delivery
                .outbound_images
                .into_iter()
                .map(|(bytes, mime, path, caption)| {
                    json!({
                        "path": path,
                        "caption": caption,
                        "mime": mime,
                        "image_base64": B64.encode(bytes)
                    })
                })
                .collect();
            (
                StatusCode::OK,
                Json(json!({
                    "reply": delivery.result.reply_text,
                    "bubbles": delivery.bubbles,
                    "reasoning": delivery.result.reasoning_text,
                    "voices": voices,
                    "images": images,
                    "steps": delivery.result.steps,
                    "ttft_ms": delivery.result.ttft_ms,
                    "total_ms": delivery.result.total_ms,
                    "prompt_tokens": delivery.result.prompt_tokens,
                    "completion_tokens": delivery.result.completion_tokens,
                    "cached_tokens": delivery.result.cached_tokens,
                    "frozen_prefix_sha256": delivery.result.frozen_prefix_sha256
                })),
            )
        }
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "error": format!("{e:#}") })),
        ),
    }
}

#[derive(Deserialize)]
struct WebhookEventRequest {
    source: String,
    /// "ambient"（默认，写入静默感知池不刷屏打扰）或 "active"（立即唤醒会话）
    #[serde(default = "default_webhook_mode")]
    mode: String,
    #[serde(default = "default_awareness_ttl")]
    ttl_secs: i64,
    #[serde(default)]
    session_id: Option<String>,
    text: String,
    #[serde(default)]
    images: Vec<String>,
}

fn default_webhook_mode() -> String {
    "ambient".to_string()
}
fn default_awareness_ttl() -> i64 {
    1800
}

/// 外部哨兵（抖音哨兵 / B站巡逻 / PC 活跃状态 / qq-client-bridge.py / 未来 MC Bot）统一事件口
async fn handle_webhook_event(
    State(st): State<AppState>,
    Json(req): Json<WebhookEventRequest>,
) -> impl IntoResponse {
    if req.mode != "active" {
        st.runtime
            .engine()
            .awareness()
            .push(req.source.clone(), req.text, req.ttl_secs)
            .await;
        return (
            StatusCode::ACCEPTED,
            Json(json!({ "ok": true, "mode": "ambient", "source": req.source })),
        );
    }

    let session_id = req
        .session_id
        .unwrap_or_else(|| format!("webhook:{}", req.source));
    let channel = session_id
        .split(':')
        .next()
        .unwrap_or("webhook")
        .to_string();
    let attachments = req
        .images
        .into_iter()
        .map(|url| InboundAttachment::ImageUrl { url })
        .collect();
    let inbound = InboundMessage {
        id: Uuid::new_v4().to_string(),
        channel,
        session_id: session_id.clone(),
        sender_id: req.source.clone(),
        sender_name: Some(req.source),
        text: req.text,
        attachments,
        reply_meta: json!({ "source": "webhook" }),
        quote: None,
        bypass_debounce: false,
        timestamp: Utc::now(),
    };
    match st.runtime.submit(inbound).await {
        Ok(_) => (
            StatusCode::ACCEPTED,
            Json(json!({ "ok": true, "mode": "active", "session_id": session_id })),
        ),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "ok": false, "error": format!("{e:#}") })),
        ),
    }
}
