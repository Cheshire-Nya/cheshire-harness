//! 调试与运维管控台完整后端接口（对标 OpenClaw Control UI 热配置与管理能力，严格只暴露 Cheshire Harness 真实已落地特性）：
//! - 全量脱敏配置读取与分区热保存（`GET/POST /api/config`）
//! - 三档权限审批（`Once / Session / Always`）、会话临时放行撤销、规则/信任名单增删与跨主机算力实时探测
//! - 工具矩阵查验与一键热启停、技能（`SKILL.md`）浏览
//! - 记忆分片检索/精准删除/同步 + 工作区引导/记忆/日记 Markdown 在线安全编辑
//! - 持久化定时提醒新建 + 静态 `[[cron]]` 可视化增删启停。

use crate::server::AppState;
use axum::Json;
use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::response::IntoResponse;
use cheshire_core::config::{A2aPeerConfig, McpServerConfig, QqGroupConfig};
use cheshire_core::kv_prompt::parse_timezone_offset_secs;
use cheshire_core::{
    ActorRole, AgentConfig, ApprovalScope, ComputeLoadLevel, CronJobConfig, InboundMessage,
    ReminderRecord, ReminderStore, check_outbound_target, check_sensitive_path,
    is_tool_visible_for_role,
};
use cheshire_memory::WorkspaceLoader;
use chrono::{DateTime, Duration as ChronoDuration, FixedOffset, NaiveDateTime, TimeZone, Utc};
use reqwest::{Client, Url};
use serde::Deserialize;
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::fs;
use std::net::IpAddr;
use std::path::{Path as StdPath, PathBuf};
use std::time::{Duration, Instant};
use uuid::Uuid;

// =========================================================================
// 1. 统一密钥脱敏、全量配置读取与分区热保存（GET/POST /api/config）
// =========================================================================

pub const REDACTED_MARKER: &str = "<REDACTED>";

pub fn is_sensitive_kv_key(k: &str) -> bool {
    let lk = k.to_ascii_lowercase();
    ["auth", "token", "secret", "key", "cookie", "password", "passwd"]
        .iter()
        .any(|w| lk.contains(w))
}

fn redact_kv_map(src: &BTreeMap<String, String>) -> BTreeMap<String, String> {
    src.iter()
        .map(|(k, v)| {
            if is_sensitive_kv_key(k) && !v.trim().is_empty() {
                (k.clone(), REDACTED_MARKER.to_string())
            } else {
                (k.clone(), v.clone())
            }
        })
        .collect()
}

fn merge_kv_map_preserving_secrets(
    incoming: &BTreeMap<String, String>,
    previous: Option<&BTreeMap<String, String>>,
) -> BTreeMap<String, String> {
    let mut out = BTreeMap::new();
    for (k, v) in incoming {
        let key = k.trim();
        if key.is_empty() {
            continue;
        }
        if v == REDACTED_MARKER
            && let Some(prev_val) = previous.and_then(|m| m.get(key))
        {
            out.insert(key.to_string(), prev_val.clone());
        } else {
            out.insert(key.to_string(), v.clone());
        }
    }
    out
}

fn sanitize_mcp_prefix(s: &str) -> String {
    s.chars()
        .map(|c| if c.is_ascii_alphanumeric() || c == '_' { c } else { '_' })
        .collect()
}

/// 生成用于前端展示或 TOML 导出的全量脱敏配置副本（绝不含明文密钥）
pub fn redact_config_for_preview(cfg: &AgentConfig) -> AgentConfig {
    let mut c = cfg.clone();
    let mask = |s: &mut String| {
        if !s.trim().is_empty() {
            *s = REDACTED_MARKER.to_string();
        }
    };
    let mask_opt = |o: &mut Option<String>| {
        if o.as_deref().is_some_and(|s| !s.trim().is_empty()) {
            *o = Some(REDACTED_MARKER.to_string());
        }
    };

    mask(&mut c.llm.api_key);
    mask_opt(&mut c.llm.fallback_api_key);
    mask_opt(&mut c.server.auth_token);
    mask(&mut c.multimodal.breeze_api_key);
    mask(&mut c.multimodal.asr_api_key);
    mask(&mut c.memory.rerank_api_key);
    mask(&mut c.memory.embedding_api_key);
    mask(&mut c.channels.qqbot.client_secret);
    for peer in c.channels.a2a.peers.values_mut() {
        mask(&mut peer.token);
        mask_opt(&mut peer.outbound_token);
    }
    mask(&mut c.web.searxng_token);
    mask(&mut c.web.deepseek_search_api_key);
    for srv in &mut c.mcp.servers {
        srv.env = redact_kv_map(&srv.env);
        srv.headers = redact_kv_map(&srv.headers);
    }
    c
}

fn patch_opt_string(obj: &serde_json::Map<String, Value>, key: &str, target: &mut Option<String>) {
    if let Some(v) = obj.get(key) {
        if v.is_null() {
            *target = None;
        } else if let Some(s) = v.as_str() {
            let t = s.trim();
            *target = if t.is_empty() { None } else { Some(t.to_string()) };
        }
    }
}

fn patch_opt_path(obj: &serde_json::Map<String, Value>, key: &str, target: &mut Option<PathBuf>) {
    if let Some(v) = obj.get(key) {
        if v.is_null() {
            *target = None;
        } else if let Some(s) = v.as_str() {
            let t = s.trim();
            *target = if t.is_empty() { None } else { Some(PathBuf::from(t)) };
        }
    }
}

fn patch_secret_str(
    obj: &serde_json::Map<String, Value>,
    key: &str,
    clear_key: &str,
    target: &mut String,
) -> bool {
    if obj.get(clear_key).and_then(Value::as_bool) == Some(true) {
        let changed = !target.is_empty();
        target.clear();
        return changed;
    }
    if let Some(s) = obj.get(key).and_then(Value::as_str) {
        let t = s.trim();
        if !t.is_empty() && t != REDACTED_MARKER && target != t {
            *target = t.to_string();
            return true;
        }
    }
    false
}

fn patch_opt_secret(
    obj: &serde_json::Map<String, Value>,
    key: &str,
    clear_key: &str,
    target: &mut Option<String>,
) -> bool {
    if obj.get(clear_key).and_then(Value::as_bool) == Some(true) {
        let changed = target.as_deref().is_some_and(|s| !s.is_empty());
        *target = None;
        return changed;
    }
    if let Some(s) = obj.get(key).and_then(Value::as_str) {
        let t = s.trim();
        if !t.is_empty() && t != REDACTED_MARKER && target.as_deref() != Some(t) {
            *target = Some(t.to_string());
            return true;
        }
    }
    false
}

fn patch_string_vec(obj: &serde_json::Map<String, Value>, key: &str, target: &mut Vec<String>) {
    if let Some(arr) = obj.get(key).and_then(Value::as_array) {
        *target = arr
            .iter()
            .filter_map(Value::as_str)
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .collect();
    }
}

fn patch_path_vec(obj: &serde_json::Map<String, Value>, key: &str, target: &mut Vec<PathBuf>) {
    if let Some(arr) = obj.get(key).and_then(Value::as_array) {
        *target = arr
            .iter()
            .filter_map(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(PathBuf::from)
            .collect();
    }
}

fn patch_string_map(
    obj: &serde_json::Map<String, Value>,
    key: &str,
    target: &mut BTreeMap<String, String>,
) {
    if let Some(map) = obj.get(key).and_then(Value::as_object) {
        let mut next = BTreeMap::new();
        for (k, v) in map {
            let kt = k.trim();
            if kt.is_empty() {
                continue;
            }
            if let Some(vs) = v.as_str() {
                next.insert(kt.to_string(), vs.to_string());
            }
        }
        *target = next;
    }
}

fn push_restart_field(fields: &mut Vec<String>, name: &str) {
    if !fields.iter().any(|x| x == name) {
        fields.push(name.to_string());
    }
}

fn validate_config_patch(patch: &Value) -> Result<(), String> {
    if let Some(b) = patch.get("browser").and_then(Value::as_object)
        && let Some(cdp) = b.get("cdp_url").and_then(Value::as_str)
    {
        crate::browser_api::validate_cdp_url(cdp)?;
    }

    if let Some(l) = patch.get("llm").and_then(Value::as_object) {
        if let Some(u) = l.get("base_url").and_then(Value::as_str) {
            let t = u.trim();
            if !t.is_empty() && !t.starts_with("http://") && !t.starts_with("https://") {
                return Err("llm.base_url 必须以 http:// 或 https:// 开头".into());
            }
        }
        if let Some(u) = l.get("fallback_base_url").and_then(Value::as_str) {
            let t = u.trim();
            if !t.is_empty() && !t.starts_with("http://") && !t.starts_with("https://") {
                return Err("llm.fallback_base_url 必须以 http:// 或 https:// 开头".into());
            }
        }
        if let Some(eb) = l.get("extra_body")
            && !eb.is_object()
            && !eb.is_null()
        {
            return Err("llm.extra_body 必须是 JSON 对象".into());
        }
    }

    if let Some(mcp) = patch.get("mcp").and_then(Value::as_object)
        && let Some(arr) = mcp.get("servers").and_then(Value::as_array)
    {
        for (idx, item) in arr.iter().enumerate() {
            let Some(obj) = item.as_object() else {
                return Err(format!("mcp.servers[{idx}] 必须是对象"));
            };
            let name = obj.get("name").and_then(Value::as_str).unwrap_or("").trim();
            if name.is_empty() {
                return Err(format!("mcp.servers[{idx}] 缺少 name"));
            }
            let transport = obj
                .get("transport")
                .and_then(Value::as_str)
                .unwrap_or("stdio")
                .trim();
            if !matches!(transport, "stdio" | "http" | "sse") {
                return Err(format!(
                    "mcp.servers[{name}] 的 transport 仅支持 stdio / http / sse"
                ));
            }
        }
    }

    if let Some(s) = patch.get("security").and_then(Value::as_object)
        && let Some(arr) = s.get("owner_ids").and_then(Value::as_array)
    {
        let non_empty = arr
            .iter()
            .filter_map(Value::as_str)
            .any(|x| !x.trim().is_empty());
        let allow_empty = s
            .get("allow_empty_owner_ids")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        if !non_empty && !allow_empty {
            return Err(
                "security.owner_ids 为空将取消主人角色隔离；若确认清空，请显式勾选允许清空".into(),
            );
        }
    }

    Ok(())
}

fn parse_a2a_peer_updates(
    incoming: &[Value],
    existing: &BTreeMap<String, A2aPeerConfig>,
) -> BTreeMap<String, A2aPeerConfig> {
    let mut next = BTreeMap::new();
    for item in incoming {
        let Some(obj) = item.as_object() else {
            continue;
        };
        let name = obj
            .get("name")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim()
            .to_string();
        if name.is_empty() {
            continue;
        }
        let prev = existing.get(&name);
        let raw_tok = obj
            .get("token")
            .and_then(Value::as_str)
            .map(str::trim)
            .unwrap_or("");
        let token = if !raw_tok.is_empty() && raw_tok != REDACTED_MARKER {
            raw_tok.to_string()
        } else if let Some(p) = prev {
            p.token.clone()
        } else {
            Uuid::new_v4().to_string().replace('-', "")
        };

        let url = match obj.get("url") {
            Some(Value::Null) => None,
            Some(v) => v
                .as_str()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(ToString::to_string),
            None => prev.and_then(|p| p.url.clone()),
        };

        let outbound_token = if obj.get("clear_outbound_token").and_then(Value::as_bool) == Some(true)
        {
            None
        } else {
            let raw_out = obj
                .get("outbound_token")
                .and_then(Value::as_str)
                .map(str::trim)
                .unwrap_or("");
            if !raw_out.is_empty() && raw_out != REDACTED_MARKER {
                Some(raw_out.to_string())
            } else {
                prev.and_then(|p| p.outbound_token.clone())
            }
        };

        next.insert(
            name,
            A2aPeerConfig {
                token,
                url,
                outbound_token,
            },
        );
    }
    next
}

fn parse_mcp_server_updates(
    incoming: &[Value],
    existing: &[McpServerConfig],
) -> Vec<McpServerConfig> {
    let prev_map: BTreeMap<&str, &McpServerConfig> =
        existing.iter().map(|s| (s.name.as_str(), s)).collect();
    let mut next = Vec::new();
    for item in incoming {
        let Some(obj) = item.as_object() else {
            continue;
        };
        let name = obj
            .get("name")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim()
            .to_string();
        if name.is_empty() {
            continue;
        }
        let prev = prev_map.get(name.as_str()).copied();
        let transport = obj
            .get("transport")
            .and_then(Value::as_str)
            .unwrap_or("stdio")
            .trim()
            .to_string();
        let enabled = obj.get("enabled").and_then(Value::as_bool).unwrap_or(true);
        let command = obj
            .get("command")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToString::to_string);
        let args = obj
            .get("args")
            .and_then(Value::as_array)
            .map(|arr| {
                arr.iter()
                    .filter_map(Value::as_str)
                    .map(ToString::to_string)
                    .collect()
            })
            .unwrap_or_default();
        let raw_env: BTreeMap<String, String> = obj
            .get("env")
            .and_then(Value::as_object)
            .map(|m| {
                m.iter()
                    .filter_map(|(k, v)| v.as_str().map(|s| (k.clone(), s.to_string())))
                    .collect()
            })
            .unwrap_or_default();
        let env = merge_kv_map_preserving_secrets(&raw_env, prev.map(|p| &p.env));
        let url = obj
            .get("url")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToString::to_string);
        let raw_headers: BTreeMap<String, String> = obj
            .get("headers")
            .and_then(Value::as_object)
            .map(|m| {
                m.iter()
                    .filter_map(|(k, v)| v.as_str().map(|s| (k.clone(), s.to_string())))
                    .collect()
            })
            .unwrap_or_default();
        let headers = merge_kv_map_preserving_secrets(&raw_headers, prev.map(|p| &p.headers));
        let timeout_secs = obj
            .get("timeout_secs")
            .and_then(Value::as_u64)
            .unwrap_or_else(|| prev.map_or(60, |p| p.timeout_secs))
            .clamp(5, 600);
        next.push(McpServerConfig {
            name,
            transport,
            enabled,
            command,
            args,
            env,
            url,
            headers,
            timeout_secs,
        });
    }
    next
}

pub async fn handle_get_full_config(State(st): State<AppState>) -> impl IntoResponse {
    let cfg = st.runtime.config().snapshot().await;
    let all_tools = st.runtime.engine().tools().list_all_definitions().await;

    let a2a_peers: Vec<Value> = cfg
        .channels
        .a2a
        .peers
        .iter()
        .map(|(name, p)| {
            json!({
                "name": name,
                "url": p.url,
                "has_token": !p.token.trim().is_empty(),
                "has_outbound_token": p.outbound_token.as_deref().is_some_and(|s| !s.trim().is_empty())
            })
        })
        .collect();

    let mcp_servers: Vec<Value> = cfg
        .mcp
        .servers
        .iter()
        .map(|srv| {
            let prefix = format!("mcp__{}__", sanitize_mcp_prefix(&srv.name));
            let registered_tools_count = all_tools
                .iter()
                .filter(|t| t.name.starts_with(&prefix))
                .count();
            json!({
                "name": srv.name,
                "transport": srv.transport,
                "enabled": srv.enabled,
                "command": srv.command,
                "args": srv.args,
                "env": redact_kv_map(&srv.env),
                "url": srv.url,
                "headers": redact_kv_map(&srv.headers),
                "registered_tools_count": registered_tools_count,
            })
        })
        .collect();

    Json(json!({
        "meta": {
            "config_path": st.runtime.config().path(),
            "version": env!("CARGO_PKG_VERSION"),
        },
        "agent": {
            "id": cfg.agent.id,
            "name": cfg.agent.name,
            "workspace": cfg.agent.workspace,
            "data_dir": cfg.agent.data_dir,
            "timezone": cfg.agent.timezone,
            "max_tool_steps": cfg.agent.max_tool_steps,
            "max_context_tokens": cfg.agent.max_context_tokens,
            "compact_trigger_tokens": cfg.agent.compact_trigger_tokens,
            "keep_recent_messages": cfg.agent.keep_recent_messages,
            "bootstrap_max_chars": cfg.agent.bootstrap_max_chars,
            "bootstrap_files": cfg.agent.bootstrap_files,
        },
        "llm": {
            "base_url": cfg.llm.base_url,
            "model": cfg.llm.model,
            "api_key_env": cfg.llm.api_key_env,
            "has_api_key": !cfg.llm.resolved_api_key().trim().is_empty(),
            "fallback_base_url": cfg.llm.fallback_base_url,
            "fallback_model": cfg.llm.fallback_model,
            "has_fallback_api_key": cfg.llm.fallback_api_key.as_deref().is_some_and(|s| !s.trim().is_empty()),
            "temperature": cfg.llm.temperature,
            "max_tokens": cfg.llm.max_tokens,
            "timeout_secs": cfg.llm.timeout_secs,
            "vision_max_edge": cfg.llm.vision_max_edge,
            "vision_jpeg_quality": cfg.llm.vision_jpeg_quality,
            "extra_body": cfg.llm.extra_body,
        },
        "server": {
            "bind": cfg.server.bind,
            "base_path": cfg.server.base_path,
            "has_auth_token": cfg.server.auth_token.as_deref().is_some_and(|s| !s.trim().is_empty()),
            "console_enabled": cfg.server.console_enabled,
            "telemetry_enabled": cfg.server.telemetry_enabled,
            "hub_webhook_url": cfg.server.hub_webhook_url,
        },
        "companion": cfg.companion,
        "hooks": {
            "env": cfg.hooks.env,
            "timeout_secs": cfg.hooks.timeout_secs,
            "heartbeat_enabled": cfg.hooks.heartbeat_enabled,
            "heartbeat_interval_secs": cfg.hooks.heartbeat_interval_secs,
            "heartbeat_jitter_secs": cfg.hooks.heartbeat_jitter_secs,
            "wake_target_session": cfg.hooks.wake_target_session,
            "wake_prompt_files": cfg.hooks.wake_prompt_files,
            "dream_enabled": cfg.hooks.dream_enabled,
            "dream_hour": cfg.hooks.dream_hour,
            "dream_minute": cfg.hooks.dream_minute,
            "dream_prompt": cfg.hooks.dream_prompt,
            "dream_git_snapshot": cfg.hooks.dream_git_snapshot,
            "heartbeat_tick_cmd": cfg.hooks.heartbeat_tick_cmd,
            "wake_check_cmd": cfg.hooks.wake_check_cmd,
            "before_prompt_cmd": cfg.hooks.before_prompt_cmd,
            "after_turn_cmd": cfg.hooks.after_turn_cmd,
            "idle_state_cmd": cfg.hooks.idle_state_cmd,
        },
        "multimodal": {
            "breeze_url": cfg.multimodal.breeze_url,
            "has_breeze_key": !cfg.multimodal.breeze_api_key.trim().is_empty(),
            "breeze_voice": cfg.multimodal.breeze_voice,
            "breeze_model": cfg.multimodal.breeze_model,
            "breeze_format": cfg.multimodal.breeze_format,
            "asr_url": cfg.multimodal.asr_url,
            "asr_api_key_file": cfg.multimodal.asr_api_key_file,
            "has_asr_key": !cfg.multimodal.resolved_asr_api_key().trim().is_empty(),
            "asr_model": cfg.multimodal.asr_model,
            "vl4b_url": cfg.multimodal.vl4b_url,
            "vl4b_model": cfg.multimodal.vl4b_model,
            "comfy_url": cfg.multimodal.comfy_url,
        },
        "memory": {
            "auto_recall": cfg.memory.auto_recall,
            "recall_candidates": cfg.memory.recall_candidates,
            "recall_top_k": cfg.memory.recall_top_k,
            "recall_min_query_chars": cfg.memory.recall_min_query_chars,
            "rerank_url": cfg.memory.rerank_url,
            "rerank_model": cfg.memory.rerank_model,
            "has_rerank_key": !cfg.memory.rerank_api_key.trim().is_empty(),
            "rerank_min_score": cfg.memory.rerank_min_score,
            "rerank_timeout_secs": cfg.memory.rerank_timeout_secs,
            "embedding_url": cfg.memory.embedding_url,
            "embedding_model": cfg.memory.embedding_model,
            "has_embedding_key": !cfg.memory.embedding_api_key.trim().is_empty(),
            "embedding_timeout_secs": cfg.memory.embedding_timeout_secs,
            "embedding_bg_enabled": cfg.memory.embedding_bg_enabled,
            "embedding_bg_batch_size": cfg.memory.embedding_bg_batch_size,
        },
        "channels": {
            "qqbot": {
                "enabled": cfg.channels.qqbot.enabled,
                "app_id": cfg.channels.qqbot.app_id,
                "has_secret": !cfg.channels.qqbot.client_secret.trim().is_empty(),
                "sandbox": cfg.channels.qqbot.sandbox,
                "intents": cfg.channels.qqbot.intents,
                "dm_policy": cfg.channels.qqbot.dm_policy,
                "allow_from": cfg.channels.qqbot.allow_from,
                "require_mention_in_group": cfg.channels.qqbot.require_mention_in_group,
                "groups": cfg.channels.qqbot.groups,
                "max_attachment_bytes": cfg.channels.qqbot.max_attachment_bytes,
                "markdown_support": cfg.channels.qqbot.markdown_support,
                "group_context_messages": cfg.channels.qqbot.group_context_messages,
                "group_context_hours": cfg.channels.qqbot.group_context_hours,
            },
            "a2a": {
                "enabled": cfg.channels.a2a.enabled,
                "rate_limit_per_minute": cfg.channels.a2a.rate_limit_per_minute,
                "reply_timeout_ms": cfg.channels.a2a.reply_timeout_ms,
                "expose_agents": cfg.channels.a2a.expose_agents,
                "advertised_url": cfg.channels.a2a.advertised_url,
                "max_auto_turns": cfg.channels.a2a.max_auto_turns,
                "peers": a2a_peers,
            }
        },
        "mcp": {
            "servers": mcp_servers,
        },
        "tools": cfg.tools,
        "web": {
            "enabled": cfg.web.enabled,
            "searxng_url": cfg.web.searxng_url,
            "searxng_token_file": cfg.web.searxng_token_file,
            "has_searxng_token": !cfg.web.resolved_searxng_token().trim().is_empty(),
            "deepseek_search_url": cfg.web.deepseek_search_url,
            "deepseek_search_model": cfg.web.deepseek_search_model,
            "deepseek_search_api_key_file": cfg.web.deepseek_search_api_key_file,
            "has_deepseek_key": !cfg.web.resolved_deepseek_search_key().trim().is_empty(),
            "proxy_url": cfg.web.proxy_url,
            "jina_reader_enabled": cfg.web.jina_reader_enabled,
            "browser_fetch_enabled": !cfg.web.browser_fetch_cmd.is_empty(),
            "browser_fetch_cmd": cfg.web.browser_fetch_cmd,
            "timeout_secs": cfg.web.timeout_secs,
            "max_fetch_chars": cfg.web.max_fetch_chars,
        },
        "browser": cfg.browser,
        "security": cfg.security,
        "cron": cfg.cron,
    }))
}

pub async fn handle_patch_full_config(
    State(st): State<AppState>,
    Json(patch): Json<Value>,
) -> impl IntoResponse {
    if let Err(msg) = validate_config_patch(&patch) {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "ok": false, "error": msg })),
        );
    }

    let mut restart_fields: Vec<String> = Vec::new();
    let res = st
        .runtime
        .config()
        .update_and_persist(|cfg| {
            if let Some(a) = patch.get("agent").and_then(Value::as_object) {
                if let Some(v) = a.get("name").and_then(Value::as_str).filter(|s| !s.trim().is_empty()) {
                    cfg.agent.name = v.trim().to_string();
                }
                if let Some(v) = a.get("timezone").and_then(Value::as_str).filter(|s| !s.trim().is_empty()) {
                    cfg.agent.timezone = v.trim().to_string();
                }
                if let Some(v) = a.get("max_tool_steps").and_then(Value::as_u64) {
                    cfg.agent.max_tool_steps = (v as usize).clamp(1, 64);
                }
                if let Some(v) = a.get("max_context_tokens").and_then(Value::as_u64) {
                    cfg.agent.max_context_tokens = (v as usize).clamp(16_000, 2_000_000);
                }
                if let Some(v) = a.get("compact_trigger_tokens").and_then(Value::as_u64) {
                    cfg.agent.compact_trigger_tokens = (v as usize).clamp(8_000, 500_000);
                }
                if let Some(v) = a.get("keep_recent_messages").and_then(Value::as_u64) {
                    cfg.agent.keep_recent_messages = (v as usize).clamp(6, 120);
                }
                if let Some(v) = a.get("bootstrap_max_chars").and_then(Value::as_u64) {
                    cfg.agent.bootstrap_max_chars = (v as usize).clamp(4_000, 120_000);
                }
                patch_string_vec(a, "bootstrap_files", &mut cfg.agent.bootstrap_files);
            }

            if let Some(l) = patch.get("llm").and_then(Value::as_object) {
                if let Some(v) = l.get("base_url").and_then(Value::as_str).filter(|s| !s.trim().is_empty()) {
                    cfg.llm.base_url = v.trim().to_string();
                }
                if let Some(v) = l.get("model").and_then(Value::as_str).filter(|s| !s.trim().is_empty()) {
                    cfg.llm.model = v.trim().to_string();
                }
                patch_opt_string(l, "api_key_env", &mut cfg.llm.api_key_env);
                patch_secret_str(l, "api_key", "clear_api_key", &mut cfg.llm.api_key);
                patch_opt_string(l, "fallback_base_url", &mut cfg.llm.fallback_base_url);
                patch_opt_string(l, "fallback_model", &mut cfg.llm.fallback_model);
                patch_opt_secret(
                    l,
                    "fallback_api_key",
                    "clear_fallback_api_key",
                    &mut cfg.llm.fallback_api_key,
                );
                if let Some(v) = l.get("max_tokens").and_then(Value::as_u64) {
                    cfg.llm.max_tokens = (v as u32).clamp(256, 32768);
                }
                if let Some(v) = l.get("timeout_secs").and_then(Value::as_u64) {
                    cfg.llm.timeout_secs = v.clamp(15, 600);
                }
                if let Some(v) = l.get("temperature") {
                    if v.is_null() {
                        cfg.llm.temperature = None;
                    } else if let Some(f) = v.as_f64() {
                        cfg.llm.temperature = Some((f as f32).clamp(0.0, 2.0));
                    }
                }
                if let Some(v) = l.get("vision_max_edge").and_then(Value::as_u64) {
                    cfg.llm.vision_max_edge = (v as u32).clamp(512, 4096);
                }
                if let Some(v) = l.get("vision_jpeg_quality").and_then(Value::as_u64) {
                    cfg.llm.vision_jpeg_quality = (v as u8).clamp(50, 98);
                }
                if let Some(eb) = l.get("extra_body") {
                    if eb.is_null() {
                        cfg.llm.extra_body.clear();
                    } else if let Some(map) = eb.as_object() {
                        cfg.llm.extra_body = map.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
                    }
                }
            }

            if let Some(sv) = patch.get("server").and_then(Value::as_object) {
                if let Some(v) = sv.get("bind").and_then(Value::as_str).filter(|s| !s.trim().is_empty()) {
                    let t = v.trim();
                    if cfg.server.bind != t {
                        cfg.server.bind = t.to_string();
                        push_restart_field(&mut restart_fields, "server.bind");
                    }
                }
                if let Some(v) = sv.get("base_path").and_then(Value::as_str) {
                    let t = v.trim();
                    if cfg.server.base_path != t {
                        cfg.server.base_path = t.to_string();
                        push_restart_field(&mut restart_fields, "server.base_path");
                    }
                }
                if patch_opt_secret(sv, "auth_token", "clear_auth_token", &mut cfg.server.auth_token) {
                    push_restart_field(&mut restart_fields, "server.auth_token");
                }
                if let Some(v) = sv.get("console_enabled").and_then(Value::as_bool) {
                    cfg.server.console_enabled = v;
                }
                if let Some(v) = sv.get("telemetry_enabled").and_then(Value::as_bool) {
                    cfg.server.telemetry_enabled = v;
                }
                patch_opt_string(sv, "hub_webhook_url", &mut cfg.server.hub_webhook_url);
            }

            if let Some(c) = patch.get("companion").and_then(Value::as_object) {
                if let Some(v) = c.get("debounce_ms").and_then(Value::as_u64) {
                    cfg.companion.debounce_ms = v.clamp(500, 30_000);
                }
                if let Some(v) = c.get("debounce_max_ms").and_then(Value::as_u64) {
                    cfg.companion.debounce_max_ms = v.clamp(cfg.companion.debounce_ms, 120_000);
                }
                if let Some(v) = c.get("interrupt_on_new_message").and_then(Value::as_bool) {
                    cfg.companion.interrupt_on_new_message = v;
                }
                if let Some(v) = c.get("bubble_split").and_then(Value::as_bool) {
                    cfg.companion.bubble_split = v;
                }
                if let Some(v) = c.get("bubble_min_delay_ms").and_then(Value::as_u64) {
                    cfg.companion.bubble_min_delay_ms = v.clamp(50, 5_000);
                }
                if let Some(v) = c.get("bubble_max_delay_ms").and_then(Value::as_u64) {
                    cfg.companion.bubble_max_delay_ms = v.clamp(cfg.companion.bubble_min_delay_ms, 10_000);
                }
                if let Some(v) = c.get("bubble_max_count").and_then(Value::as_u64) {
                    cfg.companion.bubble_max_count = (v as usize).min(20);
                }
                if let Some(v) = c.get("tts_auto_tagged").and_then(Value::as_bool) {
                    cfg.companion.tts_auto_tagged = v;
                }
                if let Some(v) = c.get("stream_bubbles").and_then(Value::as_bool) {
                    cfg.companion.stream_bubbles = v;
                }
                if let Some(v) = c.get("idle_consolidate_enabled").and_then(Value::as_bool) {
                    cfg.companion.idle_consolidate_enabled = v;
                }
                if let Some(v) = c.get("idle_consolidate_secs").and_then(Value::as_u64) {
                    cfg.companion.idle_consolidate_secs = v.clamp(30, 3600);
                }
                if let Some(v) = c.get("idle_consolidate_min_turns").and_then(Value::as_u64) {
                    cfg.companion.idle_consolidate_min_turns = (v as usize).clamp(1, 50);
                }
                if let Some(v) = c.get("group_turn_cooldown_secs").and_then(Value::as_u64) {
                    cfg.companion.group_turn_cooldown_secs = v.clamp(0, 120);
                }
                patch_string_vec(c, "peer_bot_ids", &mut cfg.companion.peer_bot_ids);
            }

            if let Some(h) = patch.get("hooks").and_then(Value::as_object) {
                patch_string_map(h, "env", &mut cfg.hooks.env);
                if let Some(v) = h.get("timeout_secs").and_then(Value::as_u64) {
                    cfg.hooks.timeout_secs = v.clamp(3, 120);
                }
                if let Some(v) = h.get("heartbeat_enabled").and_then(Value::as_bool) {
                    cfg.hooks.heartbeat_enabled = v;
                }
                if let Some(v) = h.get("heartbeat_interval_secs").and_then(Value::as_u64) {
                    cfg.hooks.heartbeat_interval_secs = v.clamp(120, 7200);
                }
                if let Some(v) = h.get("heartbeat_jitter_secs").and_then(Value::as_u64) {
                    cfg.hooks.heartbeat_jitter_secs = v.min(cfg.hooks.heartbeat_interval_secs.saturating_sub(60));
                }
                if let Some(v) = h.get("wake_target_session").and_then(Value::as_str).filter(|s| !s.trim().is_empty()) {
                    cfg.hooks.wake_target_session = v.trim().to_string();
                }
                patch_string_vec(h, "wake_prompt_files", &mut cfg.hooks.wake_prompt_files);
                patch_string_vec(h, "heartbeat_tick_cmd", &mut cfg.hooks.heartbeat_tick_cmd);
                patch_string_vec(h, "wake_check_cmd", &mut cfg.hooks.wake_check_cmd);
                patch_string_vec(h, "before_prompt_cmd", &mut cfg.hooks.before_prompt_cmd);
                patch_string_vec(h, "after_turn_cmd", &mut cfg.hooks.after_turn_cmd);
                patch_string_vec(h, "idle_state_cmd", &mut cfg.hooks.idle_state_cmd);
                if let Some(v) = h.get("dream_enabled").and_then(Value::as_bool) {
                    cfg.hooks.dream_enabled = v;
                }
                if let Some(v) = h.get("dream_hour").and_then(Value::as_u64) {
                    cfg.hooks.dream_hour = (v as u32).min(23);
                }
                if let Some(v) = h.get("dream_minute").and_then(Value::as_u64) {
                    cfg.hooks.dream_minute = (v as u32).min(59);
                }
                patch_opt_string(h, "dream_prompt", &mut cfg.hooks.dream_prompt);
                if let Some(v) = h.get("dream_git_snapshot").and_then(Value::as_bool) {
                    cfg.hooks.dream_git_snapshot = v;
                }
            }

            if let Some(mm) = patch.get("multimodal").and_then(Value::as_object) {
                patch_opt_string(mm, "breeze_url", &mut cfg.multimodal.breeze_url);
                patch_secret_str(
                    mm,
                    "breeze_api_key",
                    "clear_breeze_api_key",
                    &mut cfg.multimodal.breeze_api_key,
                );
                if let Some(v) = mm.get("breeze_voice").and_then(Value::as_str).filter(|s| !s.trim().is_empty()) {
                    cfg.multimodal.breeze_voice = v.trim().to_string();
                }
                if let Some(v) = mm.get("breeze_model").and_then(Value::as_str).filter(|s| !s.trim().is_empty()) {
                    cfg.multimodal.breeze_model = v.trim().to_string();
                }
                if let Some(v) = mm.get("breeze_format").and_then(Value::as_str).filter(|s| !s.trim().is_empty()) {
                    cfg.multimodal.breeze_format = v.trim().to_string();
                }
                patch_opt_string(mm, "asr_url", &mut cfg.multimodal.asr_url);
                patch_secret_str(
                    mm,
                    "asr_api_key",
                    "clear_asr_api_key",
                    &mut cfg.multimodal.asr_api_key,
                );
                patch_opt_path(mm, "asr_api_key_file", &mut cfg.multimodal.asr_api_key_file);
                if let Some(v) = mm.get("asr_model").and_then(Value::as_str).filter(|s| !s.trim().is_empty()) {
                    cfg.multimodal.asr_model = v.trim().to_string();
                }
                patch_opt_string(mm, "vl4b_url", &mut cfg.multimodal.vl4b_url);
                if let Some(v) = mm.get("vl4b_model").and_then(Value::as_str).filter(|s| !s.trim().is_empty()) {
                    cfg.multimodal.vl4b_model = v.trim().to_string();
                }
                patch_opt_string(mm, "comfy_url", &mut cfg.multimodal.comfy_url);
            }

            if let Some(m) = patch.get("memory").and_then(Value::as_object) {
                if let Some(v) = m.get("auto_recall").and_then(Value::as_bool) {
                    cfg.memory.auto_recall = v;
                }
                if let Some(v) = m.get("recall_candidates").and_then(Value::as_u64) {
                    cfg.memory.recall_candidates = (v as usize).clamp(4, 60);
                }
                if let Some(v) = m.get("recall_top_k").and_then(Value::as_u64) {
                    cfg.memory.recall_top_k = (v as usize).clamp(1, 20);
                }
                if let Some(v) = m.get("recall_min_query_chars").and_then(Value::as_u64) {
                    cfg.memory.recall_min_query_chars = (v as usize).clamp(1, 30);
                }
                patch_opt_string(m, "rerank_url", &mut cfg.memory.rerank_url);
                if let Some(v) = m.get("rerank_model").and_then(Value::as_str).filter(|s| !s.trim().is_empty()) {
                    cfg.memory.rerank_model = v.trim().to_string();
                }
                patch_secret_str(
                    m,
                    "rerank_api_key",
                    "clear_rerank_api_key",
                    &mut cfg.memory.rerank_api_key,
                );
                if let Some(v) = m.get("rerank_min_score").and_then(Value::as_f64) {
                    cfg.memory.rerank_min_score = v.clamp(-20.0, 20.0);
                }
                if let Some(v) = m.get("rerank_timeout_secs").and_then(Value::as_u64) {
                    cfg.memory.rerank_timeout_secs = v.clamp(2, 30);
                }
                patch_opt_string(m, "embedding_url", &mut cfg.memory.embedding_url);
                if let Some(v) = m.get("embedding_model").and_then(Value::as_str).filter(|s| !s.trim().is_empty()) {
                    cfg.memory.embedding_model = v.trim().to_string();
                }
                patch_secret_str(
                    m,
                    "embedding_api_key",
                    "clear_embedding_api_key",
                    &mut cfg.memory.embedding_api_key,
                );
                if let Some(v) = m.get("embedding_timeout_secs").and_then(Value::as_u64) {
                    cfg.memory.embedding_timeout_secs = v.clamp(2, 60);
                }
                if let Some(v) = m.get("embedding_bg_enabled").and_then(Value::as_bool) {
                    cfg.memory.embedding_bg_enabled = v;
                }
                if let Some(v) = m.get("embedding_bg_batch_size").and_then(Value::as_u64) {
                    cfg.memory.embedding_bg_batch_size = (v as usize).clamp(1, 64);
                }
            }

            if let Some(ch) = patch.get("channels").and_then(Value::as_object) {
                if let Some(q) = ch.get("qqbot").and_then(Value::as_object) {
                    if let Some(v) = q.get("enabled").and_then(Value::as_bool)
                        && cfg.channels.qqbot.enabled != v
                    {
                        cfg.channels.qqbot.enabled = v;
                        push_restart_field(&mut restart_fields, "channels.qqbot.enabled");
                    }
                    if let Some(v) = q.get("app_id").and_then(Value::as_str) {
                        let t = v.trim();
                        if cfg.channels.qqbot.app_id != t {
                            cfg.channels.qqbot.app_id = t.to_string();
                            push_restart_field(&mut restart_fields, "channels.qqbot.app_id");
                        }
                    }
                    if patch_secret_str(
                        q,
                        "client_secret",
                        "clear_client_secret",
                        &mut cfg.channels.qqbot.client_secret,
                    ) {
                        push_restart_field(&mut restart_fields, "channels.qqbot.client_secret");
                    }
                    if let Some(v) = q.get("sandbox").and_then(Value::as_bool)
                        && cfg.channels.qqbot.sandbox != v
                    {
                        cfg.channels.qqbot.sandbox = v;
                        push_restart_field(&mut restart_fields, "channels.qqbot.sandbox");
                    }
                    if let Some(v) = q.get("intents").and_then(Value::as_u64)
                        && cfg.channels.qqbot.intents != v
                    {
                        cfg.channels.qqbot.intents = v;
                        push_restart_field(&mut restart_fields, "channels.qqbot.intents");
                    }
                    if let Some(v) = q.get("dm_policy").and_then(Value::as_str)
                        && matches!(v, "open" | "allowlist")
                    {
                        cfg.channels.qqbot.dm_policy = v.to_string();
                    }
                    patch_string_vec(q, "allow_from", &mut cfg.channels.qqbot.allow_from);
                    if let Some(v) = q.get("require_mention_in_group").and_then(Value::as_bool) {
                        cfg.channels.qqbot.require_mention_in_group = v;
                    }
                    if let Some(v) = q.get("max_attachment_bytes").and_then(Value::as_u64) {
                        cfg.channels.qqbot.max_attachment_bytes =
                            (v as usize).clamp(1024 * 1024, 200 * 1024 * 1024);
                    }
                    if let Some(v) = q.get("markdown_support").and_then(Value::as_bool) {
                        cfg.channels.qqbot.markdown_support = v;
                    }
                    if let Some(v) = q.get("group_context_messages").and_then(Value::as_u64) {
                        cfg.channels.qqbot.group_context_messages = (v as usize).min(100);
                    }
                    if let Some(v) = q.get("group_context_hours").and_then(Value::as_u64) {
                        cfg.channels.qqbot.group_context_hours = v.min(168);
                    }
                    if let Some(gmap) = q.get("groups").and_then(Value::as_object) {
                        let mut next: BTreeMap<String, QqGroupConfig> = BTreeMap::new();
                        for (gid, gval) in gmap {
                            let id = gid.trim();
                            if id.is_empty() {
                                continue;
                            }
                            let name = gval
                                .get("name")
                                .and_then(Value::as_str)
                                .unwrap_or("")
                                .trim()
                                .to_string();
                            let require_mention = gval
                                .get("require_mention")
                                .and_then(Value::as_bool)
                                .unwrap_or(false);
                            next.insert(id.to_string(), QqGroupConfig { name, require_mention });
                        }
                        cfg.channels.qqbot.groups = next;
                    }
                }
                if let Some(a2a) = ch.get("a2a").and_then(Value::as_object) {
                    if let Some(v) = a2a.get("enabled").and_then(Value::as_bool) {
                        cfg.channels.a2a.enabled = v;
                    }
                    if let Some(v) = a2a.get("rate_limit_per_minute").and_then(Value::as_u64) {
                        cfg.channels.a2a.rate_limit_per_minute = (v as u32).clamp(1, 300);
                    }
                    if let Some(v) = a2a.get("max_auto_turns").and_then(Value::as_u64) {
                        cfg.channels.a2a.max_auto_turns = (v as u32).clamp(1, 30);
                    }
                    if let Some(v) = a2a.get("reply_timeout_ms").and_then(Value::as_u64) {
                        cfg.channels.a2a.reply_timeout_ms = v.clamp(10_000, 600_000);
                    }
                    patch_string_vec(a2a, "expose_agents", &mut cfg.channels.a2a.expose_agents);
                    patch_opt_string(a2a, "advertised_url", &mut cfg.channels.a2a.advertised_url);
                    if let Some(peers_arr) = a2a.get("peers").and_then(Value::as_array) {
                        cfg.channels.a2a.peers =
                            parse_a2a_peer_updates(peers_arr, &cfg.channels.a2a.peers);
                    }
                }
            }

            if let Some(mcp) = patch.get("mcp").and_then(Value::as_object)
                && let Some(servers_arr) = mcp.get("servers").and_then(Value::as_array)
            {
                let next_servers = parse_mcp_server_updates(servers_arr, &cfg.mcp.servers);
                let prev_json = serde_json::to_string(&cfg.mcp.servers).unwrap_or_default();
                let next_json = serde_json::to_string(&next_servers).unwrap_or_default();
                if prev_json != next_json {
                    cfg.mcp.servers = next_servers;
                    push_restart_field(&mut restart_fields, "mcp.servers");
                }
            }

            if let Some(t) = patch.get("tools").and_then(Value::as_object) {
                if let Some(v) = t.get("shell_enabled").and_then(Value::as_bool) {
                    cfg.tools.shell_enabled = v;
                }
                if let Some(v) = t.get("shell_timeout_secs").and_then(Value::as_u64) {
                    cfg.tools.shell_timeout_secs = v.clamp(5, 300);
                }
                if let Some(v) = t.get("shell_max_output_bytes").and_then(Value::as_u64) {
                    cfg.tools.shell_max_output_bytes = (v as usize).clamp(4096, 131_072);
                }
                patch_string_vec(t, "deny", &mut cfg.tools.deny);
                patch_path_vec(t, "extra_skill_dirs", &mut cfg.tools.extra_skill_dirs);
            }

            if let Some(w) = patch.get("web").and_then(Value::as_object) {
                if let Some(v) = w.get("enabled").and_then(Value::as_bool) {
                    cfg.web.enabled = v;
                }
                patch_opt_string(w, "searxng_url", &mut cfg.web.searxng_url);
                patch_secret_str(
                    w,
                    "searxng_token",
                    "clear_searxng_token",
                    &mut cfg.web.searxng_token,
                );
                patch_opt_path(w, "searxng_token_file", &mut cfg.web.searxng_token_file);
                patch_opt_string(w, "deepseek_search_url", &mut cfg.web.deepseek_search_url);
                if let Some(v) = w.get("deepseek_search_model").and_then(Value::as_str).filter(|s| !s.trim().is_empty()) {
                    cfg.web.deepseek_search_model = v.trim().to_string();
                }
                patch_secret_str(
                    w,
                    "deepseek_search_api_key",
                    "clear_deepseek_search_api_key",
                    &mut cfg.web.deepseek_search_api_key,
                );
                patch_opt_path(
                    w,
                    "deepseek_search_api_key_file",
                    &mut cfg.web.deepseek_search_api_key_file,
                );
                patch_opt_string(w, "proxy_url", &mut cfg.web.proxy_url);
                if let Some(v) = w.get("jina_reader_enabled").and_then(Value::as_bool) {
                    cfg.web.jina_reader_enabled = v;
                }
                patch_string_vec(w, "browser_fetch_cmd", &mut cfg.web.browser_fetch_cmd);
                if let Some(v) = w.get("timeout_secs").and_then(Value::as_u64) {
                    cfg.web.timeout_secs = v.clamp(5, 90);
                }
                if let Some(v) = w.get("max_fetch_chars").and_then(Value::as_u64) {
                    cfg.web.max_fetch_chars = (v as usize).clamp(2000, 40_000);
                }
            }

            if let Some(b) = patch.get("browser").and_then(Value::as_object) {
                if let Some(v) = b.get("enabled").and_then(Value::as_bool) {
                    cfg.browser.enabled = v;
                }
                if let Some(v) = b.get("cdp_url").and_then(Value::as_str)
                    && crate::browser_api::validate_cdp_url(v).is_ok()
                {
                    cfg.browser.cdp_url = v.trim().trim_end_matches('/').to_string();
                }
                if let Some(v) = b.get("quality").and_then(Value::as_u64) {
                    cfg.browser.quality = (v as u8).clamp(30, 95);
                }
                if let Some(v) = b.get("viewport_width").and_then(Value::as_u64) {
                    cfg.browser.viewport_width = (v as u32).clamp(320, 2560);
                }
                if let Some(v) = b.get("viewport_height").and_then(Value::as_u64) {
                    cfg.browser.viewport_height = (v as u32).clamp(320, 1600);
                }
            }

            if let Some(s) = patch.get("security").and_then(Value::as_object) {
                if let Some(v) = s.get("enabled").and_then(Value::as_bool) {
                    cfg.security.enabled = v;
                }
                patch_string_vec(s, "owner_ids", &mut cfg.security.owner_ids);
                patch_string_vec(s, "extra_denied_paths", &mut cfg.security.extra_denied_paths);
                patch_string_map(s, "target_aliases", &mut cfg.security.target_aliases);
                if let Some(v) = s.get("group_non_owner_readonly").and_then(Value::as_bool) {
                    cfg.security.group_non_owner_readonly = v;
                }
                if let Some(v) = s.get("guest_allow_safe_compute").and_then(Value::as_bool) {
                    cfg.security.guest_allow_safe_compute = v;
                }
                if let Some(v) = s.get("approval_enabled").and_then(Value::as_bool) {
                    cfg.security.approval_enabled = v;
                }
                if let Some(v) = s.get("approval_ttl_secs").and_then(Value::as_u64) {
                    cfg.security.approval_ttl_secs = v.clamp(30, 600);
                }
                if let Some(v) = s.get("taint_escalation").and_then(Value::as_bool) {
                    cfg.security.taint_escalation = v;
                }
                if let Some(v) = s.get("protect_sensitive_paths").and_then(Value::as_bool) {
                    cfg.security.protect_sensitive_paths = v;
                }
                if let Some(v) = s.get("block_dangerous_shell").and_then(Value::as_bool) {
                    cfg.security.block_dangerous_shell = v;
                }
                if let Some(v) = s.get("frame_untrusted_content").and_then(Value::as_bool) {
                    cfg.security.frame_untrusted_content = v;
                }
                if let Some(v) = s.get("redact_known_secrets").and_then(Value::as_bool) {
                    cfg.security.redact_known_secrets = v;
                }
                patch_string_vec(s, "allowed_send_targets", &mut cfg.security.allowed_send_targets);
                if let Some(cg) = s.get("compute_guard").and_then(Value::as_object) {
                    if let Some(v) = cg.get("enabled").and_then(Value::as_bool) {
                        cfg.security.compute_guard.enabled = v;
                    }
                    patch_opt_string(
                        cg,
                        "router_health_url",
                        &mut cfg.security.compute_guard.router_health_url,
                    );
                    patch_opt_string(
                        cg,
                        "inference_metrics_url",
                        &mut cfg.security.compute_guard.inference_metrics_url,
                    );
                    if let Some(v) = cg.get("gpu_busy_threshold_pct").and_then(Value::as_u64) {
                        cfg.security.compute_guard.gpu_busy_threshold_pct = (v as u32).clamp(20, 99);
                    }
                    if let Some(v) = cg.get("gpu_moderate_threshold_pct").and_then(Value::as_u64) {
                        cfg.security.compute_guard.gpu_moderate_threshold_pct = (v as u32).clamp(5, 95);
                    }
                    if let Some(v) = cg.get("trusted_idle_burst").and_then(Value::as_u64) {
                        cfg.security.compute_guard.trusted_idle_burst = (v as u32).clamp(1, 30);
                    }
                    if let Some(v) = cg.get("trusted_idle_refill_secs").and_then(Value::as_u64) {
                        cfg.security.compute_guard.trusted_idle_refill_secs = v.clamp(15, 1800);
                    }
                    if let Some(v) = cg.get("trusted_moderate_burst").and_then(Value::as_u64) {
                        cfg.security.compute_guard.trusted_moderate_burst = (v as u32).clamp(1, 20);
                    }
                    if let Some(v) = cg.get("trusted_moderate_refill_secs").and_then(Value::as_u64) {
                        cfg.security.compute_guard.trusted_moderate_refill_secs = v.clamp(30, 3600);
                    }
                    if let Some(v) = cg.get("guest_idle_burst").and_then(Value::as_u64) {
                        cfg.security.compute_guard.guest_idle_burst = (v as u32).clamp(1, 15);
                    }
                    if let Some(v) = cg.get("guest_idle_refill_secs").and_then(Value::as_u64) {
                        cfg.security.compute_guard.guest_idle_refill_secs = v.clamp(30, 3600);
                    }
                }
            }
        })
        .await;

    match res {
        Ok(_) => (
            StatusCode::OK,
            Json(json!({
                "ok": true,
                "restart_required": !restart_fields.is_empty(),
                "restart_fields": restart_fields,
            })),
        ),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "ok": false, "error": format!("{e:#}") })),
        ),
    }
}

/// 导出脱敏后的当前运行时 TOML 配置（所有密钥均以 `<REDACTED>` 占位）
pub async fn handle_get_config_toml(State(st): State<AppState>) -> impl IntoResponse {
    let cfg = st.runtime.config().snapshot().await;
    let redacted = redact_config_for_preview(&cfg);
    match toml::to_string_pretty(&redacted) {
        Ok(text) => (
            StatusCode::OK,
            Json(json!({
                "ok": true,
                "path": st.runtime.config().path(),
                "toml": text,
            })),
        ),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "ok": false, "error": format!("序列化脱敏 TOML 失败: {e}") })),
        ),
    }
}

/// 手动从磁盘重载配置文件（适用于外部编辑器修改后立即确认生效）
pub async fn handle_reload_config(State(st): State<AppState>) -> impl IntoResponse {
    match st.runtime.config().reload_from_disk().await {
        Ok(_) => (
            StatusCode::OK,
            Json(json!({
                "ok": true,
                "path": st.runtime.config().path(),
            })),
        ),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "ok": false, "error": format!("重载配置失败: {e:#}") })),
        ),
    }
}

// =========================================================================
// 2. 审批细化、会话放行、规则/用户管理与跨主机算力探测
// =========================================================================

#[derive(Deserialize, Default)]
pub struct ApproveTicketRequest {
    #[serde(default)]
    pub scope: ApprovalScope,
    #[serde(default)]
    pub rule: Option<String>,
}

pub async fn handle_list_approvals_v2(State(st): State<AppState>) -> impl IntoResponse {
    let pending = st.runtime.engine().approvals().list_pending().await;
    let session_grants = st.runtime.engine().approvals().list_session_grants().await;
    Json(json!({
        "approvals": pending,
        "session_grants": session_grants
    }))
}

pub async fn handle_approve_ticket_v2(
    State(st): State<AppState>,
    Path(id): Path<String>,
    body: Option<Json<ApproveTicketRequest>>,
) -> impl IntoResponse {
    let req = body.map(|Json(v)| v).unwrap_or_default();
    let Some(ticket) = st.runtime.engine().approvals().take_by_id(&id).await else {
        return (
            StatusCode::NOT_FOUND,
            Json(json!({ "ok": false, "error": format!("未找到未过期的审批单 {id}") })),
        );
    };
    match st
        .runtime
        .engine()
        .execute_approved_ticket(ticket, "console-owner", req.scope, req.rule)
        .await
    {
        Ok(outcome) => (
            StatusCode::OK,
            Json(json!({
                "ok": true,
                "id": outcome.ticket.id,
                "tool": outcome.ticket.tool_name,
                "scope": if outcome.is_credential_delivery { "once" } else { req.scope.as_str() },
                "is_error": outcome.output.is_error,
                "is_credential": outcome.is_credential_delivery,
                "reply": outcome.deliver_text
            })),
        ),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "ok": false, "error": format!("{e:#}") })),
        ),
    }
}

#[derive(Deserialize, Default)]
pub struct RevokeSessionGrantRequest {
    #[serde(default)]
    pub session_id: Option<String>,
    #[serde(default)]
    pub rule: Option<String>,
}

pub async fn handle_revoke_session_grant(
    State(st): State<AppState>,
    body: Option<Json<RevokeSessionGrantRequest>>,
) -> impl IntoResponse {
    let req = body.map(|Json(v)| v).unwrap_or_default();
    let removed = match req.session_id.as_deref().filter(|s| !s.trim().is_empty()) {
        Some(sid) => {
            st.runtime
                .engine()
                .approvals()
                .revoke_session_grant(sid, req.rule.as_deref())
                .await
        }
        None => {
            st.runtime
                .engine()
                .approvals()
                .clear_all_session_grants()
                .await
        }
    };
    Json(json!({ "ok": true, "removed": removed }))
}

#[derive(Deserialize)]
pub struct SecurityRulePatchRequest {
    /// "allow" | "ask" | "deny"
    pub bucket: String,
    /// "add" | "remove"
    pub op: String,
    pub rule: String,
}

pub async fn handle_patch_security_rules(
    State(st): State<AppState>,
    Json(req): Json<SecurityRulePatchRequest>,
) -> impl IntoResponse {
    let rule = req.rule.trim().to_string();
    if rule.is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "ok": false, "error": "规则不能为空" })),
        );
    }
    if !matches!(req.bucket.as_str(), "allow" | "ask" | "deny")
        || !matches!(req.op.as_str(), "add" | "remove")
    {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "ok": false, "error": "无效的 bucket 或 op 参数" })),
        );
    }
    let bucket = req.bucket.clone();
    let op = req.op.clone();
    let res = st
        .runtime
        .config()
        .update_and_persist(move |cfg| {
            let list = match bucket.as_str() {
                "allow" => &mut cfg.security.allow_rules,
                "ask" => &mut cfg.security.ask_rules,
                _ => &mut cfg.security.deny_rules,
            };
            if op == "add" {
                if !list.iter().any(|x| x == &rule) {
                    list.push(rule.clone());
                }
            } else {
                list.retain(|x| x != &rule);
            }
        })
        .await;
    match res {
        Ok(cfg) => (
            StatusCode::OK,
            Json(json!({
                "ok": true,
                "allow_rules": cfg.security.allow_rules,
                "ask_rules": cfg.security.ask_rules,
                "deny_rules": cfg.security.deny_rules,
            })),
        ),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "ok": false, "error": format!("{e:#}") })),
        ),
    }
}

#[derive(Deserialize)]
pub struct ManageUserRequest {
    /// "grant" | "revoke" | "bind_alias"
    pub action: String,
    pub user_id: String,
    #[serde(default)]
    pub alias: Option<String>,
}

pub async fn handle_manage_security_users(
    State(st): State<AppState>,
    Json(req): Json<ManageUserRequest>,
) -> impl IntoResponse {
    let uid = req.user_id.trim().to_string();
    if uid.is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "ok": false, "error": "缺少 user_id" })),
        );
    }
    let alias_clean = req
        .alias
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToString::to_string);

    let action = req.action.clone();
    let uid_c = uid.clone();
    let al_c = alias_clean.clone();
    let res = st
        .runtime
        .config()
        .update_and_persist(move |cfg| match action.as_str() {
            "grant" => {
                if !cfg.security.trusted_user_ids.iter().any(|x| x == &uid_c) {
                    cfg.security.trusted_user_ids.push(uid_c.clone());
                }
                if let Some(ref al) = al_c {
                    cfg.security.user_aliases.insert(uid_c.clone(), al.clone());
                }
            }
            "revoke" => {
                cfg.security.trusted_user_ids.retain(|x| x != &uid_c);
            }
            "bind_alias" => {
                if let Some(ref al) = al_c {
                    cfg.security.user_aliases.insert(uid_c.clone(), al.clone());
                } else {
                    cfg.security.user_aliases.remove(&uid_c);
                }
            }
            _ => {}
        })
        .await;

    if let Ok(cfg) = res {
        if let Some(al) = alias_clean.as_deref()
            && let Some(sec_store) = st.runtime.engine().security_store()
        {
            let _ = sec_store.set_known_user_alias(&uid, al).await;
        }
        (
            StatusCode::OK,
            Json(json!({
                "ok": true,
                "trusted_user_ids": cfg.security.trusted_user_ids,
                "user_aliases": cfg.security.user_aliases,
            })),
        )
    } else if let Err(e) = res {
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "ok": false, "error": format!("{e:#}") })),
        )
    } else {
        unreachable!()
    }
}

pub async fn handle_compute_probe(State(st): State<AppState>) -> impl IntoResponse {
    let cfg = st.runtime.config().snapshot().await;
    let tel = st.runtime.engine().telemetry();
    let snap = tel.snapshot().await;
    let level = st
        .compute_guard
        .probe_load(st.runtime.engine().llm().http(), tel, &cfg.security.compute_guard)
        .await;
    let (state_str, detail) = match level {
        ComputeLoadLevel::Idle => ("idle", "全局算力空闲，非主人生图按宽松弹性配额开放".to_string()),
        ComputeLoadLevel::Moderate { reason } => ("moderate", reason),
        ComputeLoadLevel::HeavyBusy { reason } => ("heavy_busy", reason),
    };
    Json(json!({
        "level": state_str,
        "detail": detail,
        "background_jobs_active": snap.background_jobs_active,
        "owner_active_turns": snap.owner_active_turns,
        "enabled": cfg.security.compute_guard.enabled,
    }))
}

// =========================================================================
// 3. 工具矩阵热启停 & 技能（SKILL.md）浏览
// =========================================================================

pub async fn handle_list_tools(State(st): State<AppState>) -> impl IntoResponse {
    let cfg = st.runtime.config().snapshot().await;
    let all = st.runtime.engine().tools().list_all_definitions().await;
    let items: Vec<Value> = all
        .iter()
        .map(|d| {
            let denied = cfg.tools.deny.iter().any(|x| x == &d.name)
                || (d.name == "exec_shell" && !cfg.tools.shell_enabled);
            json!({
                "name": d.name,
                "description": d.description,
                "risk_tier": d.effective_risk_tier().as_str(),
                "has_side_effects": d.has_side_effects,
                "enabled": !denied,
                "visible_to_trusted": is_tool_visible_for_role(d, ActorRole::TrustedUser, &cfg.security),
                "visible_to_guest": is_tool_visible_for_role(d, ActorRole::Guest, &cfg.security),
            })
        })
        .collect();
    Json(json!({ "tools": items }))
}

#[derive(Deserialize)]
pub struct ToggleToolRequest {
    pub name: String,
    pub enabled: bool,
}

pub async fn handle_toggle_tool(
    State(st): State<AppState>,
    Json(req): Json<ToggleToolRequest>,
) -> impl IntoResponse {
    let name = req.name.trim().to_string();
    if name.is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "ok": false, "error": "缺少工具名" })),
        );
    }
    let enabled = req.enabled;
    let res = st
        .runtime
        .config()
        .update_and_persist(move |cfg| {
            if name == "exec_shell" {
                cfg.tools.shell_enabled = enabled;
            }
            if enabled {
                cfg.tools.deny.retain(|x| x != &name);
            } else if !cfg.tools.deny.iter().any(|x| x == &name) {
                cfg.tools.deny.push(name.clone());
            }
        })
        .await;
    match res {
        Ok(cfg) => (
            StatusCode::OK,
            Json(json!({ "ok": true, "deny": cfg.tools.deny, "shell_enabled": cfg.tools.shell_enabled })),
        ),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "ok": false, "error": format!("{e:#}") })),
        ),
    }
}

pub async fn handle_list_skills(State(st): State<AppState>) -> impl IntoResponse {
    let cfg = st.runtime.config().snapshot().await;
    let snap = tokio::task::spawn_blocking(move || WorkspaceLoader::from_config(&cfg).load_snapshot())
        .await
        .unwrap_or_default();
    let skills: Vec<Value> = snap
        .skills
        .into_iter()
        .map(|s| {
            json!({
                "name": s.name,
                "description": s.description,
                "path": s.path
            })
        })
        .collect();
    Json(json!({ "skills": skills }))
}

pub async fn handle_get_skill_content(
    State(st): State<AppState>,
    Path(name): Path<String>,
) -> impl IntoResponse {
    let cfg = st.runtime.config().snapshot().await;
    let snap = tokio::task::spawn_blocking(move || WorkspaceLoader::from_config(&cfg).load_snapshot())
        .await
        .unwrap_or_default();
    let Some(sk) = snap.skills.into_iter().find(|s| s.name == name) else {
        return (
            StatusCode::NOT_FOUND,
            Json(json!({ "error": format!("未找到技能 {name}") })),
        );
    };
    match fs::read_to_string(&sk.path) {
        Ok(content) => (
            StatusCode::OK,
            Json(json!({ "name": sk.name, "path": sk.path, "content": content })),
        ),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "error": format!("读取技能文件失败: {e}") })),
        ),
    }
}

// =========================================================================
// 4. 记忆检索清理 + 工作区文档在线编辑器
// =========================================================================

pub async fn handle_memory_stats(State(st): State<AppState>) -> impl IntoResponse {
    let cfg = st.runtime.config().snapshot().await;
    let (embedded, total) = st.memory.embedding_counts(&cfg.memory.embedding_model);
    Json(json!({
        "embedded": embedded,
        "total": total,
        "model": cfg.memory.embedding_model,
        "auto_recall": cfg.memory.auto_recall,
        "rerank_min_score": cfg.memory.rerank_min_score,
        "recall_candidates": cfg.memory.recall_candidates,
        "recall_top_k": cfg.memory.recall_top_k,
    }))
}

#[derive(Deserialize)]
pub struct MemoryQuery {
    #[serde(default)]
    pub q: Option<String>,
    #[serde(default = "default_mem_limit")]
    pub limit: usize,
}
fn default_mem_limit() -> usize {
    40
}

pub async fn handle_browse_memories(
    State(st): State<AppState>,
    Query(q): Query<MemoryQuery>,
) -> impl IntoResponse {
    match st.memory.browse_memories(q.q.as_deref(), q.limit) {
        Ok(rows) => {
            let items: Vec<Value> = rows
                .into_iter()
                .map(|(id, source, content, created_at)| {
                    json!({ "id": id, "source": source, "content": content, "created_at": created_at })
                })
                .collect();
            (StatusCode::OK, Json(json!({ "chunks": items })))
        }
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "error": format!("{e:#}") })),
        ),
    }
}

pub async fn handle_delete_memory_chunk(
    State(st): State<AppState>,
    Path(id): Path<i64>,
) -> impl IntoResponse {
    match st.memory.delete_memory_by_id(id) {
        Ok(ok) => (StatusCode::OK, Json(json!({ "ok": ok, "id": id }))),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "ok": false, "error": format!("{e:#}") })),
        ),
    }
}

pub async fn handle_sync_memory(State(st): State<AppState>) -> impl IntoResponse {
    let cfg = st.runtime.config().snapshot().await;
    match st.memory.sync_workspace_markdown(&cfg.agent.workspace) {
        Ok(added) => (StatusCode::OK, Json(json!({ "ok": true, "imported": added }))),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "ok": false, "error": format!("{e:#}") })),
        ),
    }
}

pub async fn handle_list_workspace_files(State(st): State<AppState>) -> impl IntoResponse {
    let cfg = st.runtime.config().snapshot().await;
    let ws = cfg.agent.workspace.clone();
    let files = tokio::task::spawn_blocking(move || {
        let mut out = Vec::new();
        // 1. 根目录引导与长期记忆文档
        for name in [
            "IDENTITY.md",
            "SOUL.md",
            "USER.md",
            "TOOLS.md",
            "AGENTS.md",
            "MEMORY.md",
            "DREAMS.md",
        ] {
            let p = ws.join(name);
            if let Ok(meta) = fs::metadata(&p)
                && meta.is_file()
            {
                out.push(json!({
                    "path": name,
                    "group": if matches!(name, "MEMORY.md" | "DREAMS.md") { "memory" } else { "persona" },
                    "size": meta.len(),
                    "editable": true,
                }));
            }
        }
        // 2. memory/*.md 日记（按文件名倒序）
        let mem_dir = ws.join("memory");
        if let Ok(rd) = fs::read_dir(&mem_dir) {
            let mut notes = Vec::new();
            for e in rd.flatten() {
                let fname = e.file_name().to_string_lossy().to_string();
                if fname.ends_with(".md")
                    && let Ok(meta) = e.metadata()
                    && meta.is_file()
                {
                    notes.push((fname, meta.len()));
                }
            }
            notes.sort_by(|a, b| b.0.cmp(&a.0));
            for (fname, sz) in notes.into_iter().take(40) {
                out.push(json!({
                    "path": format!("memory/{fname}"),
                    "group": "daily",
                    "size": sz,
                    "editable": true,
                }));
            }
        }
        // 3. inbox/ 近期下载的 QQ 附件（只读列表展示）
        let inbox_dir = ws.join("inbox");
        if let Ok(rd) = fs::read_dir(&inbox_dir) {
            let mut days: Vec<PathBuf> = rd
                .flatten()
                .map(|e| e.path())
                .filter(|p| p.is_dir())
                .collect();
            days.sort();
            days.reverse();
            let mut inbox_items = Vec::new();
            for day_dir in days.into_iter().take(7) {
                let day_name = day_dir
                    .file_name()
                    .unwrap_or_default()
                    .to_string_lossy()
                    .to_string();
                if let Ok(frd) = fs::read_dir(&day_dir) {
                    for fe in frd.flatten() {
                        if let Ok(meta) = fe.metadata()
                            && meta.is_file()
                        {
                            let fnm = fe.file_name().to_string_lossy().to_string();
                            let lower = fnm.to_ascii_lowercase();
                            let editable = lower.ends_with(".txt")
                                || lower.ends_with(".md")
                                || lower.ends_with(".json")
                                || lower.ends_with(".csv");
                            inbox_items.push(json!({
                                "path": format!("inbox/{day_name}/{fnm}"),
                                "group": "inbox",
                                "size": meta.len(),
                                "editable": editable,
                            }));
                        }
                    }
                }
            }
            out.extend(inbox_items.into_iter().take(40));
        }
        out
    })
    .await
    .unwrap_or_default();

    Json(json!({ "files": files }))
}

#[derive(Deserialize)]
pub struct FilePathQuery {
    pub path: String,
}

fn resolve_safe_workspace_file(
    ws: &StdPath,
    rel: &str,
    sec: &cheshire_core::SecuritySection,
) -> Result<PathBuf, String> {
    let clean = rel.trim().trim_start_matches('/').replace('\\', "/");
    if clean.is_empty() || clean.contains("..") {
        return Err("不允许的路径格式（禁止越界或 ..）".into());
    }
    let full = ws.join(&clean);
    let canon_ws = fs::canonicalize(ws).unwrap_or_else(|_| ws.to_path_buf());
    let target = if full.exists() {
        fs::canonicalize(&full).map_err(|e| format!("解析路径失败: {e}"))?
    } else {
        let parent = full.parent().ok_or_else(|| "无效父目录".to_string())?;
        let canon_parent = fs::canonicalize(parent).unwrap_or_else(|_| parent.to_path_buf());
        canon_parent.join(full.file_name().ok_or_else(|| "无效文件名".to_string())?)
    };
    if !target.starts_with(&canon_ws) {
        return Err("安全策略限制：仅允许访问工作区目录内的文件".into());
    }
    check_sensitive_path(&target, sec)?;
    Ok(target)
}

pub async fn handle_read_workspace_file(
    State(st): State<AppState>,
    Query(q): Query<FilePathQuery>,
) -> impl IntoResponse {
    let cfg = st.runtime.config().snapshot().await;
    let target = match resolve_safe_workspace_file(&cfg.agent.workspace, &q.path, &cfg.security) {
        Ok(p) => p,
        Err(e) => return (StatusCode::BAD_REQUEST, Json(json!({ "error": e }))),
    };
    match fs::read_to_string(&target) {
        Ok(content) => (
            StatusCode::OK,
            Json(json!({ "path": q.path, "content": content })),
        ),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "error": format!("读取文件失败: {e}") })),
        ),
    }
}

#[derive(Deserialize)]
pub struct WriteWorkspaceFileRequest {
    pub path: String,
    pub content: String,
}

pub async fn handle_write_workspace_file(
    State(st): State<AppState>,
    Json(req): Json<WriteWorkspaceFileRequest>,
) -> impl IntoResponse {
    let cfg = st.runtime.config().snapshot().await;
    let target = match resolve_safe_workspace_file(&cfg.agent.workspace, &req.path, &cfg.security) {
        Ok(p) => p,
        Err(e) => return (StatusCode::BAD_REQUEST, Json(json!({ "ok": false, "error": e }))),
    };
    if let Err(e) = fs::write(&target, req.content.as_bytes()) {
        return (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "ok": false, "error": format!("保存文件失败: {e}") })),
        );
    }
    if req.path == "MEMORY.md" || req.path == "DREAMS.md" || req.path.starts_with("memory/") {
        let _ = st.memory.sync_workspace_markdown(&cfg.agent.workspace);
    }
    (
        StatusCode::OK,
        Json(json!({ "ok": true, "path": req.path, "bytes": req.content.len() })),
    )
}

// =========================================================================
// 5. 持久化提醒创建 & 静态 Cron 可视化 CRUD
// =========================================================================

#[derive(Deserialize)]
pub struct CreateReminderRequest {
    pub title: String,
    pub message: String,
    #[serde(default)]
    pub delay_minutes: Option<f64>,
    #[serde(default)]
    pub fire_at: Option<String>,
    #[serde(default)]
    pub repeat: Option<String>,
    #[serde(default)]
    pub target_session: Option<String>,
}

pub async fn handle_create_reminder(
    State(st): State<AppState>,
    Json(req): Json<CreateReminderRequest>,
) -> impl IntoResponse {
    let cfg = st.runtime.config().snapshot().await;
    let title = req.title.trim();
    let message = req.message.trim();
    if title.is_empty() || message.is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "ok": false, "error": "标题与提醒内容不能为空" })),
        );
    }
    let tz_secs = parse_timezone_offset_secs(&cfg.agent.timezone);
    let offset = FixedOffset::east_opt(tz_secs)
        .unwrap_or_else(|| FixedOffset::east_opt(8 * 3600).expect("valid +08:00"));
    let now = Utc::now();
    let repeat_spec = req
        .repeat
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToString::to_string);

    let fire_at = if let Some(raw) = req.fire_at.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
        match parse_local_or_rfc3339(raw, offset) {
            Some(dt) => dt,
            None => {
                return (
                    StatusCode::BAD_REQUEST,
                    Json(json!({ "ok": false, "error": "时间格式请使用 YYYY-MM-DD HH:MM 或 RFC3339" })),
                );
            }
        }
    } else if let Some(mins) = req.delay_minutes.filter(|&m| m > 0.0) {
        now + ChronoDuration::seconds((mins * 60.0).round() as i64)
    } else if let Some(spec) = repeat_spec.as_deref() {
        match cheshire_memory::store::compute_next_repeat_fire(now, spec, tz_secs) {
            Some(dt) => dt,
            None => {
                return (
                    StatusCode::BAD_REQUEST,
                    Json(json!({ "ok": false, "error": format!("无效重复规则: {spec}") })),
                );
            }
        }
    } else {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "ok": false, "error": "请填写延迟分钟数、触发时间或重复规则之一" })),
        );
    };

    let raw_target = req
        .target_session
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|t| {
            cfg.security
                .target_aliases
                .get(t)
                .cloned()
                .unwrap_or_else(|| t.to_string())
        })
        .unwrap_or_else(|| cfg.hooks.wake_target_session.clone());

    if let Err(e) = check_outbound_target(&raw_target, &cfg.security) {
        return (StatusCode::FORBIDDEN, Json(json!({ "ok": false, "error": e })));
    }

    let id = format!("rem-{}", &Uuid::new_v4().to_string()[..8]);
    let rec = ReminderRecord {
        id: id.clone(),
        session_id: raw_target.clone(),
        channel: raw_target.split(':').next().unwrap_or("console").to_string(),
        title: title.to_string(),
        message: message.to_string(),
        fire_at,
        repeat_spec,
        status: "pending".into(),
        created_at: now,
        last_fired_at: None,
    };

    match st.memory.add_reminder(&rec).await {
        Ok(_) => (StatusCode::OK, Json(json!({ "ok": true, "reminder": rec }))),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "ok": false, "error": format!("{e:#}") })),
        ),
    }
}

#[derive(Deserialize)]
pub struct CronMutationRequest {
    /// "upsert" | "delete" | "toggle"
    pub op: String,
    #[serde(default)]
    pub name: Option<String>,
    /// 编辑并重命名既有任务时携带原任务名，避免产生重复条目
    #[serde(default)]
    pub original_name: Option<String>,
    #[serde(default)]
    pub enabled: Option<bool>,
    #[serde(default)]
    pub job: Option<CronJobConfig>,
}

pub async fn handle_mutate_cron(
    State(st): State<AppState>,
    Json(req): Json<CronMutationRequest>,
) -> impl IntoResponse {
    let op = req.op.clone();
    let res = st
        .runtime
        .config()
        .update_and_persist(move |cfg| match op.as_str() {
            "upsert" => {
                if let Some(job) = req.job.clone()
                    && !job.name.trim().is_empty()
                    && !job.schedule.trim().is_empty()
                {
                    let match_name = req
                        .original_name
                        .as_deref()
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .unwrap_or(&job.name);
                    if let Some(existing) = cfg.cron.iter_mut().find(|c| c.name == match_name) {
                        *existing = job.clone();
                        // 如果改名后与另一条重名，去掉后者保持唯一
                        let keep_name = job.name;
                        let mut seen = false;
                        cfg.cron.retain(|c| {
                            if c.name == keep_name {
                                if seen {
                                    return false;
                                }
                                seen = true;
                            }
                            true
                        });
                    } else if let Some(existing) = cfg.cron.iter_mut().find(|c| c.name == job.name) {
                        *existing = job;
                    } else {
                        cfg.cron.push(job);
                    }
                }
            }
            "delete" => {
                if let Some(ref name) = req.name {
                    cfg.cron.retain(|c| c.name != *name);
                }
            }
            "toggle" => {
                if let Some(ref name) = req.name
                    && let Some(en) = req.enabled
                    && let Some(existing) = cfg.cron.iter_mut().find(|c| c.name == *name)
                {
                    existing.enabled = en;
                }
            }
            _ => {}
        })
        .await;
    match res {
        Ok(cfg) => (StatusCode::OK, Json(json!({ "ok": true, "cron": cfg.cron }))),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "ok": false, "error": format!("{e:#}") })),
        ),
    }
}

#[derive(Deserialize)]
pub struct RunCronRequest {
    pub name: String,
}

/// 手动立即试跑一条静态 `[[cron]]` 任务（与 heartbeat.rs 调度投递格式完全一致）
pub async fn handle_run_cron_now(
    State(st): State<AppState>,
    Json(req): Json<RunCronRequest>,
) -> impl IntoResponse {
    let cfg = st.runtime.config().snapshot().await;
    let Some(job) = cfg.cron.iter().find(|c| c.name == req.name.trim()).cloned() else {
        return (
            StatusCode::NOT_FOUND,
            Json(json!({ "ok": false, "error": format!("未找到静态 Cron 任务: {}", req.name) })),
        );
    };
    if !job.silent
        && let Err(e) = check_outbound_target(&job.target_session, &cfg.security)
    {
        return (
            StatusCode::FORBIDDEN,
            Json(json!({ "ok": false, "error": e })),
        );
    }
    let channel = if job.silent {
        "cron".to_string()
    } else {
        job.target_session
            .split(':')
            .next()
            .unwrap_or("cron")
            .to_string()
    };
    let sid = if job.silent {
        format!("cron:{}", job.name)
    } else {
        job.target_session.clone()
    };
    let msg = InboundMessage {
        id: Uuid::new_v4().to_string(),
        channel,
        session_id: sid.clone(),
        sender_id: "cron".into(),
        sender_name: Some(format!("Cron:{}", job.name)),
        text: job.prompt.clone(),
        attachments: Vec::new(),
        reply_meta: json!({ "source": "cron", "cron_name": job.name, "manual_run": true }),
        quote: None,
        bypass_debounce: true,
        timestamp: Utc::now(),
    };
    match st.runtime.submit(msg).await {
        Ok(_) => (
            StatusCode::OK,
            Json(json!({
                "ok": true,
                "name": job.name,
                "session_id": sid,
                "silent": job.silent,
            })),
        ),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "ok": false, "error": format!("{e:#}") })),
        ),
    }
}

// =========================================================================
// 6. 系统诊断 Doctor（并发探测所有外部依赖与本机存储健康度）
// =========================================================================

fn is_local_or_private_url(raw: &str) -> bool {
    let Ok(url) = Url::parse(raw) else {
        return false;
    };
    let Some(host) = url.host_str() else {
        return false;
    };
    let h = host.trim_matches(['[', ']']).to_ascii_lowercase();
    if h == "localhost" {
        return true;
    }
    if let Ok(ip) = h.parse::<IpAddr>() {
        return match ip {
            IpAddr::V4(v4) => v4.is_loopback() || v4.is_private(),
            IpAddr::V6(v6) => v6.is_loopback() || v6.is_unique_local(),
        };
    }
    false
}

fn build_probe_url(raw: &str, suffix: &str) -> String {
    let trimmed = raw.trim().trim_end_matches('/');
    if suffix.is_empty() || trimmed.ends_with(suffix) {
        return trimmed.to_string();
    }
    format!("{trimmed}{suffix}")
}

fn make_check(id: &str, name: &str, status: &str, latency_ms: Option<u64>, detail: String) -> Value {
    json!({
        "id": id,
        "name": name,
        "status": status,
        "latency_ms": latency_ms,
        "detail": detail,
    })
}

async fn probe_http_endpoint(
    id: &str,
    name: &str,
    url_opt: Option<&str>,
    suffix: &str,
    auth_token: Option<&str>,
    local_http: &Client,
    public_http: &Client,
) -> Value {
    let Some(raw) = url_opt.map(str::trim).filter(|s| !s.is_empty()) else {
        return make_check(id, name, "skipped", None, "未配置端点".into());
    };
    let url = build_probe_url(raw, suffix);
    let client = if is_local_or_private_url(&url) {
        local_http
    } else {
        public_http
    };
    let mut req = client.get(&url);
    if let Some(tok) = auth_token.map(str::trim).filter(|s| !s.is_empty()) {
        req = req.bearer_auth(tok);
    }
    let started = Instant::now();
    match req.send().await {
        Ok(resp) => {
            let ms = started.elapsed().as_millis() as u64;
            let code = resp.status().as_u16();
            if (200..400).contains(&code) {
                make_check(id, name, "ok", Some(ms), format!("HTTP {code} 可达"))
            } else if matches!(code, 404 | 405 | 422) {
                // 很多 POST-only 推理接口对 GET 返回 404/405/422，说明服务本身已在线响应
                make_check(
                    id,
                    name,
                    "ok",
                    Some(ms),
                    format!("服务在线（GET 返回 HTTP {code}）"),
                )
            } else if matches!(code, 401 | 403) {
                make_check(id, name, "warn", Some(ms), format!("HTTP {code} 鉴权未通过或受限"))
            } else {
                make_check(id, name, "bad", Some(ms), format!("HTTP {code} 异常"))
            }
        }
        Err(e) => {
            let ms = started.elapsed().as_millis() as u64;
            make_check(id, name, "bad", Some(ms), format!("连接失败: {e}"))
        }
    }
}

pub async fn handle_diagnostics(State(st): State<AppState>) -> impl IntoResponse {
    let cfg = st.runtime.config().snapshot().await;
    let tel = st.runtime.engine().telemetry().snapshot().await;
    let all_tools = st.runtime.engine().tools().list_all_definitions().await;

    let local_http = Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(3))
        .build()
        .unwrap_or_else(|_| Client::new());
    let public_http = Client::builder()
        .timeout(Duration::from_secs(3))
        .build()
        .unwrap_or_else(|_| Client::new());

    let llm_key = cfg.llm.resolved_api_key();
    let fb_key = cfg.llm.fallback_api_key.as_deref().unwrap_or("");
    let rerank_key = if cfg.memory.rerank_api_key.trim().is_empty() {
        llm_key.as_str()
    } else {
        cfg.memory.rerank_api_key.as_str()
    };
    let emb_key = cfg.memory.embedding_api_key.as_str();
    let breeze_key = cfg.multimodal.breeze_api_key.as_str();
    let asr_key = cfg.multimodal.resolved_asr_api_key();
    let searx_tok = cfg.web.resolved_searxng_token();
    let cdp_url_opt = if cfg.browser.enabled {
        Some(cfg.browser.cdp_url.as_str())
    } else {
        None
    };

    let (c_llm, c_fb, c_rerank, c_emb, c_tts, c_asr, c_vl4b, c_comfy, c_searx, c_cdp) = tokio::join!(
        probe_http_endpoint(
            "llm_primary",
            "主模型路由 (LLM)",
            Some(cfg.llm.base_url.as_str()),
            "/models",
            Some(llm_key.as_str()),
            &local_http,
            &public_http,
        ),
        probe_http_endpoint(
            "llm_fallback",
            "备用模型 (Fallback)",
            cfg.llm.fallback_base_url.as_deref(),
            "/models",
            Some(fb_key),
            &local_http,
            &public_http,
        ),
        probe_http_endpoint(
            "rerank",
            "重排服务 (Rerank)",
            cfg.memory.rerank_url.as_deref(),
            "",
            Some(rerank_key),
            &local_http,
            &public_http,
        ),
        probe_http_endpoint(
            "embedding",
            "向量嵌入 (Embedding)",
            cfg.memory.embedding_url.as_deref(),
            "",
            Some(emb_key),
            &local_http,
            &public_http,
        ),
        probe_http_endpoint(
            "breeze_tts",
            "语音合成 (TTS)",
            cfg.multimodal.breeze_url.as_deref(),
            "",
            Some(breeze_key),
            &local_http,
            &public_http,
        ),
        probe_http_endpoint(
            "asr",
            "语音识别 (ASR)",
            cfg.multimodal.asr_url.as_deref(),
            "",
            Some(asr_key.as_str()),
            &local_http,
            &public_http,
        ),
        probe_http_endpoint(
            "vl4b",
            "专职识图 (VL4B)",
            cfg.multimodal.vl4b_url.as_deref(),
            "",
            None,
            &local_http,
            &public_http,
        ),
        probe_http_endpoint(
            "comfyui",
            "生图服务 (ComfyUI)",
            cfg.multimodal.comfy_url.as_deref(),
            "/system_stats",
            None,
            &local_http,
            &public_http,
        ),
        probe_http_endpoint(
            "searxng",
            "联网搜索 (SearXNG)",
            cfg.web.searxng_url.as_deref(),
            "",
            Some(searx_tok.as_str()),
            &local_http,
            &public_http,
        ),
        probe_http_endpoint(
            "browser_cdp",
            "共用浏览器 (CDP)",
            cdp_url_opt,
            "/json/version",
            None,
            &local_http,
            &public_http,
        ),
    );

    let qq_check = if !cfg.channels.qqbot.enabled {
        make_check("qqbot", "QQBot 网关", "skipped", None, "已停用".into())
    } else if tel.qqbot_connected {
        make_check(
            "qqbot",
            "QQBot 网关",
            "ok",
            None,
            format!("已连接（重连 {} 次）", tel.qqbot_reconnects),
        )
    } else {
        make_check("qqbot", "QQBot 网关", "bad", None, "已启用但当前未连接".into())
    };

    let mcp_enabled = cfg.mcp.servers.iter().filter(|s| s.enabled).count();
    let mcp_tools = all_tools.iter().filter(|t| t.name.starts_with("mcp__")).count();
    let mcp_status = if mcp_enabled == 0 {
        "skipped"
    } else if mcp_tools > 0 {
        "ok"
    } else {
        "warn"
    };
    let mcp_check = make_check(
        "mcp",
        "MCP 外部工具",
        mcp_status,
        None,
        format!(
            "配置 {} 个（启用 {} 个），已注册 {} 个 MCP 工具",
            cfg.mcp.servers.len(),
            mcp_enabled,
            mcp_tools
        ),
    );

    let ws_ok = cfg.agent.workspace.is_dir();
    let ws_check = make_check(
        "workspace",
        "工作区目录",
        if ws_ok { "ok" } else { "bad" },
        None,
        format!(
            "{}（{}）",
            cfg.agent.workspace.display(),
            if ws_ok { "可访问" } else { "目录不存在" }
        ),
    );

    let (embedded, total) = st.memory.embedding_counts(&cfg.memory.embedding_model);
    let db_path = cfg.agent.data_dir.join(format!("{}.db", cfg.agent.id));
    let db_size_text = fs::metadata(&db_path)
        .map(|m| format!("{:.2} MB", m.len() as f64 / (1024.0 * 1024.0)))
        .unwrap_or_else(|_| "未找到或自定义路径".into());
    let db_check = make_check(
        "sqlite",
        "SQLite 记忆库",
        "ok",
        None,
        format!("数据库 {db_size_text} · 向量索引 {embedded}/{total}"),
    );

    let cfg_path = st.runtime.config().path().display().to_string();
    let cfg_check = make_check(
        "config_file",
        "配置文件",
        if st.runtime.config().path().is_file() { "ok" } else { "bad" },
        None,
        cfg_path,
    );

    let checks = vec![
        c_llm, c_fb, c_rerank, c_emb, c_tts, c_asr, c_vl4b, c_comfy, c_searx, c_cdp, qq_check,
        mcp_check, ws_check, db_check, cfg_check,
    ];
    let mut ok_n = 0usize;
    let mut warn_n = 0usize;
    let mut bad_n = 0usize;
    let mut skipped_n = 0usize;
    for c in &checks {
        match c.get("status").and_then(Value::as_str).unwrap_or("") {
            "ok" => ok_n += 1,
            "warn" => warn_n += 1,
            "bad" => bad_n += 1,
            _ => skipped_n += 1,
        }
    }

    Json(json!({
        "ok": true,
        "checked_at": Utc::now().to_rfc3339(),
        "summary": {
            "ok": ok_n,
            "warn": warn_n,
            "bad": bad_n,
            "skipped": skipped_n,
        },
        "checks": checks,
    }))
}

fn parse_local_or_rfc3339(raw: &str, offset: FixedOffset) -> Option<DateTime<Utc>> {
    if let Ok(dt) = DateTime::parse_from_rfc3339(raw) {
        return Some(dt.with_timezone(&Utc));
    }
    let normalized = raw.replace('T', " ");
    for fmt in [
        "%Y-%m-%d %H:%M:%S",
        "%Y-%m-%d %H:%M",
        "%Y/%m/%d %H:%M:%S",
        "%Y/%m/%d %H:%M",
    ] {
        if let Ok(naive) = NaiveDateTime::parse_from_str(&normalized, fmt)
            && let Some(local) = offset.from_local_datetime(&naive).single()
        {
            return Some(local.with_timezone(&Utc));
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;
    use cheshire_core::config::{AgentSection, LlmSection};

    fn sample_cfg() -> AgentConfig {
        let mut cfg = AgentConfig {
            agent: AgentSection {
                id: "demo".into(),
                name: "Demo".into(),
                workspace: PathBuf::from("/tmp/ws"),
                data_dir: PathBuf::from("/tmp/data"),
                timezone: "+08:00".into(),
                max_tool_steps: 16,
                max_context_tokens: 480_000,
                compact_trigger_tokens: 380_000,
                keep_recent_messages: 24,
                bootstrap_max_chars: 45_000,
                bootstrap_files: vec!["IDENTITY.md".into()],
            },
            llm: LlmSection {
                base_url: "http://127.0.0.1:8000/v1".into(),
                api_key: "sk-primary-secret-123456".into(),
                api_key_env: None,
                model: "test-model".into(),
                fallback_base_url: Some("http://127.0.0.1:8001/v1".into()),
                fallback_api_key: Some("sk-fallback-secret-999999".into()),
                fallback_model: Some("fb-model".into()),
                temperature: None,
                max_tokens: 8192,
                timeout_secs: 120,
                vision_max_edge: 1568,
                vision_jpeg_quality: 85,
                extra_body: BTreeMap::new(),
            },
            server: Default::default(),
            companion: Default::default(),
            hooks: Default::default(),
            multimodal: Default::default(),
            memory: Default::default(),
            channels: Default::default(),
            mcp: Default::default(),
            tools: Default::default(),
            web: Default::default(),
            browser: Default::default(),
            security: Default::default(),
            cron: Vec::new(),
        };
        cfg.server.auth_token = Some("srv-auth-token-abcdef".into());
        cfg.multimodal.breeze_api_key = "breeze-key-xyz".into();
        cfg.multimodal.asr_api_key = "asr-key-xyz".into();
        cfg.memory.rerank_api_key = "rerank-key-xyz".into();
        cfg.memory.embedding_api_key = "emb-key-xyz".into();
        cfg.channels.qqbot.client_secret = "qq-client-secret-1234".into();
        cfg.channels.a2a.peers.insert(
            "peer1".into(),
            A2aPeerConfig {
                token: "a2a-in-token-123456".into(),
                url: Some("http://127.0.0.1:23939/a2a/v1".into()),
                outbound_token: Some("a2a-out-token-654321".into()),
            },
        );
        cfg.web.searxng_token = "searx-token-secret".into();
        cfg.web.deepseek_search_api_key = "ds-search-key-secret".into();
        let mut env = BTreeMap::new();
        env.insert("API_TOKEN".into(), "mcp-env-secret-1".into());
        env.insert("PUBLIC_FLAG".into(), "1".into());
        let mut headers = BTreeMap::new();
        headers.insert("Authorization".into(), "Bearer header-secret-2".into());
        headers.insert("X-Mode".into(), "fast".into());
        cfg.mcp.servers.push(McpServerConfig {
            name: "demo_mcp".into(),
            transport: "http".into(),
            enabled: true,
            command: None,
            args: Vec::new(),
            env,
            url: Some("http://127.0.0.1:9000/mcp".into()),
            headers,
            timeout_secs: 60,
        });
        cfg
    }

    #[test]
    fn redact_config_masks_all_secrets_and_preserves_plain_fields() {
        let cfg = sample_cfg();
        let red = redact_config_for_preview(&cfg);
        assert_eq!(red.llm.api_key, REDACTED_MARKER);
        assert_eq!(red.llm.fallback_api_key.as_deref(), Some(REDACTED_MARKER));
        assert_eq!(red.server.auth_token.as_deref(), Some(REDACTED_MARKER));
        assert_eq!(red.multimodal.breeze_api_key, REDACTED_MARKER);
        assert_eq!(red.multimodal.asr_api_key, REDACTED_MARKER);
        assert_eq!(red.memory.rerank_api_key, REDACTED_MARKER);
        assert_eq!(red.memory.embedding_api_key, REDACTED_MARKER);
        assert_eq!(red.channels.qqbot.client_secret, REDACTED_MARKER);
        assert_eq!(red.channels.a2a.peers["peer1"].token, REDACTED_MARKER);
        assert_eq!(
            red.channels.a2a.peers["peer1"].outbound_token.as_deref(),
            Some(REDACTED_MARKER)
        );
        assert_eq!(red.web.searxng_token, REDACTED_MARKER);
        assert_eq!(red.web.deepseek_search_api_key, REDACTED_MARKER);
        assert_eq!(red.mcp.servers[0].env["API_TOKEN"], REDACTED_MARKER);
        assert_eq!(red.mcp.servers[0].env["PUBLIC_FLAG"], "1");
        assert_eq!(red.mcp.servers[0].headers["Authorization"], REDACTED_MARKER);
        assert_eq!(red.mcp.servers[0].headers["X-Mode"], "fast");
        assert_eq!(red.llm.model, "test-model");
        assert_eq!(red.agent.name, "Demo");
    }

    #[test]
    fn sensitive_kv_key_detection() {
        for k in [
            "Authorization",
            "api_key",
            "BILI_TOKEN",
            "client_secret",
            "Cookie",
            "DB_PASSWORD",
            "passwd",
        ] {
            assert!(is_sensitive_kv_key(k), "expected sensitive: {k}");
        }
        for k in ["PUBLIC_FLAG", "X-Mode", "HOST", "PORT", "TIMEOUT"] {
            assert!(!is_sensitive_kv_key(k), "expected non-sensitive: {k}");
        }
    }

    #[test]
    fn mcp_and_a2a_updates_preserve_redacted_or_empty_secrets() {
        let cfg = sample_cfg();
        let a2a_in = vec![json!({
            "name": "peer1",
            "url": "http://127.0.0.1:24600/a2a/v1",
            "token": "",
            "outbound_token": REDACTED_MARKER,
        })];
        let a2a_out = parse_a2a_peer_updates(&a2a_in, &cfg.channels.a2a.peers);
        assert_eq!(a2a_out["peer1"].token, "a2a-in-token-123456");
        assert_eq!(
            a2a_out["peer1"].outbound_token.as_deref(),
            Some("a2a-out-token-654321")
        );
        assert_eq!(
            a2a_out["peer1"].url.as_deref(),
            Some("http://127.0.0.1:24600/a2a/v1")
        );

        let mcp_in = vec![json!({
            "name": "demo_mcp",
            "transport": "http",
            "enabled": true,
            "url": "http://127.0.0.1:9001/mcp",
            "env": { "API_TOKEN": REDACTED_MARKER, "PUBLIC_FLAG": "2" },
            "headers": { "Authorization": REDACTED_MARKER, "X-Mode": "slow" }
        })];
        let mcp_out = parse_mcp_server_updates(&mcp_in, &cfg.mcp.servers);
        assert_eq!(mcp_out[0].env["API_TOKEN"], "mcp-env-secret-1");
        assert_eq!(mcp_out[0].env["PUBLIC_FLAG"], "2");
        assert_eq!(mcp_out[0].headers["Authorization"], "Bearer header-secret-2");
        assert_eq!(mcp_out[0].headers["X-Mode"], "slow");
    }
}
