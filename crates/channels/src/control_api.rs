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
use cheshire_core::config::QqGroupConfig;
use cheshire_core::kv_prompt::parse_timezone_offset_secs;
use cheshire_core::{
    ActorRole, ApprovalScope, ComputeLoadLevel, CronJobConfig, ReminderRecord, ReminderStore,
    check_outbound_target, check_sensitive_path, is_tool_visible_for_role,
};
use cheshire_memory::WorkspaceLoader;
use chrono::{DateTime, Duration as ChronoDuration, FixedOffset, NaiveDateTime, TimeZone, Utc};
use serde::Deserialize;
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::fs;
use std::path::{Path as StdPath, PathBuf};
use uuid::Uuid;

// =========================================================================
// 1. 全量脱敏配置读取与分区热保存（GET/POST /api/config）
// =========================================================================

pub async fn handle_get_full_config(State(st): State<AppState>) -> impl IntoResponse {
    let cfg = st.runtime.config().snapshot().await;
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

    Json(json!({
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
            "has_api_key": !cfg.llm.resolved_api_key().trim().is_empty(),
            "fallback_base_url": cfg.llm.fallback_base_url,
            "fallback_model": cfg.llm.fallback_model,
            "temperature": cfg.llm.temperature,
            "max_tokens": cfg.llm.max_tokens,
            "timeout_secs": cfg.llm.timeout_secs,
            "vision_max_edge": cfg.llm.vision_max_edge,
            "vision_jpeg_quality": cfg.llm.vision_jpeg_quality,
        },
        "companion": cfg.companion,
        "hooks": {
            "timeout_secs": cfg.hooks.timeout_secs,
            "heartbeat_enabled": cfg.hooks.heartbeat_enabled,
            "heartbeat_interval_secs": cfg.hooks.heartbeat_interval_secs,
            "heartbeat_jitter_secs": cfg.hooks.heartbeat_jitter_secs,
            "wake_target_session": cfg.hooks.wake_target_session,
            "wake_prompt_files": cfg.hooks.wake_prompt_files,
            "dream_enabled": cfg.hooks.dream_enabled,
            "dream_hour": cfg.hooks.dream_hour,
            "dream_minute": cfg.hooks.dream_minute,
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
            "rerank_min_score": cfg.memory.rerank_min_score,
            "rerank_timeout_secs": cfg.memory.rerank_timeout_secs,
            "embedding_url": cfg.memory.embedding_url,
            "embedding_model": cfg.memory.embedding_model,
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
                "dm_policy": cfg.channels.qqbot.dm_policy,
                "allow_from": cfg.channels.qqbot.allow_from,
                "require_mention_in_group": cfg.channels.qqbot.require_mention_in_group,
                "groups": cfg.channels.qqbot.groups,
                "max_attachment_bytes": cfg.channels.qqbot.max_attachment_bytes,
                "markdown_support": cfg.channels.qqbot.markdown_support,
            },
            "a2a": {
                "enabled": cfg.channels.a2a.enabled,
                "rate_limit_per_minute": cfg.channels.a2a.rate_limit_per_minute,
                "reply_timeout_ms": cfg.channels.a2a.reply_timeout_ms,
                "expose_agents": cfg.channels.a2a.expose_agents,
                "max_auto_turns": cfg.channels.a2a.max_auto_turns,
                "peers": a2a_peers,
            }
        },
        "tools": cfg.tools,
        "web": {
            "enabled": cfg.web.enabled,
            "searxng_url": cfg.web.searxng_url,
            "has_searxng_token": !cfg.web.resolved_searxng_token().trim().is_empty(),
            "deepseek_search_url": cfg.web.deepseek_search_url,
            "deepseek_search_model": cfg.web.deepseek_search_model,
            "has_deepseek_key": !cfg.web.resolved_deepseek_search_key().trim().is_empty(),
            "proxy_url": cfg.web.proxy_url,
            "jina_reader_enabled": cfg.web.jina_reader_enabled,
            "browser_fetch_enabled": !cfg.web.browser_fetch_cmd.is_empty(),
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
    let res = st
        .runtime
        .config()
        .update_and_persist(|cfg| {
            if let Some(a) = patch.get("agent").and_then(Value::as_object) {
                if let Some(v) = a.get("name").and_then(Value::as_str).filter(|s| !s.trim().is_empty()) {
                    cfg.agent.name = v.trim().to_string();
                }
                if let Some(v) = a.get("max_tool_steps").and_then(Value::as_u64) {
                    cfg.agent.max_tool_steps = (v as usize).clamp(1, 64);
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
            }

            if let Some(l) = patch.get("llm").and_then(Value::as_object) {
                if let Some(v) = l.get("model").and_then(Value::as_str).filter(|s| !s.trim().is_empty()) {
                    cfg.llm.model = v.trim().to_string();
                }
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
                    cfg.companion.bubble_max_count = (v as usize).clamp(1, 10);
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
            }

            if let Some(h) = patch.get("hooks").and_then(Value::as_object) {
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
                if let Some(v) = h.get("dream_enabled").and_then(Value::as_bool) {
                    cfg.hooks.dream_enabled = v;
                }
                if let Some(v) = h.get("dream_hour").and_then(Value::as_u64) {
                    cfg.hooks.dream_hour = (v as u32).min(23);
                }
                if let Some(v) = h.get("dream_minute").and_then(Value::as_u64) {
                    cfg.hooks.dream_minute = (v as u32).min(59);
                }
                if let Some(v) = h.get("dream_git_snapshot").and_then(Value::as_bool) {
                    cfg.hooks.dream_git_snapshot = v;
                }
            }

            if let Some(mm) = patch.get("multimodal").and_then(Value::as_object) {
                if let Some(v) = mm.get("breeze_voice").and_then(Value::as_str).filter(|s| !s.trim().is_empty()) {
                    cfg.multimodal.breeze_voice = v.trim().to_string();
                }
                if let Some(v) = mm.get("breeze_format").and_then(Value::as_str).filter(|s| !s.trim().is_empty()) {
                    cfg.multimodal.breeze_format = v.trim().to_string();
                }
                if let Some(v) = mm.get("asr_model").and_then(Value::as_str).filter(|s| !s.trim().is_empty()) {
                    cfg.multimodal.asr_model = v.trim().to_string();
                }
                if let Some(v) = mm.get("vl4b_model").and_then(Value::as_str).filter(|s| !s.trim().is_empty()) {
                    cfg.multimodal.vl4b_model = v.trim().to_string();
                }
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
                if let Some(v) = m.get("rerank_min_score").and_then(Value::as_f64) {
                    cfg.memory.rerank_min_score = v.clamp(-20.0, 20.0);
                }
                if let Some(v) = m.get("rerank_timeout_secs").and_then(Value::as_u64) {
                    cfg.memory.rerank_timeout_secs = v.clamp(2, 30);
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
                    if let Some(v) = q.get("dm_policy").and_then(Value::as_str)
                        && matches!(v, "open" | "allowlist")
                    {
                        cfg.channels.qqbot.dm_policy = v.to_string();
                    }
                    if let Some(arr) = q.get("allow_from").and_then(Value::as_array) {
                        cfg.channels.qqbot.allow_from = arr
                            .iter()
                            .filter_map(Value::as_str)
                            .map(|s| s.trim().to_string())
                            .filter(|s| !s.is_empty())
                            .collect();
                    }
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
                    if let Some(v) = a2a.get("rate_limit_per_minute").and_then(Value::as_u64) {
                        cfg.channels.a2a.rate_limit_per_minute = (v as u32).clamp(1, 300);
                    }
                    if let Some(v) = a2a.get("max_auto_turns").and_then(Value::as_u64) {
                        cfg.channels.a2a.max_auto_turns = (v as u32).clamp(1, 30);
                    }
                    if let Some(v) = a2a.get("reply_timeout_ms").and_then(Value::as_u64) {
                        cfg.channels.a2a.reply_timeout_ms = v.clamp(10_000, 600_000);
                    }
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
                if let Some(arr) = t.get("deny").and_then(Value::as_array) {
                    cfg.tools.deny = arr
                        .iter()
                        .filter_map(Value::as_str)
                        .map(|s| s.trim().to_string())
                        .filter(|s| !s.is_empty())
                        .collect();
                }
            }

            if let Some(w) = patch.get("web").and_then(Value::as_object) {
                if let Some(v) = w.get("enabled").and_then(Value::as_bool) {
                    cfg.web.enabled = v;
                }
                if let Some(v) = w.get("jina_reader_enabled").and_then(Value::as_bool) {
                    cfg.web.jina_reader_enabled = v;
                }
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
                if let Some(arr) = s.get("allowed_send_targets").and_then(Value::as_array) {
                    cfg.security.allowed_send_targets = arr
                        .iter()
                        .filter_map(Value::as_str)
                        .map(|x| x.trim().to_string())
                        .filter(|x| !x.is_empty())
                        .collect();
                }
                if let Some(cg) = s.get("compute_guard").and_then(Value::as_object) {
                    if let Some(v) = cg.get("enabled").and_then(Value::as_bool) {
                        cfg.security.compute_guard.enabled = v;
                    }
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
        Ok(_) => (StatusCode::OK, Json(json!({ "ok": true }))),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "ok": false, "error": format!("{e:#}") })),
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
                    if let Some(existing) = cfg.cron.iter_mut().find(|c| c.name == job.name) {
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
