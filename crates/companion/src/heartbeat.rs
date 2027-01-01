//! 后台随机抖动静音心跳与凌晨 03:00 做梦归档 + Git 自动快照调度器。
//! 核心铁律：唤醒 ≠ 说话。外部 `wake_check_cmd` 退出码非 0 时，Rust 直接安静跳过（0 LLM、0 显存）。

use crate::actor::CompanionRuntime;
use crate::hooks::{HookRunner, WakeDecision};
use cheshire_core::kv_prompt::parse_timezone_offset_secs;
use cheshire_core::{InboundMessage, ReminderStore};
use cheshire_memory::WorkspaceLoader;
use cheshire_memory::store::parse_duration_secs;
use chrono::{Datelike, FixedOffset, NaiveTime, Timelike, Utc};
use rand::Rng;
use serde_json::json;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::process::Command;
use tokio_util::sync::CancellationToken;
use tracing::{info, warn};
use uuid::Uuid;

pub fn spawn_background_schedulers(
    runtime: Arc<CompanionRuntime>,
    reminders: Arc<dyn ReminderStore>,
    shutdown: CancellationToken,
) {
    let rt_hb = Arc::clone(&runtime);
    let sd_hb = shutdown.clone();
    tokio::spawn(async move {
        heartbeat_loop(rt_hb, sd_hb).await;
    });

    let rt_dr = Arc::clone(&runtime);
    let sd_dr = shutdown.clone();
    tokio::spawn(async move {
        dream_loop(rt_dr, sd_dr).await;
    });

    let rt_rem = runtime;
    let sd_rem = shutdown;
    tokio::spawn(async move {
        reminder_and_cron_loop(rt_rem, reminders, sd_rem).await;
    });
}

/// 执行单次静音心跳判定（供定时循环与 Web 调试台“手动测试心跳”共用）
pub async fn trigger_heartbeat_once(runtime: &Arc<CompanionRuntime>) -> (bool, String) {
    let cfg = runtime.config().snapshot().await;
    let _ = HookRunner::run_heartbeat_tick(&cfg).await;

    match HookRunner::run_wake_check(&cfg).await {
        WakeDecision::Silent { detail } => {
            runtime
                .engine()
                .telemetry()
                .record_heartbeat(false, detail.clone())
                .await;
            (false, detail)
        }
        WakeDecision::Wake { detail } => {
            // 跨会话活跃门控：若主人 15 分钟内在其他通道（如 MC / Console）刚刚互动过，安静跳过避免割裂感
            let active_items = runtime.engine().awareness().active_items().await;
            let now = Utc::now();
            if let Some(recent) = active_items.iter().find(|item| {
                item.source.starts_with("active_session:")
                    && (now - item.observed_at) < chrono::Duration::seconds(900)
            }) {
                let reason = format!("跨会话刚刚活跃，暂不打扰: {}", recent.summary);
                info!(reason = %reason, "静音心跳被跨会话活跃状态门控跳过");
                runtime
                    .engine()
                    .telemetry()
                    .record_heartbeat(false, reason.clone())
                    .await;
                return (false, reason);
            }

            info!(detail = %detail, "静音心跳判定通过，按需加载惦记文档并唤醒推理");
            runtime
                .engine()
                .telemetry()
                .record_heartbeat(true, detail.clone())
                .await;

            let loader = WorkspaceLoader::from_config(&cfg);
            let mut wake_blocks = loader.load_ephemeral_files(&cfg.hooks.wake_prompt_files);
            // 唤醒判定原始 JSON 仅注入临时上下文块（不写入主会话历史、不暴露内部数值给日记提炼器）
            if !detail.trim().is_empty() {
                wake_blocks.push(("wake_decision_signal".to_string(), detail.clone()));
            }

            let target_session = cfg.hooks.wake_target_session.clone();
            let channel = target_session
                .split(':')
                .next()
                .unwrap_or("console")
                .to_string();

            let wake_msg = InboundMessage {
                id: Uuid::new_v4().to_string(),
                channel,
                session_id: target_session,
                sender_id: "heartbeat".into(),
                sender_name: Some("内心惦记唤醒".into()),
                text: "[系统静默唤醒通知] 惦记模式判定通过。\
                    请结合附带的惦记文档、唤醒信号与当前隐藏状态，自行决定是否真的开口说一句最自然的话；\
                    如果决定现在不打扰，请只回复 [SILENT]，不要附加任何括号说明或内心独白。"
                    .into(),
                attachments: Vec::new(),
                reply_meta: json!({ "source": "heartbeat" }),
                quote: None,
                bypass_debounce: true,
                timestamp: now,
            };

            if let Err(err) = runtime.submit_wake(wake_msg, wake_blocks).await {
                warn!("投递心跳唤醒消息失败: {err:#}");
            }
            (true, detail)
        }
    }
}

async fn heartbeat_loop(runtime: Arc<CompanionRuntime>, shutdown: CancellationToken) {
    loop {
        let cfg = runtime.config().snapshot().await;
        if !cfg.hooks.heartbeat_enabled {
            tokio::select! {
                _ = shutdown.cancelled() => break,
                _ = tokio::time::sleep(Duration::from_secs(30)) => continue,
            }
        }

        let base = cfg.hooks.heartbeat_interval_secs.max(60) as i64;
        let jitter = cfg.hooks.heartbeat_jitter_secs as i64;
        let delta = if jitter > 0 {
            rand::rng().random_range(-jitter..=jitter)
        } else {
            0
        };
        let sleep_secs = (base + delta).max(30) as u64;

        tokio::select! {
            _ = shutdown.cancelled() => break,
            _ = tokio::time::sleep(Duration::from_secs(sleep_secs)) => {}
        }

        let cfg = runtime.config().snapshot().await;
        if !cfg.hooks.heartbeat_enabled {
            continue;
        }
        let _ = trigger_heartbeat_once(&runtime).await;
    }
}

async fn dream_loop(runtime: Arc<CompanionRuntime>, shutdown: CancellationToken) {
    let mut last_dream_day: Option<(i32, u32)> = None;
    loop {
        tokio::select! {
            _ = shutdown.cancelled() => break,
            _ = tokio::time::sleep(Duration::from_secs(45)) => {}
        }

        let cfg = runtime.config().snapshot().await;
        if !cfg.hooks.dream_enabled {
            continue;
        }
        let tz_secs = parse_timezone_offset_secs(&cfg.agent.timezone);
        let offset = FixedOffset::east_opt(tz_secs)
            .unwrap_or_else(|| FixedOffset::east_opt(8 * 3600).expect("valid +08:00"));
        let local = Utc::now().with_timezone(&offset);
        let today = (local.year(), local.ordinal());

        if local.hour() == cfg.hooks.dream_hour
            && local.minute() == cfg.hooks.dream_minute
            && last_dream_day != Some(today)
        {
            last_dream_day = Some(today);
            let date_str = local.format("%Y-%m-%d").to_string();
            info!(date = %date_str, "触发每日做梦与记忆整理任务");
            let prompt = cfg.hooks.dream_prompt.clone().unwrap_or_else(|| {
                "现在是凌晨做梦整理时间。请回顾今日 memory 日志与近期对话：\
                1. 用 `memory_append` 或 `edit_file` 将值得长期留存的新事实整理进 MEMORY.md（控制简洁不膨胀）；\
                2. 用 `write_file`（append=true）在 DREAMS.md 写下一段今晚简短的梦境与思绪碎片。\
                完成后简要回报即可，不要外发 QQ 消息。请全程使用简体中文汇报；向 DREAMS.md 追加内容时务必以两个换行符（\n\n## ...）开头，避免与上一篇末尾粘连。".to_string()
            });
            let msg = InboundMessage {
                id: Uuid::new_v4().to_string(),
                channel: "dream".into(),
                session_id: format!("dream:{date_str}"),
                sender_id: "scheduler".into(),
                sender_name: Some("DreamScheduler".into()),
                text: prompt,
                attachments: Vec::new(),
                reply_meta: json!({ "source": "dream" }),
                quote: None,
                bypass_debounce: true,
                timestamp: Utc::now(),
            };
            match runtime.request(msg, None).await {
                Ok(_) => {
                    if cfg.hooks.dream_git_snapshot {
                        run_workspace_git_snapshot(&cfg.agent.workspace, &date_str).await;
                    }
                }
                Err(err) => warn!("执行做梦任务失败: {err:#}"),
            }
        }
    }
}

/// 每日做梦完成后自动为 workspace 的记忆与人设文件打一个本地 Git 快照（无改动则安静跳过）
async fn run_workspace_git_snapshot(workspace: &std::path::Path, date_str: &str) {
    if !workspace.join(".git").exists() {
        return;
    }
    let add = Command::new("git")
        .args(["add", "--", "MEMORY.md", "DREAMS.md", "memory/"])
        .current_dir(workspace)
        .status()
        .await;
    if add.is_err() {
        return;
    }
    let diff = Command::new("git")
        .args(["diff", "--cached", "--quiet"])
        .current_dir(workspace)
        .status()
        .await;
    if let Ok(st) = diff
        && !st.success()
    {
        let commit_msg = format!("chore(dream): auto memory snapshot {date_str}");
        match Command::new("git")
            .args(["commit", "-m", &commit_msg])
            .current_dir(workspace)
            .output()
            .await
        {
            Ok(out) if out.status.success() => {
                info!(date = %date_str, "已完成每日记忆 Git 自动快照提交");
            }
            Ok(out) => {
                warn!(
                    "每日记忆 Git 快照提交失败: {}",
                    String::from_utf8_lossy(&out.stderr)
                );
            }
            Err(e) => warn!("调用 git 快照失败: {e}"),
        }
    }
}

/// 持久化定时提醒（SQLite reminders 表）+ 静态 [[cron]] 配置任务统一调度循环（10s 精度）
async fn reminder_and_cron_loop(
    runtime: Arc<CompanionRuntime>,
    reminders: Arc<dyn ReminderStore>,
    shutdown: CancellationToken,
) {
    let mut cron_last_slot: HashMap<String, String> = HashMap::new();
    let mut cron_last_every: HashMap<String, Instant> = HashMap::new();

    loop {
        tokio::select! {
            _ = shutdown.cancelled() => break,
            _ = tokio::time::sleep(Duration::from_secs(10)) => {}
        }

        let cfg = runtime.config().snapshot().await;
        let tz_secs = parse_timezone_offset_secs(&cfg.agent.timezone);
        let offset = FixedOffset::east_opt(tz_secs)
            .unwrap_or_else(|| FixedOffset::east_opt(8 * 3600).expect("valid +08:00"));
        let now = Utc::now();
        let local = now.with_timezone(&offset);

        // 1. 触发到期的 SQLite 持久化定时提醒
        match reminders.take_due_reminders(now, tz_secs).await {
            Ok(due_list) => {
                for rem in due_list {
                    info!(
                        id = %rem.id,
                        title = %rem.title,
                        target = %rem.session_id,
                        "持久化定时提醒到点触发"
                    );
                    let local_ts = local.format("%Y-%m-%d %H:%M").to_string();
                    let msg = InboundMessage {
                        id: Uuid::new_v4().to_string(),
                        channel: rem.channel.clone(),
                        session_id: rem.session_id.clone(),
                        sender_id: "reminder".into(),
                        sender_name: Some("定时提醒触发".into()),
                        text: format!(
                            "[定时提醒到点 · {local_ts}] 你此前约定好要提醒的事到时间啦：\n\
                             - 标题：{}\n- 内容：{}\n\
                             请用你平时自然温柔的语气把这件事提醒给主人（不要暴露系统标签或提醒 ID）。",
                            rem.title, rem.message
                        ),
                        attachments: Vec::new(),
                        reply_meta: json!({ "source": "reminder", "reminder_id": rem.id }),
                        quote: None,
                        bypass_debounce: true,
                        timestamp: now,
                    };
                    if let Err(err) = runtime.submit(msg).await {
                        warn!(id = %rem.id, "投递定时提醒消息失败: {err:#}");
                    }
                }
            }
            Err(err) => warn!("轮询 SQLite reminders 失败: {err:#}"),
        }

        // 2. 触发静态 [[cron]] 任务
        let slot_key = local.format("%Y-%m-%d %H:%M").to_string();
        let wd = local.weekday().number_from_monday();
        for job in &cfg.cron {
            if !job.enabled {
                continue;
            }
            let sched = job.schedule.trim().to_ascii_lowercase();
            let should_fire = if let Some(hm) = sched.strip_prefix("daily:") {
                if let Ok(t) = NaiveTime::parse_from_str(hm.trim(), "%H:%M") {
                    local.hour() == t.hour()
                        && local.minute() == t.minute()
                        && cron_last_slot.get(&job.name).map(String::as_str) != Some(slot_key.as_str())
                } else {
                    false
                }
            } else if let Some(hm) = sched.strip_prefix("weekday:") {
                if wd <= 5
                    && let Ok(t) = NaiveTime::parse_from_str(hm.trim(), "%H:%M")
                {
                    local.hour() == t.hour()
                        && local.minute() == t.minute()
                        && cron_last_slot.get(&job.name).map(String::as_str) != Some(slot_key.as_str())
                } else {
                    false
                }
            } else if let Some(dur_raw) = sched.strip_prefix("every:") {
                if let Some(secs) = parse_duration_secs(dur_raw).filter(|&s| s >= 60) {
                    cron_last_every
                        .get(&job.name)
                        .map(|t| t.elapsed() >= Duration::from_secs(secs))
                        .unwrap_or(true)
                } else {
                    false
                }
            } else {
                false
            };

            if should_fire {
                cron_last_slot.insert(job.name.clone(), slot_key.clone());
                cron_last_every.insert(job.name.clone(), Instant::now());
                info!(cron = %job.name, target = %job.target_session, "触发静态 [[cron]] 定时任务");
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
                    session_id: sid,
                    sender_id: "cron".into(),
                    sender_name: Some(format!("Cron:{}", job.name)),
                    text: job.prompt.clone(),
                    attachments: Vec::new(),
                    reply_meta: json!({ "source": "cron", "cron_name": job.name }),
                    quote: None,
                    bypass_debounce: true,
                    timestamp: now,
                };
                if let Err(err) = runtime.submit(msg).await {
                    warn!(cron = %job.name, "投递 cron 任务失败: {err:#}");
                }
            }
        }
    }
}
