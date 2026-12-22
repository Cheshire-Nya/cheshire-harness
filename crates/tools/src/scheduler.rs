//! 持久化定时提醒工具（写入 SQLite `reminders` 表，重启不丢，支持一次性与周期重复）：
//! - `schedule_reminder`：新增提醒（支持相对延迟如 delay_minutes/delay_secs，或本地时间 YYYY-MM-DD HH:MM / RFC3339，支持 daily:HH:MM / weekday:HH:MM / every:Nm 重复）
//! - `list_reminders`：列出待触发（或全部）提醒
//! - `cancel_reminder`：按 ID 取消提醒

use crate::registry::ToolHandler;
use async_trait::async_trait;
use cheshire_core::kv_prompt::parse_timezone_offset_secs;
use cheshire_core::{
    ConfigStore, ReminderRecord, ReminderStore, ToolCallContext, ToolDefinition, ToolOutput,
    check_outbound_target,
};
use chrono::{DateTime, Duration as ChronoDuration, FixedOffset, NaiveDateTime, TimeZone, Utc};
use serde_json::{Value, json};
use std::sync::Arc;
use uuid::Uuid;

pub fn build_scheduler_tools(
    config: Arc<ConfigStore>,
    reminders: Arc<dyn ReminderStore>,
) -> Vec<Arc<dyn ToolHandler>> {
    vec![
        Arc::new(ScheduleReminderTool {
            config: Arc::clone(&config),
            reminders: Arc::clone(&reminders),
        }),
        Arc::new(ListRemindersTool {
            config: Arc::clone(&config),
            reminders: Arc::clone(&reminders),
        }),
        Arc::new(CancelReminderTool { reminders }),
    ]
}

struct ScheduleReminderTool {
    config: Arc<ConfigStore>,
    reminders: Arc<dyn ReminderStore>,
}

#[async_trait]
impl ToolHandler for ScheduleReminderTool {
    fn definition(&self) -> ToolDefinition {
        ToolDefinition {
            name: "schedule_reminder".into(),
            description: "创建持久化定时提醒或循环闹钟（存入 SQLite，重启不丢）。到点会自动在目标会话提醒用户。支持 delay_minutes / delay_secs 相对延时，或 fire_at 本地时间（如 \"2026-12-20 08:00\" / RFC3339），以及可选重复规则 repeat（daily:08:00 / weekday:08:30 / every:2h）。".into(),
            parameters: json!({
                "type": "object",
                "properties": {
                    "title": { "type": "string", "description": "简短标题（如：喝水 / 起床 / 关火）" },
                    "message": { "type": "string", "description": "到点时提醒的事项内容" },
                    "delay_minutes": { "type": "number", "description": "多少分钟后触发（与 fire_at / delay_secs 任选其一）" },
                    "delay_secs": { "type": "integer", "description": "多少秒后触发（可选）" },
                    "fire_at": { "type": "string", "description": "触发时间：支持本地时间 \"YYYY-MM-DD HH:MM\" / \"YYYY-MM-DD HH:MM:SS\" 或 RFC3339" },
                    "repeat": { "type": "string", "description": "可选重复规则：\"daily:08:00\" / \"weekday:08:30\" / \"every:30m\" / \"every:2h\"" },
                    "target_session": { "type": "string", "description": "可选目标会话（默认当前会话或配置的默认私聊会话，支持别名如 owner）" }
                },
                "required": ["title", "message"]
            }),
            has_side_effects: true,
        }
    }

    async fn call(&self, args: Value, ctx: &ToolCallContext) -> ToolOutput {
        let cfg = self.config.snapshot().await;
        let Some(title) = args.get("title").and_then(Value::as_str).map(str::trim).filter(|s| !s.is_empty()) else {
            return ToolOutput::err("缺少参数 title");
        };
        let Some(message) = args.get("message").and_then(Value::as_str).map(str::trim).filter(|s| !s.is_empty()) else {
            return ToolOutput::err("缺少参数 message");
        };

        let tz_secs = parse_timezone_offset_secs(&cfg.agent.timezone);
        let offset = FixedOffset::east_opt(tz_secs)
            .unwrap_or_else(|| FixedOffset::east_opt(8 * 3600).expect("valid +08:00"));
        let now = Utc::now();

        let repeat_spec = args
            .get("repeat")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToString::to_string);

        let fire_at = if let Some(raw_time) = args
            .get("fire_at")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            match parse_fire_at(raw_time, offset) {
                Some(dt) => dt,
                None => {
                    return ToolOutput::err(format!(
                        "无法解析时间 fire_at={raw_time}（请使用 \"YYYY-MM-DD HH:MM\" 或 RFC3339 格式）"
                    ));
                }
            }
        } else if let Some(mins) = args.get("delay_minutes").and_then(Value::as_f64) {
            if mins <= 0.0 || mins > 60.0 * 24.0 * 365.0 {
                return ToolOutput::err("delay_minutes 超出有效范围");
            }
            now + ChronoDuration::seconds((mins * 60.0).round() as i64)
        } else if let Some(secs) = args.get("delay_secs").and_then(Value::as_i64) {
            if secs <= 0 || secs > 86_400 * 365 {
                return ToolOutput::err("delay_secs 超出有效范围");
            }
            now + ChronoDuration::seconds(secs)
        } else if let Some(spec) = repeat_spec.as_deref() {
            match cheshire_memory::store::compute_next_repeat_fire(now, spec, tz_secs) {
                Some(dt) => dt,
                None => return ToolOutput::err(format!("无效重复规则 repeat={spec}")),
            }
        } else {
            return ToolOutput::err("请提供 delay_minutes、delay_secs、fire_at 或 repeat 之一");
        };

        let raw_target = args
            .get("target_session")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(|t| {
                cfg.security
                    .target_aliases
                    .get(t)
                    .cloned()
                    .unwrap_or_else(|| t.to_string())
            })
            .unwrap_or_else(|| {
                if ctx.session_id.starts_with("qqbot:") {
                    ctx.session_id.clone()
                } else {
                    cfg.hooks.wake_target_session.clone()
                }
            });

        if let Err(e) = check_outbound_target(&raw_target, &cfg.security) {
            return ToolOutput::err(e);
        }

        let channel = raw_target
            .split(':')
            .next()
            .unwrap_or("console")
            .to_string();
        let id = format!("rem-{}", &Uuid::new_v4().to_string()[..8]);
        let rec = ReminderRecord {
            id: id.clone(),
            session_id: raw_target.clone(),
            channel,
            title: title.to_string(),
            message: message.to_string(),
            fire_at,
            repeat_spec: repeat_spec.clone(),
            status: "pending".into(),
            created_at: now,
            last_fired_at: None,
        };

        match self.reminders.add_reminder(&rec).await {
            Ok(_) => {
                let local_str = fire_at.with_timezone(&offset).format("%Y-%m-%d %H:%M:%S");
                let rep = repeat_spec
                    .as_deref()
                    .map(|r| format!(" | 重复: {r}"))
                    .unwrap_or_default();
                ToolOutput::ok(format!(
                    "已创建定时提醒 id={id}｜标题: {title}｜触发时间: {local_str} ({})｜目标: {raw_target}{rep}",
                    cfg.agent.timezone
                ))
            }
            Err(e) => ToolOutput::err(format!("写入提醒失败: {e:#}")),
        }
    }
}

struct ListRemindersTool {
    config: Arc<ConfigStore>,
    reminders: Arc<dyn ReminderStore>,
}

#[async_trait]
impl ToolHandler for ListRemindersTool {
    fn definition(&self) -> ToolDefinition {
        ToolDefinition {
            name: "list_reminders".into(),
            description: "查看当前所有待触发的定时提醒与循环闹钟列表。".into(),
            parameters: json!({
                "type": "object",
                "properties": {
                    "include_done": { "type": "boolean", "description": "是否包含已触发/已取消记录（默认 false）" }
                }
            }),
            has_side_effects: false,
        }
    }

    async fn call(&self, args: Value, _ctx: &ToolCallContext) -> ToolOutput {
        let cfg = self.config.snapshot().await;
        let include_done = args
            .get("include_done")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let tz_secs = parse_timezone_offset_secs(&cfg.agent.timezone);
        let offset = FixedOffset::east_opt(tz_secs)
            .unwrap_or_else(|| FixedOffset::east_opt(8 * 3600).expect("valid +08:00"));

        match self.reminders.list_reminders(include_done).await {
            Ok(list) if list.is_empty() => ToolOutput::ok("当前没有待触发的定时提醒。"),
            Ok(list) => {
                let mut lines = vec![format!("共有 {} 条定时提醒：", list.len())];
                for r in list {
                    let local_fire = r.fire_at.with_timezone(&offset).format("%Y-%m-%d %H:%M:%S");
                    let rep = r
                        .repeat_spec
                        .as_deref()
                        .map(|s| format!(" [重复:{s}]"))
                        .unwrap_or_default();
                    lines.push(format!(
                        "- id={} | {} | {} | {} -> {} ({}){}",
                        r.id, r.status, local_fire, r.title, r.message, r.session_id, rep
                    ));
                }
                ToolOutput::ok(lines.join("\n"))
            }
            Err(e) => ToolOutput::err(format!("查询定时提醒失败: {e:#}")),
        }
    }
}

struct CancelReminderTool {
    reminders: Arc<dyn ReminderStore>,
}

#[async_trait]
impl ToolHandler for CancelReminderTool {
    fn definition(&self) -> ToolDefinition {
        ToolDefinition {
            name: "cancel_reminder".into(),
            description: "按提醒 ID 取消尚未触发的定时提醒或循环闹钟。".into(),
            parameters: json!({
                "type": "object",
                "properties": {
                    "id": { "type": "string", "description": "提醒 ID（如 rem-a1b2c3d4）" }
                },
                "required": ["id"]
            }),
            has_side_effects: true,
        }
    }

    async fn call(&self, args: Value, _ctx: &ToolCallContext) -> ToolOutput {
        let Some(id) = args.get("id").and_then(Value::as_str).map(str::trim).filter(|s| !s.is_empty()) else {
            return ToolOutput::err("缺少参数 id");
        };
        match self.reminders.cancel_reminder(id).await {
            Ok(true) => ToolOutput::ok(format!("已取消定时提醒 {id}")),
            Ok(false) => ToolOutput::err(format!("未找到处于 pending 状态的提醒 {id}")),
            Err(e) => ToolOutput::err(format!("取消提醒失败: {e:#}")),
        }
    }
}

fn parse_fire_at(raw: &str, offset: FixedOffset) -> Option<DateTime<Utc>> {
    if let Ok(dt) = DateTime::parse_from_rfc3339(raw) {
        return Some(dt.with_timezone(&Utc));
    }
    for fmt in ["%Y-%m-%d %H:%M:%S", "%Y-%m-%d %H:%M", "%Y/%m/%d %H:%M:%S", "%Y/%m/%d %H:%M"] {
        if let Ok(naive) = NaiveDateTime::parse_from_str(raw, fmt)
            && let Some(local) = offset.from_local_datetime(&naive).single()
        {
            return Some(local.with_timezone(&Utc));
        }
    }
    None
}
