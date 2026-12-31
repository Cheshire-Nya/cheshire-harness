//! 空闲异步记账与记忆提炼器（IdleConsolidator）：
//! 聊天过程中绝不打断或拖慢回复；当某会话累计达到一定轮数或停聊 N 秒空闲后，
//! 后台低开销调用模型提炼新事实写入 `memory/YYYY-MM-DD.md` + SQLite 索引，
//! 并在配置了 `hooks.idle_state_cmd` 时自动给外置状态机补记一笔（零漏记、零聊天延迟）。

use crate::pacer::is_standalone_silent_token;
use cheshire_core::kv_prompt::parse_timezone_offset_secs;
use cheshire_core::{ConfigStore, LlmClient, TelemetryHub};
use cheshire_memory::{SqliteMemoryStore, WorkspaceLoader};
use serde_json::{Value, json};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::process::Command;
use tokio::sync::Mutex;
use tokio_util::sync::CancellationToken;
use tracing::{info, warn};

struct PendingSession {
    turns: Vec<(String, String)>,
    last_activity: Instant,
}

pub struct IdleConsolidator {
    config: Arc<ConfigStore>,
    llm: LlmClient,
    memory: Arc<SqliteMemoryStore>,
    telemetry: Arc<TelemetryHub>,
    pending: Mutex<HashMap<String, PendingSession>>,
}

impl IdleConsolidator {
    pub fn new(
        config: Arc<ConfigStore>,
        llm: LlmClient,
        memory: Arc<SqliteMemoryStore>,
        telemetry: Arc<TelemetryHub>,
    ) -> Arc<Self> {
        Arc::new(Self {
            config,
            llm,
            memory,
            telemetry,
            pending: Mutex::new(HashMap::new()),
        })
    }

    /// 记录一轮完成的用户-助手对话，留待空闲时异步整理
    pub async fn record_turn(&self, session_id: &str, user_text: &str, assistant_text: &str) {
        let exclude = self
            .config
            .snapshot()
            .await
            .companion
            .idle_consolidate_exclude_prefixes;
        if is_excluded_session(session_id, &exclude) {
            return;
        }
        let u = user_text.trim();
        let a = assistant_text.trim();
        if u.is_empty() || a.is_empty() || is_standalone_silent_token(a) {
            return;
        }
        let mut map = self.pending.lock().await;
        let entry = map
            .entry(session_id.to_string())
            .or_insert_with(|| PendingSession {
                turns: Vec::new(),
                last_activity: Instant::now(),
            });
        entry.turns.push((
            u.chars().take(360).collect(),
            a.chars().take(360).collect(),
        ));
        if entry.turns.len() > 16 {
            entry.turns.remove(0);
        }
        entry.last_activity = Instant::now();
    }

    pub fn spawn_worker(self: &Arc<Self>, shutdown: CancellationToken) {
        let this = Arc::clone(self);
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = shutdown.cancelled() => break,
                    _ = tokio::time::sleep(Duration::from_secs(30)) => {}
                }
                let cfg = this.config.snapshot().await;
                if !cfg.companion.idle_consolidate_enabled {
                    continue;
                }
                let idle_dur = Duration::from_secs(cfg.companion.idle_consolidate_secs.max(30));
                let min_turns = cfg.companion.idle_consolidate_min_turns.max(1);

                let due: Vec<(String, Vec<(String, String)>)> = {
                    let mut map = this.pending.lock().await;
                    let now = Instant::now();
                    let ready_keys: Vec<String> = map
                        .iter()
                        .filter(|(_, s)| {
                            s.turns.len() >= min_turns
                                || (!s.turns.is_empty() && now.duration_since(s.last_activity) >= idle_dur)
                        })
                        .map(|(k, _)| k.clone())
                        .collect();
                    ready_keys
                        .into_iter()
                        .filter_map(|k| map.remove(&k).map(|s| (k, s.turns)))
                        .collect()
                };

                for (sid, turns) in due {
                    // 若该会话已在等待期间被删除（如调试台清理临时会话），直接跳过不写记忆
                    if matches!(this.memory.session_message_count(&sid), Ok(0)) {
                        continue;
                    }
                    this.consolidate_batch(&cfg, &sid, &turns).await;
                }
            }
        });
    }

    async fn consolidate_batch(
        &self,
        cfg: &cheshire_core::AgentConfig,
        session_id: &str,
        turns: &[(String, String)],
    ) {
        let owner_label = cfg
            .security
            .owner_ids
            .first()
            .and_then(|oid| cfg.security.user_aliases.get(oid))
            .map(String::as_str)
            .unwrap_or("主人");
        let agent_name = cfg.agent.name.as_str();
        let is_group = session_id.contains(":group:");

        let mut transcript = String::new();
        for (u, a) in turns {
            if is_group {
                transcript.push_str(&format!("群消息: {u}\n助手({agent_name}): {a}\n"));
            } else {
                transcript.push_str(&format!("主人({owner_label}): {u}\n助手({agent_name}): {a}\n"));
            }
        }

        let prompt = format!(
            "身份说明：本段对话中，助手本人是「{agent_name}」，主人是「{owner_label}」（若消息含[群成员标识]则严格按标识区分谁说的）。\n请以严格 JSON 格式总结下面这段刚结束的对话（不要输出任何额外解释）：\n\
            {{\"memory_facts\":[\"仅限明确确认的客观新事实、正式约定、稳定长期偏好，或当天明确的状态/行踪变更（如已到家、出门、到达某地、准备休息、临时取消或改期安排）\"],\
            \"state_kind\":\"deep|care|sincere|perfunctory|fight|none\"}}\n\
严格约束：\n1. 严禁颠倒「{agent_name}」与「{owner_label}」的人称、自称或称呼；\n2. 若对话包含当天明确的最新行踪或状态变更（如对方刚说已回家/已到达/不用叫早/改了计划），应提炼为一句简短客观事实，以覆盖当天早先的过期状态；\n3. 严禁把口误、玩笑、调侃、单轮误会、临时叮嘱（如「别喊哑嗓子」「记得喝水」）或称呼猜测当成既成事实或长期偏好写入；\n4. 若对话只是普通闲聊且无任何状态变更或明确新事实，memory_facts 必须返回 []。\n\n\
对话片段：\n{transcript}"
        );

        let mut llm_cfg = cfg.llm.clone();
        llm_cfg.max_tokens = 640;
        llm_cfg.temperature = Some(0.1);
        let messages = vec![
            json!({ "role": "system", "content": "你是后台记忆与情绪状态归档助手，只输出一行合法 JSON。" }),
            json!({ "role": "user", "content": prompt }),
        ];

        let resp = match self
            .llm
            .stream_chat(&llm_cfg, messages, &[], CancellationToken::new(), None)
            .await
        {
            Ok(r) => r,
            Err(err) => {
                warn!(session_id = %session_id, "空闲异步提炼请求失败: {err:#}");
                return;
            }
        };

        let Some(parsed) = extract_json_object(&resp.content) else {
            return;
        };

        // 1. 写入提炼出的新记忆事实（对照当日笔记末尾 30 行精确去重，防止短时间重复刷写）
        if let Some(facts) = parsed.get("memory_facts").and_then(Value::as_array) {
            let loader = WorkspaceLoader::from_config(cfg);
            let tz = parse_timezone_offset_secs(&cfg.agent.timezone);
            let offset = chrono::FixedOffset::east_opt(tz)
                .unwrap_or_else(|| chrono::FixedOffset::east_opt(8 * 3600).expect("valid +08:00"));
            let date_name = format!(
                "{}.md",
                chrono::Utc::now().with_timezone(&offset).format("%Y-%m-%d")
            );
            let existing_tail: Vec<String> =
                std::fs::read_to_string(cfg.agent.workspace.join("memory").join(&date_name))
                    .ok()
                    .map(|content| {
                        content
                            .lines()
                            .rev()
                            .take(30)
                            .map(|l| l.trim().to_string())
                            .collect()
                    })
                    .unwrap_or_default();
            for f in facts.iter().filter_map(Value::as_str).take(5) {
                let fact = f.trim();
                if fact.chars().count() < 5 {
                    continue;
                }
                if existing_tail.iter().any(|l| l.contains(fact)) {
                    continue;
                }
                if let Ok(path) = loader.append_daily_note(tz, &format!("[自动提炼] {fact}")) {
                    let src = format!(
                        "memory/{}",
                        path.file_name().unwrap_or_default().to_string_lossy()
                    );
                    let _ = self.memory.insert_memory_chunk(&src, fact);
                }
            }
        }

        // 2. 若检测到互动增量且配置了 idle_state_cmd，自动补记外置状态机
        if let Some(kind) = parsed.get("state_kind").and_then(Value::as_str)
            && matches!(kind, "deep" | "care" | "sincere" | "perfunctory" | "fight")
            && !cfg.hooks.idle_state_cmd.is_empty()
        {
            let (prog, rest) = cfg.hooks.idle_state_cmd.split_first().expect("non-empty");
            let mut cmd = Command::new(prog);
            cmd.args(rest)
                .arg("--kind")
                .arg(kind)
                .current_dir(&cfg.agent.workspace)
                .envs(&cfg.hooks.env)
                .stdout(std::process::Stdio::null())
                .stderr(std::process::Stdio::null())
                .kill_on_drop(true);
            let _ = tokio::time::timeout(Duration::from_secs(10), cmd.status()).await;
        }

        self.telemetry.record_idle_consolidation().await;
        info!(session_id = %session_id, turns = turns.len(), "已完成一轮空闲异步记忆提炼与状态补记");
    }
}

fn is_excluded_session(session_id: &str, extra_prefixes: &[String]) -> bool {
    // 过滤测试/系统/自动化会话，避免把临时验收或后台任务污染进主人日常记忆与向量库
    if session_id.starts_with("dream:")
        || session_id.starts_with("test:")
        || session_id.starts_with("eye-review:")
        || session_id.starts_with("webhook:")
        || session_id.starts_with("cron:")
        || session_id.starts_with("reminder:")
    {
        return true;
    }
    extra_prefixes
        .iter()
        .map(|p| p.trim())
        .filter(|p| !p.is_empty())
        .any(|p| session_id.starts_with(p))
}

fn extract_json_object(raw: &str) -> Option<Value> {
    if let Ok(v) = serde_json::from_str::<Value>(raw.trim()) {
        return Some(v);
    }
    let start = raw.find('{')?;
    let end = raw.rfind('}')?;
    if end > start {
        serde_json::from_str::<Value>(&raw[start..=end]).ok()
    } else {
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn excludes_builtin_and_configured_session_prefixes() {
        let extra = vec!["mc:".to_string(), "  ".to_string(), "bot-sync:".to_string()];
        assert!(is_excluded_session("dream:2026-12-28", &extra));
        assert!(is_excluded_session("cron:daily", &extra));
        assert!(is_excluded_session("mc:survival", &extra));
        assert!(is_excluded_session("bot-sync:room1", &extra));
        assert!(!is_excluded_session("qqbot:c2c:user1", &extra));
        assert!(!is_excluded_session("qqbot:group:g1", &extra));
    }
}
