//! ReAct 多步工具推理循环、副作用安全中断边界与工具对安全的上下文压缩（Compaction）。

use crate::awareness::AwarenessPool;
use crate::config::ConfigStore;
use crate::embedding::{embed_texts, rrf_merge};
use crate::kv_prompt::{DynamicTail, KvPromptCompiler, WorkspaceSnapshot, parse_timezone_offset_secs};
use crate::llm::{LlmClient, LlmStreamEvent};
use crate::rerank::rerank_hits;
use crate::security::{
    ApprovalManager, ApprovalScope, PendingApproval, PolicyDecision, evaluate_tool_policy,
    extract_rule_match_subject, is_tool_visible_for_role, redact_secrets, summarize_tool_action,
};
use crate::telemetry::{TelemetryEvent, TelemetryHub, ToolTraceItem};
use crate::types::{
    ActorRole, ChatMessage, ContentPart, MessageRefStore, RecallHit, Role, SecurityAuditRecord,
    SecurityStore, SessionStore, ToolCallContext, ToolExecutor, ToolOutput, ToolRiskTier,
};
use anyhow::Result;
use chrono::Utc;
use serde_json::{Value, json};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn};

#[derive(Debug, Clone)]
pub enum EngineEvent {
    ThinkingDelta(String),
    ContentDelta(String),
    ToolStart { name: String, arguments: String },
    ToolEnd { name: String, is_error: bool, duration_ms: u64, preview: String },
    Compacted { dropped_messages: usize },
}

pub struct TurnContext {
    pub session_id: String,
    pub channel: String,
    pub sender_id: String,
    pub sender_label: Option<String>,
    /// 当前发言者角色分级（Owner / TrustedUser / Guest）
    pub actor_role: ActorRole,
    /// 当前发言者是否为受信任主人
    pub is_owner: bool,
    /// 本轮入站消息是否包含不可信外部输入（非主人消息/外部附件），触发污点追踪
    pub initial_tainted: bool,
    pub user_message: ChatMessage,
    pub workspace: WorkspaceSnapshot,
    pub hook_state_snapshot: Option<String>,
    pub recent_group_chat: Option<String>,
    pub extra_ephemeral_blocks: Vec<(String, String)>,
    pub cancel: CancellationToken,
    /// 一旦开始执行有外部副作用的工具即置为 true，通知 Actor 不可再打断本轮
    pub side_effect_committed: Arc<AtomicBool>,
    pub stream_tx: Option<mpsc::UnboundedSender<EngineEvent>>,
}

#[derive(Debug, Clone)]
pub struct ApprovedExecutionOutcome {
    pub ticket: PendingApproval,
    pub output: ToolOutput,
    pub deliver_text: String,
    pub is_credential_delivery: bool,
}

#[derive(Debug, Clone)]
pub struct TurnResult {
    pub reply_text: String,
    pub reasoning_text: Option<String>,
    pub interrupted: bool,
    pub steps: usize,
    pub ttft_ms: u64,
    pub total_ms: u64,
    pub prompt_tokens: usize,
    pub completion_tokens: usize,
    pub cached_tokens: usize,
    pub frozen_prefix_sha256: String,
    /// 本轮已持久化写入 SessionStore 的消息 ID 列表（供静默心跳无损回滚）
    pub appended_msg_ids: Vec<String>,
    /// 本轮是否已执行有副作用的工具调用
    pub had_side_effects: bool,
    /// 本轮是否已通过 `send_message` 工具实际外发消息（即便最终文本为 `NO_REPLY`）
    pub used_send_message: bool,
    /// 本轮经 `send_message` 工具外发的文本/语音摘要（供 `after_turn` 记账）
    pub send_message_preview: Option<String>,
}

pub struct AgentEngine {
    config: Arc<ConfigStore>,
    llm: LlmClient,
    store: Arc<dyn SessionStore>,
    tools: Arc<dyn ToolExecutor>,
    telemetry: Arc<TelemetryHub>,
    awareness: Arc<AwarenessPool>,
    approvals: Arc<ApprovalManager>,
    security_store: Option<Arc<dyn SecurityStore>>,
    message_ref_store: Option<Arc<dyn MessageRefStore>>,
}

impl AgentEngine {
    pub fn new(
        config: Arc<ConfigStore>,
        llm: LlmClient,
        store: Arc<dyn SessionStore>,
        tools: Arc<dyn ToolExecutor>,
        telemetry: Arc<TelemetryHub>,
        awareness: Arc<AwarenessPool>,
    ) -> Self {
        Self {
            config,
            llm,
            store,
            tools,
            telemetry,
            awareness,
            approvals: ApprovalManager::new(),
            security_store: None,
            message_ref_store: None,
        }
    }

    pub fn with_security_store(mut self, sec_store: Arc<dyn SecurityStore>) -> Self {
        self.security_store = Some(sec_store);
        self
    }

    pub fn with_message_ref_store(mut self, ref_store: Arc<dyn MessageRefStore>) -> Self {
        self.message_ref_store = Some(ref_store);
        self
    }

    pub fn message_ref_store(&self) -> Option<&Arc<dyn MessageRefStore>> {
        self.message_ref_store.as_ref()
    }

    pub fn llm(&self) -> &LlmClient {
        &self.llm
    }

    pub fn telemetry(&self) -> &Arc<TelemetryHub> {
        &self.telemetry
    }

    pub fn approvals(&self) -> &Arc<ApprovalManager> {
        &self.approvals
    }

    pub fn security_store(&self) -> Option<&Arc<dyn SecurityStore>> {
        self.security_store.as_ref()
    }

    pub fn tools(&self) -> &Arc<dyn ToolExecutor> {
        &self.tools
    }

    #[allow(clippy::too_many_arguments)]
    async fn audit(
        &self,
        session_id: &str,
        channel: &str,
        sender_id: &str,
        role: ActorRole,
        tool_name: &str,
        risk_tier: ToolRiskTier,
        tainted: bool,
        decision: &str,
        reason: &str,
        args_preview: &str,
    ) {
        let Some(sec_store) = &self.security_store else {
            return;
        };
        let rec = SecurityAuditRecord {
            id: 0,
            timestamp: Utc::now(),
            session_id: session_id.to_string(),
            channel: channel.to_string(),
            sender_id: sender_id.to_string(),
            actor_role: role.as_str().to_string(),
            tool_name: tool_name.to_string(),
            risk_tier: risk_tier.as_str().to_string(),
            tainted,
            decision: decision.to_string(),
            reason: reason.chars().take(240).collect(),
            args_preview: args_preview.chars().take(200).collect(),
        };
        if let Err(err) = sec_store.record_security_audit(&rec).await {
            warn!("写入安全审计日志失败: {err:#}");
        }
    }

    /// 记录主人拒绝某次审批单并广播 SSE 事件
    pub async fn record_approval_rejection(&self, ticket: &PendingApproval, rejected_by: &str) {
        self.audit(
            &ticket.session_id,
            &ticket.channel,
            rejected_by,
            ActorRole::Owner,
            &ticket.tool_name,
            ticket.risk_tier,
            ticket.tainted,
            "rejected",
            &format!("主人拒绝审批单 {}", ticket.id),
            &ticket.summary,
        )
        .await;
        self.telemetry.emit(TelemetryEvent::Custom {
            kind: "approval_resolved".into(),
            payload: json!({
                "id": ticket.id,
                "status": "rejected",
                "tool_name": ticket.tool_name,
                "session_id": ticket.session_id
            }),
        });
    }

    /// 精准执行已获主人当面批准的审批单（支持三档作用域：Once / Session / Always；敏感凭据强制仅 Once 且原文不入库）
    pub async fn execute_approved_ticket(
        &self,
        ticket: PendingApproval,
        approved_by: &str,
        requested_scope: ApprovalScope,
        custom_rule: Option<String>,
    ) -> Result<ApprovedExecutionOutcome> {
        let cfg = self.config.snapshot().await;
        if ticket.is_credential && ticket.session_id.contains(":group:") {
            anyhow::bail!("安全红线：禁止在群聊会话中交付凭据审批结果");
        }

        // 敏感凭据查询永远只允许 Once（绝不沉淀为会话级或永久自动放行规则）
        let effective_scope = if ticket.is_credential {
            ApprovalScope::Once
        } else {
            requested_scope
        };

        // 若主人选择 Session / Always，沉淀对应的安全通配规则
        let effective_rule = custom_rule
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .or_else(|| ticket.suggested_rule.clone());
        let mut grant_note = String::new();
        match effective_scope {
            ApprovalScope::Once => {}
            ApprovalScope::Session => {
                if let Some(ref rule) = effective_rule {
                    self.approvals
                        .add_session_grant(&ticket.session_id, rule)
                        .await;
                    grant_note = format!("\n（已为本会话添加临时放行规则：`{rule}`）");
                }
            }
            ApprovalScope::Always => {
                if let Some(ref rule) = effective_rule {
                    let rule_c = rule.clone();
                    if let Err(err) = self
                        .config
                        .update_and_persist(move |c| {
                            if !c.security.allow_rules.iter().any(|r| r == &rule_c) {
                                c.security.allow_rules.push(rule_c.clone());
                            }
                        })
                        .await
                    {
                        warn!("写入永久 allow_rules 失败: {err:#}");
                    } else {
                        grant_note = format!("\n（已永久写入 `[security].allow_rules`：`{rule}`）");
                    }
                }
            }
        }

        let call_ctx = ToolCallContext {
            session_id: ticket.session_id.clone(),
            channel: ticket.channel.clone(),
            sender_id: approved_by.to_string(),
            actor_role: ActorRole::Owner,
            is_owner: true,
            tainted: ticket.tainted,
            approved_sensitive_access: true,
        };
        let t0 = Instant::now();
        let mut out = self
            .tools
            .execute(&ticket.tool_name, ticket.arguments.clone(), &call_ctx)
            .await;
        let dur = t0.elapsed().as_millis() as u64;

        if !ticket.is_credential {
            out.content = redact_secrets(&out.content, &cfg);
        }

        let audit_decision = match effective_scope {
            ApprovalScope::Once => "approved_executed",
            ApprovalScope::Session => "approved_session",
            ApprovalScope::Always => "approved_always",
        };
        self.audit(
            &ticket.session_id,
            &ticket.channel,
            approved_by,
            ActorRole::Owner,
            &ticket.tool_name,
            ticket.risk_tier,
            ticket.tainted,
            audit_decision,
            &format!(
                "主人批准 {}（{}）并执行完成 (error={})",
                ticket.id,
                effective_scope.label_zh(),
                out.is_error
            ),
            &ticket.summary,
        )
        .await;

        self.telemetry.emit(TelemetryEvent::Custom {
            kind: "approval_resolved".into(),
            payload: json!({
                "id": ticket.id,
                "status": audit_decision,
                "scope": effective_scope.as_str(),
                "rule": effective_rule,
                "tool_name": ticket.tool_name,
                "session_id": ticket.session_id
            }),
        });

        let trace_preview = if ticket.is_credential {
            format!("[已按审批 {} 私聊交付凭据，遥测与日志自动打码]", ticket.id)
        } else {
            out.content.chars().take(180).collect()
        };
        self.telemetry
            .record_tool_trace(ToolTraceItem {
                timestamp: Utc::now(),
                session_id: ticket.session_id.clone(),
                tool_name: ticket.tool_name.clone(),
                duration_ms: dur,
                is_error: out.is_error,
                preview: trace_preview,
            })
            .await;

        let deliver_text = if ticket.is_credential {
            // 凭据原文仅本次私聊直接交付，绝不写入 SQLite 会话历史或记忆日记
            let stub = ChatMessage::assistant(
                format!(
                    "[已按主人私聊审批 {} 执行 {} 并交付凭据，原文未落盘]",
                    ticket.id, ticket.summary
                ),
                None,
                Vec::new(),
            );
            let _ = self.store.append_message(&ticket.session_id, &stub).await;
            let body: String = out.content.chars().take(4000).collect();
            if out.is_error {
                format!("已按审批 `{}` 尝试执行，但工具返回错误：\n{}", ticket.id, body)
            } else {
                format!(
                    "已按你的私聊审批 `{}` 放行本次查询（内容未写入记忆库，阅后请妥善保管）：\n```\n{}\n```",
                    ticket.id, body
                )
            }
        } else {
            let body: String = out.content.chars().take(2500).collect();
            let reply = if out.is_error {
                format!(
                    "已按审批 `{}`（{}）执行 `{}`，但返回错误：\n{}{}",
                    ticket.id,
                    effective_scope.label_zh(),
                    ticket.summary,
                    body,
                    grant_note
                )
            } else if body.trim().is_empty() {
                format!(
                    "已按审批 `{}`（{}）执行完成：`{}`（无输出）。{}",
                    ticket.id,
                    effective_scope.label_zh(),
                    ticket.summary,
                    grant_note
                )
            } else {
                format!(
                    "已按审批 `{}`（{}）执行完成：`{}`\n结果：\n{}{}",
                    ticket.id,
                    effective_scope.label_zh(),
                    ticket.summary,
                    body,
                    grant_note
                )
            };
            let msg = ChatMessage::assistant(reply.clone(), None, Vec::new());
            let _ = self.store.append_message(&ticket.session_id, &msg).await;
            reply
        };

        Ok(ApprovedExecutionOutcome {
            is_credential_delivery: ticket.is_credential,
            ticket,
            output: out,
            deliver_text,
        })
    }

    pub fn awareness(&self) -> &Arc<AwarenessPool> {
        &self.awareness
    }

    pub fn store(&self) -> &Arc<dyn SessionStore> {
        &self.store
    }

    /// 回滚本轮已落库的消息（用于心跳轮次最终决定静默且无副作用时保持主会话干净）
    pub async fn rollback_turn_messages(&self, session_id: &str, ids: &[String]) -> usize {
        if ids.is_empty() {
            return 0;
        }
        match self.store.delete_messages_by_ids(session_id, ids).await {
            Ok(n) => n,
            Err(err) => {
                warn!(session_id = %session_id, "回滚静默心跳消息失败: {err:#}");
                0
            }
        }
    }

    /// 手动触发某会话的带前情提要安全压缩（供 Web 调试台一键压缩）
    pub async fn compact_session_now(&self, session_id: &str) -> Result<usize> {
        let cfg = self.config.snapshot().await;
        let history = self.store.load_messages(session_id, 512).await?;
        let keep = (cfg.agent.keep_recent_messages / 2).max(4);
        let (compacted, dropped) = self.compact_with_llm_summary(&cfg, &history, keep).await;
        if dropped > 0 {
            self.store.replace_messages(session_id, &compacted).await?;
        }
        Ok(dropped)
    }

    /// 带 LLM「前情提要摘要」的安全上下文压缩：
    /// 先按工具对安全边界切分，再让主模型将裁掉的旧对话浓缩成 180~250 字前情摘要；
    /// 若摘要模型临时超时或失败，自动优雅回退至机械摘录版，绝不阻塞主回复。
    async fn compact_with_llm_summary(
        &self,
        cfg: &crate::config::AgentConfig,
        history: &[ChatMessage],
        keep_recent: usize,
    ) -> (Vec<ChatMessage>, usize) {
        let Some((older, recent)) = split_history_at_user_boundary(history, keep_recent) else {
            return (history.to_vec(), 0);
        };

        let mut transcript = String::new();
        for m in older {
            let role_tag = match m.role {
                Role::User => "用户",
                Role::Assistant => "助手",
                Role::Tool => "工具",
                Role::System => "系统",
            };
            let mut txt = m.plain_text().replace('\n', " ");
            if m.has_images() {
                if !txt.is_empty() {
                    txt.push(' ');
                }
                txt.push_str("[图片]");
            }
            if txt.is_empty() && !m.tool_calls.is_empty() {
                let names: Vec<&str> = m.tool_calls.iter().map(|t| t.name.as_str()).collect();
                txt = format!("[调用工具: {}]", names.join(", "));
            }
            let piece: String = txt.chars().take(240).collect();
            if !piece.is_empty() {
                transcript.push_str(&format!("- {role_tag}: {piece}\n"));
            }
            if transcript.chars().count() > 8000 {
                transcript.push_str("...(更早消息省略)\n");
                break;
            }
        }

        let owner_label = cfg
            .security
            .owner_ids
            .first()
            .and_then(|oid| cfg.security.user_aliases.get(oid))
            .map(String::as_str)
            .unwrap_or("主人");
        let agent_name = cfg.agent.name.as_str();
        let mut llm_cfg = cfg.llm.clone();
        llm_cfg.max_tokens = 768;
        llm_cfg.temperature = Some(0.2);
        let messages = vec![
            json!({
                "role": "system",
                "content": format!(
                    "你是对话上下文压缩助手。本会话中「助手」是{agent_name}，「用户」通常是主人（{owner_label}；若原文带[群成员标识]则按标识区分发言者）。请把给定较早对话浓缩成 150~260 字中文「前情提要」，保留：核心话题、明确达成的约定/决定、情绪氛围、未完待办与关键人名/路径/结论。严格禁止颠倒{agent_name}与{owner_label}的人称/自称/称呼，禁止把玩笑、口误、单轮误会或未确认猜测写成既成事实。直接输出精炼摘要，不要废话。"
                )
            }),
            json!({
                "role": "user",
                "content": format!("请总结以下较早的 {} 条对话：\n{}", older.len(), transcript)
            }),
        ];

        let cancel = CancellationToken::new();
        let llm_summary = tokio::time::timeout(
            Duration::from_secs(25),
            self.llm.stream_chat(&llm_cfg, messages, &[], cancel, None),
        )
        .await;

        if let Ok(Ok(resp)) = llm_summary {
            let summary = resp.content.trim();
            if !summary.is_empty() {
                let header = format!(
                    "[前情提要（系统已智能摘要压缩更早的 {} 条消息）]\n{}",
                    older.len(),
                    summary
                );
                let mut out = Vec::with_capacity(recent.len() + 1);
                out.push(ChatMessage::user_parts(vec![ContentPart::text(header)]));
                out.extend_from_slice(recent);
                return (out, older.len());
            }
        }

        // 摘要失败或超时时回退机械安全压缩
        compact_history_safe(history, keep_recent)
    }

    /// 执行一轮完整的用户对话（含主动召回、KV 编译、多步 ReAct 工具循环与自动压缩）
    pub async fn run_turn(&self, ctx: TurnContext) -> Result<TurnResult> {
        let cfg = self.config.snapshot().await;
        let turn_start = Instant::now();
        let user_text_preview = ctx.user_message.plain_text();
        self.telemetry
            .record_turn_start(&ctx.session_id, &ctx.channel, &user_text_preview, ctx.is_owner)
            .await;

        if let Some(snap) = &ctx.hook_state_snapshot {
            self.telemetry.record_hook_state(snap.clone()).await;
        }

        // 1. 载入当前会话历史并自愈孤儿 tool_calls，然后追加本轮用户消息（仅在确认不被提前取消时入库）
        let mut history = self
            .store
            .load_messages(&ctx.session_id, 512)
            .await
            .unwrap_or_default();
        let (head_trimmed, mid_repaired) = repair_dangling_tool_calls(&mut history);
        if head_trimmed > 0 {
            debug!(
                session_id = %ctx.session_id,
                head_trimmed,
                "已静默丢弃历史窗口头部因 LIMIT 截断产生的前导 Role::Tool 消息"
            );
        }
        if mid_repaired > 0 {
            warn!(
                session_id = %ctx.session_id,
                mid_repaired,
                "检测到历史记录中存在未闭合或孤立的 tool_calls/tool 消息，已在内存中自动修复"
            );
        }
        history.push(ctx.user_message.clone());

        // 2. 三段式满血主动记忆召回：
        //    (1a) SQLite FTS5 + 中文短语 + (1b) SQLite 向量余弦相似度 并行召回 -> RRF 融合 ->
        //    (2) 路由网关 bge-reranker-v2-m3 交叉编码精排 -> 阈值过滤注入 Segment 3 尾部
        let recall_hits: Vec<RecallHit> = if cfg.memory.auto_recall
            && user_text_preview.trim().chars().count() >= cfg.memory.recall_min_query_chars
        {
            let wide_n = cfg.memory.recall_candidates.max(cfg.memory.recall_top_k);
            let lex_fut = self.store.recall(&user_text_preview, wide_n);
            let vec_fut = async {
                if cfg
                    .memory
                    .embedding_url
                    .as_deref()
                    .map(str::trim)
                    .is_some_and(|s| !s.is_empty())
                    && let Ok(vecs) = embed_texts(
                        self.llm.http(),
                        &cfg,
                        std::slice::from_ref(&user_text_preview),
                    )
                    .await
                    && let Some(qvec) = vecs.first()
                {
                    return self
                        .store
                        .vector_recall(qvec, &cfg.memory.embedding_model, wide_n)
                        .await
                        .unwrap_or_default();
                }
                Vec::new()
            };
            let (lex_res, vec_hits) = tokio::join!(lex_fut, vec_fut);
            let lex_hits = lex_res.unwrap_or_default();
            let vec_count = vec_hits.len();
            let candidates = if vec_count > 0 {
                rrf_merge(lex_hits, vec_hits, wide_n)
            } else {
                lex_hits
            };
            let outcome = rerank_hits(
                self.llm.http(),
                &cfg,
                &user_text_preview,
                candidates,
                cfg.memory.recall_top_k,
            )
            .await;
            self.telemetry
                .record_rerank(
                    outcome.used_rerank,
                    outcome.duration_ms,
                    outcome.candidate_count,
                    outcome.hits.len(),
                    vec_count,
                )
                .await;
            outcome.hits
        } else {
            Vec::new()
        };

        // 读取未过期的静默环境感知条目（仅在 step 0 注入 Segment 3）
        let awareness_items = self.awareness.active_items().await;

        // 3. 如历史超阈值，先执行带「前情提要」的工具对安全 Compaction（旧图统一在此阶段折叠）
        let history_tokens: usize = history.iter().map(ChatMessage::estimate_tokens).sum();
        if history_tokens > cfg.agent.compact_trigger_tokens
            && history.len() > cfg.agent.keep_recent_messages + 4
        {
            let (compacted, dropped) = self
                .compact_with_llm_summary(&cfg, &history, cfg.agent.keep_recent_messages)
                .await;
            if dropped > 0 {
                info!(
                    session_id = %ctx.session_id,
                    dropped,
                    "触发带前情提要的安全 Compaction，已折叠旧对话与陈旧原图"
                );
                history = compacted;
                let _ = self.store.replace_messages(&ctx.session_id, &history).await;
                if let Some(tx) = &ctx.stream_tx {
                    let _ = tx.send(EngineEvent::Compacted {
                        dropped_messages: dropped,
                    });
                }
            }
        }

        // 持久化本轮用户消息（待确认完成或工具已触发前先暂存，若未发副作用就被打断则丢弃旧生成，保留合并后的新消息）
        let mut user_persisted = false;
        let mut appended_msg_ids: Vec<String> = Vec::new();
        let mut turn_tainted = ctx.initial_tainted;
        // 防绕过熔断器拆分：
        // - hard_deny_lockdown：仅在真安全红线/非主人越权 Deny 时触发，锁死本轮所有 SystemExec 与 ExternalSend；
        // - credential_ask_pending：主人私聊触发敏感凭据审批单 Ask 后置位，仅阻止本轮重复试探凭据路径，绝不锁死汇报与无关常规命令。
        let mut hard_deny_lockdown = false;
        let mut credential_ask_pending = false;

        let mut tool_defs = self.tools.list_definitions().await;
        tool_defs.retain(|d| is_tool_visible_for_role(d, ctx.actor_role, &cfg.security));
        let tz_secs = parse_timezone_offset_secs(&cfg.agent.timezone);
        let max_steps = cfg.agent.max_tool_steps.max(1);

        let mut total_prompt_tokens = 0usize;
        let mut total_completion_tokens = 0usize;
        let mut total_cached_tokens = 0usize;
        let mut first_ttft_ms: Option<u64> = None;
        let mut final_reply = String::new();
        let mut all_reasoning = String::new();
        let mut last_frozen_sha = String::new();
        let mut steps = 0usize;
        let mut interrupted = false;
        let mut used_send_message = false;
        let mut send_message_previews: Vec<String> = Vec::new();
        let mut intermediate_steps: Vec<(String, Vec<String>)> = Vec::new();

        for step in 0..=max_steps {
            steps = step + 1;
            let force_final_text = step == max_steps;
            if ctx.cancel.is_cancelled() && !ctx.side_effect_committed.load(Ordering::SeqCst) {
                interrupted = true;
                break;
            }

            let mut extra_ephemeral_blocks = if step == 0 {
                ctx.extra_ephemeral_blocks.clone()
            } else {
                Vec::new()
            };
            if force_final_text {
                warn!(
                    session_id = %ctx.session_id,
                    max_steps,
                    "达到 max_tool_steps 上限，执行无工具收尾回复"
                );
                extra_ephemeral_blocks.push((
                    "tool_step_budget_exhausted".into(),
                    format!(
                        "已达到本轮工具调用步数上限（{max_steps} 步），工具已禁用。请勿再调用任何工具，直接基于目前已获取的信息给出自然、如实的最终回复（若操作尚未全部完成请如实说明进展，切勿假装已完成）。"
                    ),
                ));
            }

            let tail = DynamicTail {
                now: Utc::now(),
                timezone_offset_secs: tz_secs,
                channel: ctx.channel.clone(),
                sender_label: ctx.sender_label.clone(),
                hook_state_snapshot: ctx.hook_state_snapshot.clone(),
                recall_hits: if step == 0 { recall_hits.clone() } else { Vec::new() },
                extra_ephemeral_blocks,
                awareness_items: if step == 0 {
                    awareness_items.clone()
                } else {
                    Vec::new()
                },
                recent_group_chat: ctx.recent_group_chat.clone(),
            };

            let compiled = KvPromptCompiler::compile(&cfg.agent.name, &ctx.workspace, &history, &tail);
            last_frozen_sha = compiled.stats.frozen_prefix_sha256.clone();
            self.telemetry
                .record_prefix_hashes(
                    &compiled.stats.frozen_prefix_sha256,
                    &compiled.stats.memory_snapshot_sha256,
                )
                .await;

            // 转发 LLM 增量流到调试台与遥测总线
            let (llm_tx, mut llm_rx) = mpsc::unbounded_channel();
            let telemetry_clone = Arc::clone(&self.telemetry);
            let session_for_task = ctx.session_id.clone();
            let stream_tx_clone = ctx.stream_tx.clone();
            let forwarder = tokio::spawn(async move {
                while let Some(ev) = llm_rx.recv().await {
                    match ev {
                        LlmStreamEvent::ThinkingDelta(d) => {
                            telemetry_clone.emit(TelemetryEvent::ThinkingDelta {
                                session_id: session_for_task.clone(),
                                delta: d.clone(),
                            });
                            if let Some(tx) = &stream_tx_clone {
                                let _ = tx.send(EngineEvent::ThinkingDelta(d));
                            }
                        }
                        LlmStreamEvent::ContentDelta(d) => {
                            telemetry_clone.emit(TelemetryEvent::ContentDelta {
                                session_id: session_for_task.clone(),
                                delta: d.clone(),
                            });
                            if let Some(tx) = &stream_tx_clone {
                                let _ = tx.send(EngineEvent::ContentDelta(d));
                            }
                        }
                    }
                }
            });

            // 一旦已有工具副作用提交，本步不再因用户新消息取消流
            let step_cancel = if ctx.side_effect_committed.load(Ordering::SeqCst) {
                CancellationToken::new()
            } else {
                ctx.cancel.clone()
            };

            let step_tools = if force_final_text {
                &[][..]
            } else {
                &tool_defs[..]
            };

            let resp = self
                .llm
                .stream_chat(
                    &cfg.llm,
                    compiled.messages,
                    step_tools,
                    step_cancel,
                    Some(llm_tx),
                )
                .await;
            let _ = forwarder.await;

            let resp = match resp {
                Ok(r) => r,
                Err(err) => {
                    self.telemetry
                        .record_turn_end(
                            &ctx.session_id,
                            first_ttft_ms.unwrap_or(0),
                            turn_start.elapsed().as_millis() as u64,
                            total_prompt_tokens,
                            total_completion_tokens,
                            total_cached_tokens,
                            false,
                            ctx.is_owner,
                        )
                        .await;
                    return Err(err);
                }
            };

            if first_ttft_ms.is_none() {
                first_ttft_ms = Some(resp.ttft_ms);
            }
            total_prompt_tokens += if resp.usage.prompt_tokens > 0 {
                resp.usage.prompt_tokens
            } else {
                compiled.stats.estimated_prompt_tokens
            };
            total_completion_tokens += resp.usage.completion_tokens;
            total_cached_tokens += resp.usage.cached_tokens;

            if let Some(r) = &resp.reasoning_content {
                if !all_reasoning.is_empty() {
                    all_reasoning.push_str("\n---\n");
                }
                all_reasoning.push_str(r);
            }

            if resp.interrupted {
                interrupted = true;
                break;
            }

            // 确认非中断后再把用户消息正式落库
            if !user_persisted {
                self.store
                    .append_message(&ctx.session_id, &ctx.user_message)
                    .await?;
                appended_msg_ids.push(ctx.user_message.id.clone());
                user_persisted = true;
            }

            // 防止强制收尾步仍吐出未执行的悬空 tool_calls 污染会话历史
            let (assistant_text, persisted_tool_calls) = if force_final_text && !resp.tool_calls.is_empty() {
                let text = if resp.content.trim().is_empty() {
                    "[本轮操作步数已达上限，部分步骤尚未完成]".to_string()
                } else {
                    resp.content.clone()
                };
                (text, Vec::new())
            } else if force_final_text && resp.content.trim().is_empty() {
                (
                    "[本轮操作步数已达上限，部分步骤尚未完成]".to_string(),
                    Vec::new(),
                )
            } else {
                (resp.content.clone(), resp.tool_calls.clone())
            };

            let assistant_msg = ChatMessage::assistant(
                assistant_text.clone(),
                resp.reasoning_content.clone(),
                persisted_tool_calls,
            );
            history.push(assistant_msg.clone());
            self.store
                .append_message(&ctx.session_id, &assistant_msg)
                .await?;
            appended_msg_ids.push(assistant_msg.id.clone());

            if force_final_text || resp.tool_calls.is_empty() {
                final_reply = assistant_text;
                break;
            }

            if !resp.content.trim().is_empty() {
                let tool_names: Vec<String> =
                    resp.tool_calls.iter().map(|t| t.name.clone()).collect();
                intermediate_steps.push((resp.content.clone(), tool_names));
            }

            // 依次执行模型发起的 tool_calls（统一经由 PolicyEngine 三态评估 + 污点追踪 + 审批闸门）
            for tc in &resp.tool_calls {
                let has_side_fx = self.tools.has_side_effects(&tc.name).await;
                let risk_tier = ToolRiskTier::infer_for_tool(&tc.name, has_side_fx);
                if let Some(tx) = &ctx.stream_tx {
                    let _ = tx.send(EngineEvent::ToolStart {
                        name: tc.name.clone(),
                        arguments: tc.arguments.clone(),
                    });
                }

                let parsed_args: Value = serde_json::from_str(&tc.arguments)
                    .unwrap_or_else(|_| serde_json::json!({ "_raw": tc.arguments }));
                let action_summary = summarize_tool_action(&tc.name, &parsed_args);
                let t0 = Instant::now();

                let decision = if hard_deny_lockdown
                    && matches!(risk_tier, ToolRiskTier::SystemExec | ToolRiskTier::ExternalSend)
                {
                    PolicyDecision::Deny {
                        reason: "防绕过熔断拦截：本轮前序步骤已触发安全红线拒绝，已锁死本轮后续 Shell 与外发调用；请直接向用户说明拒绝原因，严禁换命令绕过。".into(),
                    }
                } else {
                    evaluate_tool_policy(
                        &tc.name,
                        risk_tier,
                        &parsed_args,
                        &ctx.session_id,
                        ctx.actor_role,
                        turn_tainted,
                        &cfg,
                    )
                };

                let mut out = match decision {
                    PolicyDecision::Deny { reason } => {
                        hard_deny_lockdown = true;
                        turn_tainted = true;
                        warn!(
                            session_id = %ctx.session_id,
                            sender_id = %ctx.sender_id,
                            role = %ctx.actor_role.as_str(),
                            tool = %tc.name,
                            tainted = turn_tainted,
                            "安全策略 Deny 拦截工具调用: {reason}"
                        );
                        self.audit(
                            &ctx.session_id,
                            &ctx.channel,
                            &ctx.sender_id,
                            ctx.actor_role,
                            &tc.name,
                            risk_tier,
                            turn_tainted,
                            "deny",
                            &reason,
                            &action_summary,
                        )
                        .await;
                        ToolOutput::err(reason)
                    }
                    PolicyDecision::Ask {
                        reason,
                        summary,
                        risk_label,
                        is_credential,
                    } => {
                        // 非凭据类 Ask：若主人已在当前会话授予过匹配的临时规则（SessionGrant），自动免确认放行
                        let subject = extract_rule_match_subject(&tc.name, &parsed_args);
                        if !is_credential
                            && ctx.actor_role == ActorRole::Owner
                            && let Some(matched_rule) = self
                                .approvals
                                .matches_session_grant(&ctx.session_id, &tc.name, &subject)
                                .await
                        {
                            if has_side_fx {
                                ctx.side_effect_committed.store(true, Ordering::SeqCst);
                            }
                            let call_ctx = ToolCallContext {
                                session_id: ctx.session_id.clone(),
                                channel: ctx.channel.clone(),
                                sender_id: ctx.sender_id.clone(),
                                actor_role: ctx.actor_role,
                                is_owner: ctx.is_owner,
                                tainted: turn_tainted,
                                approved_sensitive_access: false,
                            };
                            let res = self.tools.execute(&tc.name, parsed_args, &call_ctx).await;
                            self.audit(
                                &ctx.session_id,
                                &ctx.channel,
                                &ctx.sender_id,
                                ctx.actor_role,
                                &tc.name,
                                risk_tier,
                                turn_tainted,
                                "session_grant_allow",
                                &format!("命中本会话临时放行规则 `{matched_rule}`"),
                                &summary,
                            )
                            .await;
                            res
                        } else if is_credential && credential_ask_pending {
                            let reason_msg = "本轮已生成敏感凭据审批单，请直接向主人展示已有审批单号等待确认，严禁重试或换方式访问受保护凭据。";
                            self.audit(
                                &ctx.session_id,
                                &ctx.channel,
                                &ctx.sender_id,
                                ctx.actor_role,
                                &tc.name,
                                risk_tier,
                                turn_tainted,
                                "deny",
                                reason_msg,
                                &summary,
                            )
                            .await;
                            ToolOutput::err(reason_msg)
                        } else {
                            if is_credential {
                                credential_ask_pending = true;
                            }
                            let ticket = self
                                .approvals
                                .create_pending(
                                    &ctx.session_id,
                                    &ctx.channel,
                                    &ctx.sender_id,
                                    &tc.name,
                                    risk_tier,
                                    parsed_args.clone(),
                                    summary.clone(),
                                    reason.clone(),
                                    risk_label.clone(),
                                    is_credential,
                                    turn_tainted,
                                    cfg.security.approval_ttl_secs,
                                )
                                .await;
                            info!(
                                approval_id = %ticket.id,
                                session_id = %ctx.session_id,
                                tool = %tc.name,
                                risk = %risk_label,
                                is_credential,
                                suggested_rule = ?ticket.suggested_rule,
                                "触发主人审批单"
                            );
                            self.audit(
                                &ctx.session_id,
                                &ctx.channel,
                                &ctx.sender_id,
                                ctx.actor_role,
                                &tc.name,
                                risk_tier,
                                turn_tainted,
                                "ask",
                                &format!("[{}] {}", ticket.id, reason),
                                &summary,
                            )
                            .await;
                            self.telemetry.emit(TelemetryEvent::Custom {
                                kind: "approval_created".into(),
                                payload: json!({
                                    "id": ticket.id,
                                    "session_id": ticket.session_id,
                                    "tool_name": ticket.tool_name,
                                    "risk_label": ticket.risk_label,
                                    "summary": ticket.summary,
                                    "is_credential": ticket.is_credential,
                                    "suggested_rule": ticket.suggested_rule
                                }),
                            });

                            let options_hint = if let Some(ref rule) = ticket.suggested_rule {
                                format!(
                                    "可选回复：\n\
                                     - 「确认」（或「确认 {}」）：仅本次放行\n\
                                     - 「本会话允许」：本会话内同类操作免再确认（规则：`{rule}`）\n\
                                     - 「永久允许」：写入永久白名单（规则：`{rule}`）\n\
                                     - 「拒绝」：取消执行（也可在调试后台一键审批）",
                                    ticket.id
                                )
                            } else {
                                format!(
                                    "（敏感凭据仅限单次私聊放行）请告知主人回复「确认」（或「确认 {}」）放行本次，回复「拒绝」取消。",
                                    ticket.id
                                )
                            };

                            ToolOutput::err(format!(
                                "[需要主人当面确认 | 审批单: {} | 类型: {} | 有效期 {} 秒]\n\
                                 拟执行操作: {}\n\
                                 拦截原因: {}\n\
                                 {}\n\
                                 请如实向主人展示完整路径/命令与审批单号，严禁尝试绕过或替代执行。",
                                ticket.id,
                                risk_label,
                                cfg.security.approval_ttl_secs,
                                summary,
                                reason,
                                options_hint
                            ))
                        }
                    }
                    PolicyDecision::Allow { .. } => {
                        if has_side_fx {
                            ctx.side_effect_committed.store(true, Ordering::SeqCst);
                        }
                        let call_ctx = ToolCallContext {
                            session_id: ctx.session_id.clone(),
                            channel: ctx.channel.clone(),
                            sender_id: ctx.sender_id.clone(),
                            actor_role: ctx.actor_role,
                            is_owner: ctx.is_owner,
                            tainted: turn_tainted,
                            approved_sensitive_access: false,
                        };
                        let res = self.tools.execute(&tc.name, parsed_args, &call_ctx).await;
                        if matches!(
                            risk_tier,
                            ToolRiskTier::SystemExec
                                | ToolRiskTier::ExternalSend
                                | ToolRiskTier::AdminControl
                        ) || (risk_tier == ToolRiskTier::SafeCompute && !ctx.is_owner)
                        {
                            let audit_decision = if res.is_error
                                && (res.content.contains("算力让路") || res.content.contains("生图频控"))
                            {
                                "rate_limited"
                            } else {
                                "allow"
                            };
                            self.audit(
                                &ctx.session_id,
                                &ctx.channel,
                                &ctx.sender_id,
                                ctx.actor_role,
                                &tc.name,
                                risk_tier,
                                turn_tainted,
                                audit_decision,
                                if res.is_error { "执行返回错误" } else { "策略放行执行" },
                                &action_summary,
                            )
                            .await;
                        }
                        res
                    }
                };

                // 污点传播：本轮只要从外部网页/外部文件读入内容，后续步骤即进入污点态
                if matches!(tc.name.as_str(), "web_search" | "web_fetch" | "inspect_file")
                    || out.content.contains("<untrusted_external_data")
                {
                    turn_tainted = true;
                }

                out.content = redact_secrets(&out.content, &cfg);
                let dur = t0.elapsed().as_millis() as u64;
                let preview: String = out.content.chars().take(180).collect();

                self.telemetry
                    .record_tool_trace(ToolTraceItem {
                        timestamp: Utc::now(),
                        session_id: ctx.session_id.clone(),
                        tool_name: tc.name.clone(),
                        duration_ms: dur,
                        is_error: out.is_error,
                        preview: preview.clone(),
                    })
                    .await;
                if let Some(tx) = &ctx.stream_tx {
                    let _ = tx.send(EngineEvent::ToolEnd {
                        name: tc.name.clone(),
                        is_error: out.is_error,
                        duration_ms: dur,
                        preview,
                    });
                }

                let tool_msg = ChatMessage::tool_result(tc.id.clone(), tc.name.clone(), out.content);
                if tc.name == "send_message" && !out.is_error {
                    used_send_message = true;
                    if let Ok(args_val) = serde_json::from_str::<Value>(&tc.arguments) {
                        for key in ["text", "voice_text"] {
                            if let Some(s) = args_val.get(key).and_then(Value::as_str) {
                                let trimmed = s.trim();
                                if !trimmed.is_empty() {
                                    send_message_previews.push(trimmed.to_string());
                                }
                            }
                        }
                    }
                }
                history.push(tool_msg.clone());
                self.store.append_message(&ctx.session_id, &tool_msg).await?;
                appended_msg_ids.push(tool_msg.id.clone());
            }
        }

        let total_ms = turn_start.elapsed().as_millis() as u64;
        let ttft_ms = first_ttft_ms.unwrap_or(total_ms);
        self.telemetry
            .record_turn_end(
                &ctx.session_id,
                ttft_ms,
                total_ms,
                total_prompt_tokens,
                total_completion_tokens,
                total_cached_tokens,
                interrupted,
                ctx.is_owner,
            )
            .await;

        let rescued_reply =
            merge_intermediate_replies(final_reply.clone(), &intermediate_steps, used_send_message);
        if rescued_reply != final_reply {
            info!(
                session_id = %ctx.session_id,
                had_silent_final = is_silent_final_candidate(&final_reply),
                intermediate_count = intermediate_steps.len(),
                "已救援合并带工具调用的中间步骤面向用户正文/富媒体"
            );
            final_reply = rescued_reply;
        }
        let final_reply = redact_secrets(&final_reply, &cfg);

        Ok(TurnResult {
            reply_text: final_reply,
            reasoning_text: if all_reasoning.is_empty() {
                None
            } else {
                Some(all_reasoning)
            },
            interrupted,
            steps,
            ttft_ms,
            total_ms,
            prompt_tokens: total_prompt_tokens,
            completion_tokens: total_completion_tokens,
            cached_tokens: total_cached_tokens,
            frozen_prefix_sha256: last_frozen_sha,
            appended_msg_ids,
            had_side_effects: ctx.side_effect_committed.load(Ordering::SeqCst),
            used_send_message,
            send_message_preview: if send_message_previews.is_empty() {
                None
            } else {
                Some(
                    send_message_previews
                        .join(" ")
                        .chars()
                        .take(200)
                        .collect(),
                )
            },
        })
    }
}

/// 判断文本是否为空、孤立静默令牌，或「孤立静默令牌 + 纯闭合括号独白」
fn is_silent_final_candidate(text: &str) -> bool {
    let trimmed = text.trim();
    if trimmed.is_empty() {
        return true;
    }
    const TOKENS: [&str; 3] = ["[SILENT]", "NO_REPLY", "HEARTBEAT_OK"];
    let is_token = |s: &str| TOKENS.iter().any(|tok| s.trim().eq_ignore_ascii_case(tok));
    let is_pure_paren = |s: &str| -> bool {
        let t = s.trim();
        if t.is_empty() {
            return false;
        }
        let mut stack: Vec<char> = Vec::new();
        let mut saw = false;
        for ch in t.chars() {
            if stack.is_empty() {
                if ch.is_whitespace() {
                    continue;
                }
                match ch {
                    '（' => {
                        stack.push('）');
                        saw = true;
                    }
                    '(' => {
                        stack.push(')');
                        saw = true;
                    }
                    _ => return false,
                }
            } else {
                match ch {
                    '（' => stack.push('）'),
                    '(' => stack.push('('),
                    '）' | ')' => {
                        if stack.last().copied() == Some(ch) {
                            stack.pop();
                        } else if ch == ')' && stack.last().copied() == Some('(') {
                            stack.pop();
                        } else {
                            return false;
                        }
                    }
                    _ => {}
                }
            }
        }
        saw && stack.is_empty()
    };

    if is_token(trimmed) {
        return true;
    }
    let lines: Vec<&str> = trimmed
        .lines()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .collect();
    if !lines.is_empty() && is_token(lines[0]) {
        let rest = lines[1..].join("\n");
        if rest.trim().is_empty() || is_pure_paren(&rest) {
            return true;
        }
    }
    if !lines.is_empty() && is_token(lines[lines.len() - 1]) {
        let head = lines[..lines.len() - 1].join("\n");
        if head.trim().is_empty() || is_pure_paren(&head) {
            return true;
        }
    }
    false
}

/// 判断中间步骤是否明确面向用户输出（含富媒体标签，或仅伴随纯记账工具产生）
fn is_definitive_user_reply(content: &str, tool_names: &[String]) -> bool {
    let lower = content.to_ascii_lowercase();
    if lower.contains("<voice") || lower.contains("<image") {
        return true;
    }
    !tool_names.is_empty()
        && tool_names.iter().all(|name| {
            matches!(
                name.as_str(),
                "memory_append" | "schedule_reminder" | "cancel_reminder"
            )
        })
}

/// 在 ReAct 循环结束后救援被吞掉的中间步骤面向用户正文与富媒体标签
pub(crate) fn merge_intermediate_replies(
    final_reply: String,
    intermediate_steps: &[(String, Vec<String>)],
    used_send_message: bool,
) -> String {
    if used_send_message {
        return final_reply;
    }
    let non_silent: Vec<(usize, &str, &[String])> = intermediate_steps
        .iter()
        .enumerate()
        .filter(|(_, (c, _))| !is_silent_final_candidate(c))
        .map(|(i, (c, tools))| (i, c.trim(), tools.as_slice()))
        .collect();
    if non_silent.is_empty() {
        return final_reply;
    }

    if is_silent_final_candidate(&final_reply) {
        let last_idx = non_silent.last().map(|(i, _, _)| *i);
        let mut parts: Vec<&str> = Vec::new();
        for (idx, content, tools) in non_silent {
            if is_definitive_user_reply(content, tools) || Some(idx) == last_idx {
                if !parts.iter().any(|p| *p == content) {
                    parts.push(content);
                }
            }
        }
        return if parts.is_empty() {
            final_reply
        } else {
            parts.join("\n\n")
        };
    }

    let final_trimmed = final_reply.trim();
    let mut prefix_parts: Vec<&str> = Vec::new();
    for (_, content, tools) in non_silent {
        if is_definitive_user_reply(content, tools)
            && !final_trimmed.contains(content)
            && !prefix_parts.iter().any(|p| *p == content)
        {
            prefix_parts.push(content);
        }
    }
    if prefix_parts.is_empty() {
        final_reply
    } else {
        prefix_parts.push(final_trimmed);
        prefix_parts.join("\n\n")
    }
}

/// 在干净的 User 消息边界切分历史，保证绝不撕裂 assistant(tool_calls) 与 tool 结果对
fn split_history_at_user_boundary(
    history: &[ChatMessage],
    keep_recent: usize,
) -> Option<(&[ChatMessage], &[ChatMessage])> {
    if history.len() <= keep_recent + 2 {
        return None;
    }
    let mut split_idx = history.len().saturating_sub(keep_recent);
    while split_idx > 0 && history[split_idx].role != Role::User {
        split_idx -= 1;
    }
    if split_idx < 2 {
        return None;
    }
    Some((&history[..split_idx], &history[split_idx..]))
}

/// 工具对安全压缩（机械摘录回退版）：保证不会把 `assistant(tool_calls)` 和紧随其后的 `tool` 结果切开，
/// 同时仅在此阶段把被压缩区间的历史图片折叠为文字占位符，保护常态下的前缀 KV Cache。
pub fn compact_history_safe(
    history: &[ChatMessage],
    keep_recent: usize,
) -> (Vec<ChatMessage>, usize) {
    let Some((older, recent)) = split_history_at_user_boundary(history, keep_recent) else {
        return (history.to_vec(), 0);
    };

    let mut summary_lines = Vec::new();
    summary_lines.push(format!(
        "[历史对话安全压缩摘要：已折叠更早的 {} 条消息]",
        older.len()
    ));
    for m in older {
        let role_tag = match m.role {
            Role::User => "用户",
            Role::Assistant => "助手",
            Role::Tool => "工具",
            Role::System => "系统",
        };
        let mut snippet = m.plain_text().replace('\n', " ");
        if m.has_images() {
            if !snippet.is_empty() {
                snippet.push(' ');
            }
            snippet.push_str("[历史图片已归档]");
        }
        if snippet.is_empty() && !m.tool_calls.is_empty() {
            let names: Vec<&str> = m.tool_calls.iter().map(|t| t.name.as_str()).collect();
            snippet = format!("[调用工具: {}]", names.join(", "));
        }
        let truncated: String = snippet.chars().take(120).collect();
        if !truncated.is_empty() {
            summary_lines.push(format!("- {role_tag}: {truncated}"));
        }
    }

    // 限制摘要总长度防止反向膨胀
    let mut summary_text = summary_lines.join("\n");
    if summary_text.chars().count() > 6000 {
        summary_text = summary_text.chars().take(6000).collect::<String>() + "\n...(更早记录已归档至 SQLite)";
    }

    let mut out = Vec::with_capacity(recent.len() + 1);
    out.push(ChatMessage::user_parts(vec![ContentPart::text(summary_text)]));
    out.extend_from_slice(recent);
    (out, older.len())
}

/// 修复会话历史中因进程异常重启或 `LIMIT 512` 截断产生的孤儿 `tool_calls` / `tool` 消息。
/// 返回 `(head_trimmed, mid_repaired)`：头部截断属正常窗口滑动，仅记 debug；中间异常记 warn。
/// 正常无异常时保持零修改，避免影响 Prompt Prefix KV-Cache。
fn repair_dangling_tool_calls(history: &mut Vec<ChatMessage>) -> (usize, usize) {
    let mut head_trimmed = 0usize;
    let mut mid_repaired = 0usize;
    let mut out: Vec<ChatMessage> = Vec::with_capacity(history.len());
    let mut i = 0usize;

    // 1. 跳过历史头部因 LIMIT 截断产生的孤儿 Role::Tool 消息
    while i < history.len() && history[i].role == Role::Tool {
        head_trimmed += 1;
        i += 1;
    }

    while i < history.len() {
        let msg = &history[i];
        if msg.role == Role::Assistant && !msg.tool_calls.is_empty() {
            let calls = msg.tool_calls.clone();
            out.push(msg.clone());
            i += 1;

            // 收集紧随其后的连续 Role::Tool 响应块
            let mut matched_by_id: std::collections::HashMap<String, ChatMessage> =
                std::collections::HashMap::new();
            let mut valid_ids: std::collections::HashSet<&str> =
                calls.iter().map(|tc| tc.id.as_str()).collect();
            let mut block_count = 0usize;
            while i < history.len() && history[i].role == Role::Tool {
                block_count += 1;
                let tmsg = &history[i];
                if let Some(tid) = tmsg.tool_call_id.as_deref()
                    && valid_ids.contains(tid)
                    && !matched_by_id.contains_key(tid)
                {
                    matched_by_id.insert(tid.to_string(), tmsg.clone());
                } else {
                    mid_repaired += 1;
                }
                i += 1;
            }
            // 若紧随其后的 tool 块顺序与数量已完全匹配，保持原顺序；否则按 calls 顺序补齐
            let all_present = calls.iter().all(|tc| matched_by_id.contains_key(&tc.id));
            if all_present && block_count == calls.len() {
                let start = i - block_count;
                for tmsg in &history[start..i] {
                    out.push(tmsg.clone());
                }
            } else {
                for tc in &calls {
                    if let Some(existing) = matched_by_id.remove(&tc.id) {
                        out.push(existing);
                    } else {
                        mid_repaired += 1;
                        out.push(ChatMessage::tool_result(
                            tc.id.clone(),
                            tc.name.clone(),
                            "[系统恢复] 上一次工具执行因进程重启或异常中断，未完成并可能未送达。",
                        ));
                    }
                }
            }
            valid_ids.clear();
            continue;
        }

        // 2. 丢弃不紧跟任何 assistant(tool_calls) 的孤立 Role::Tool 消息
        if msg.role == Role::Tool {
            mid_repaired += 1;
            i += 1;
            continue;
        }

        out.push(msg.clone());
        i += 1;
    }

    if head_trimmed > 0 || mid_repaired > 0 {
        *history = out;
    }
    (head_trimmed, mid_repaired)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::ToolCall;

    #[test]
    fn compaction_never_splits_tool_call_pairs() {
        let history = vec![
            ChatMessage::user_text("第一句"),
            ChatMessage::assistant("回一".into(), None, vec![]),
            ChatMessage::user_text("查下文件"),
            ChatMessage::assistant(
                "".into(),
                None,
                vec![ToolCall {
                    id: "c1".into(),
                    name: "read_file".into(),
                    arguments: "{}".into(),
                }],
            ),
            ChatMessage::tool_result("c1", "read_file", "ok"),
            ChatMessage::assistant("读完了".into(), None, vec![]),
            ChatMessage::user_text("最新一句"),
        ];
        // 请求只保留 3 条会正好落到 tool_result 上；函数必须向左对齐到 user 边界
        let (compacted, dropped) = compact_history_safe(&history, 3);
        assert_eq!(dropped, 2);
        assert_eq!(compacted[1].role, Role::User);
        assert_eq!(compacted[1].plain_text(), "查下文件");
        assert_eq!(compacted[3].role, Role::Tool);
    }

    #[test]
    fn rescues_intermediate_reply_before_no_reply_without_send_message() {
        let steps = vec![(
            "今晚打算怎么安排作息呀？".to_string(),
            vec!["exec_shell".to_string()],
        )];
        let merged = merge_intermediate_replies("NO_REPLY".to_string(), &steps, false);
        assert_eq!(merged, "今晚打算怎么安排作息呀？");
    }

    #[test]
    fn merges_voice_intermediate_reply_with_memory_append() {
        let steps = vec![(
            "先记一笔。\n<voice instruct=\"温柔\">晚安哦。</voice>".to_string(),
            vec!["memory_append".to_string()],
        )];
        let merged = merge_intermediate_replies("明天见啦～".to_string(), &steps, false);
        assert_eq!(
            merged,
            "先记一笔。\n<voice instruct=\"温柔\">晚安哦。</voice>\n\n明天见啦～"
        );
    }

    #[test]
    fn does_not_prepend_normal_transition_text_before_final_answer() {
        let steps = vec![(
            "我先帮你查一下文件。".to_string(),
            vec!["read_file".to_string()],
        )];
        let merged = merge_intermediate_replies("文件内容是 42。".to_string(), &steps, false);
        assert_eq!(merged, "文件内容是 42。");
    }

    #[test]
    fn keeps_no_reply_when_send_message_already_delivered() {
        let steps = vec![(
            "我已经先发过去啦。".to_string(),
            vec!["send_message".to_string()],
        )];
        let merged = merge_intermediate_replies("NO_REPLY".to_string(), &steps, true);
        assert_eq!(merged, "NO_REPLY");
    }

    #[test]
    fn merges_memory_append_text_step_without_duplication() {
        let steps = vec![
            ("好的，这就帮你记下来！".to_string(), vec!["memory_append".to_string()]),
            ("好的，这就帮你记下来！".to_string(), vec!["memory_append".to_string()]),
        ];
        let merged = merge_intermediate_replies("已经写好日记啦。".to_string(), &steps, false);
        assert_eq!(merged, "好的，这就帮你记下来！\n\n已经写好日记啦。");
    }

    #[test]
    fn repair_dangling_tool_calls_leaves_valid_history_untouched() {
        let mut history = vec![
            ChatMessage::user_text("hi"),
            ChatMessage::assistant(
                "".into(),
                None,
                vec![
                    ToolCall {
                        id: "c1".into(),
                        name: "tool_a".into(),
                        arguments: "{}".into(),
                    },
                    ToolCall {
                        id: "c2".into(),
                        name: "tool_b".into(),
                        arguments: "{}".into(),
                    },
                ],
            ),
            ChatMessage::tool_result("c2", "tool_b", "b ok"),
            ChatMessage::tool_result("c1", "tool_a", "a ok"),
            ChatMessage::assistant("done".into(), None, vec![]),
        ];
        let snapshot = history.clone();
        assert_eq!(repair_dangling_tool_calls(&mut history), (0, 0));
        assert_eq!(history.len(), snapshot.len());
        assert_eq!(history[2].tool_call_id.as_deref(), Some("c2"));
        assert_eq!(history[3].tool_call_id.as_deref(), Some("c1"));
    }

    #[test]
    fn repair_dangling_tool_calls_closes_trailing_unfinished_call() {
        let mut history = vec![
            ChatMessage::user_text("发语音"),
            ChatMessage::assistant(
                "".into(),
                None,
                vec![ToolCall {
                    id: "call_hung".into(),
                    name: "send_message".into(),
                    arguments: "{}".into(),
                }],
            ),
        ];
        assert_eq!(repair_dangling_tool_calls(&mut history), (0, 1));
        assert_eq!(history.len(), 3);
        assert_eq!(history[2].role, Role::Tool);
        assert_eq!(history[2].tool_call_id.as_deref(), Some("call_hung"));
        assert_eq!(history[2].tool_name.as_deref(), Some("send_message"));
        assert!(history[2].plain_text().contains("[系统恢复]"));
    }

    #[test]
    fn repair_dangling_tool_calls_drops_leading_and_orphan_tools() {
        let mut history = vec![
            ChatMessage::tool_result("head_orphan", "old_tool", "stale"),
            ChatMessage::user_text("hello"),
            ChatMessage::assistant("ok".into(), None, vec![]),
            ChatMessage::tool_result("mid_orphan", "weird", "stale"),
        ];
        assert_eq!(repair_dangling_tool_calls(&mut history), (1, 1));
        assert_eq!(history.len(), 2);
        assert_eq!(history[0].role, Role::User);
        assert_eq!(history[1].role, Role::Assistant);
    }

    #[test]
    fn repair_dangling_tool_calls_fills_only_missing_calls_in_multi_call() {
        let mut history = vec![
            ChatMessage::user_text("go"),
            ChatMessage::assistant(
                "".into(),
                None,
                vec![
                    ToolCall {
                        id: "c1".into(),
                        name: "tool_a".into(),
                        arguments: "{}".into(),
                    },
                    ToolCall {
                        id: "c2".into(),
                        name: "tool_b".into(),
                        arguments: "{}".into(),
                    },
                ],
            ),
            ChatMessage::tool_result("c1", "tool_a", "real result"),
            ChatMessage::user_text("next"),
        ];
        assert_eq!(repair_dangling_tool_calls(&mut history), (0, 1));
        assert_eq!(history.len(), 5);
        assert_eq!(history[2].tool_call_id.as_deref(), Some("c1"));
        assert_eq!(history[2].plain_text(), "real result");
        assert_eq!(history[3].tool_call_id.as_deref(), Some("c2"));
        assert!(history[3].plain_text().contains("[系统恢复]"));
        assert_eq!(history[4].role, Role::User);
    }
}
