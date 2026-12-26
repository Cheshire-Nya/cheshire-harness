//! Cheshire Harness 核心层：配置热重载、多模态消息模型、KV-Cache 优先提示词编排、
//! OpenAI 流式客户端、ReAct 工具循环与实时遥测总线。

pub mod awareness;
pub mod config;
pub mod embedding;
pub mod engine;
pub mod kv_prompt;
pub mod llm;
pub mod media;
pub mod rerank;
pub mod security;
pub mod telemetry;
pub mod types;

pub use awareness::{AwarenessItem, AwarenessPool};
pub use config::{AgentConfig, BrowserSection, ComputeGuardConfig, ConfigStore, CronJobConfig, SecuritySection};
pub use embedding::{bytes_to_f32_vec, cosine_similarity, embed_texts, f32_slice_to_bytes, rrf_merge};
pub use engine::{AgentEngine, ApprovedExecutionOutcome, EngineEvent, TurnContext, TurnResult};
pub use kv_prompt::{CompiledPrompt, KvPromptCompiler, PromptStats, SkillSummary, WorkspaceSnapshot};
pub use llm::{LlmClient, LlmStreamEvent};
pub use rerank::{RerankOutcome, rerank_hits};
pub use security::{
    ApprovalManager, ApprovalScope, ComputeGuard, ComputeLoadLevel, OwnerApprovalReply,
    PendingApproval, PolicyDecision, SessionGrantRecord, check_catastrophic_shell,
    check_outbound_target, check_sensitive_path, check_shell_command, derive_approval_rule,
    evaluate_tool_policy, extract_rule_match_subject, frame_untrusted, is_tool_visible_for_role,
    is_trusted_owner, redact_secrets, resolve_actor_role, summarize_tool_action,
};
pub use telemetry::{TelemetryEvent, TelemetryHub, TelemetrySnapshot};
pub use types::*;
