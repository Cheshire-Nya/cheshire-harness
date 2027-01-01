//! 通用消息、附件、工具定义与跨 Crate 抽象 Trait。

use anyhow::Result;
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use uuid::Uuid;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Role {
    System,
    User,
    Assistant,
    Tool,
}

/// OpenAI 兼容多模态内容片段（图片直通主模型原生视觉输入）
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ContentPart {
    Text {
        text: String,
    },
    ImageUrl {
        url: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        detail: Option<String>,
    },
}

impl ContentPart {
    pub fn text(s: impl Into<String>) -> Self {
        Self::Text { text: s.into() }
    }

    pub fn image_url(url: impl Into<String>) -> Self {
        Self::ImageUrl {
            url: url.into(),
            detail: Some("auto".to_string()),
        }
    }

    pub fn to_openai_json(&self) -> Value {
        match self {
            Self::Text { text } => serde_json::json!({
                "type": "text",
                "text": text,
            }),
            Self::ImageUrl { url, detail } => {
                let mut img = serde_json::json!({ "url": url });
                if let Some(d) = detail {
                    img["detail"] = Value::String(d.clone());
                }
                serde_json::json!({
                    "type": "image_url",
                    "image_url": img,
                })
            }
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ToolCall {
    pub id: String,
    pub name: String,
    pub arguments: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ChatMessage {
    pub id: String,
    pub role: Role,
    pub content: Vec<ContentPart>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reasoning_content: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tool_calls: Vec<ToolCall>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tool_call_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tool_name: Option<String>,
    pub created_at: DateTime<Utc>,
}

impl ChatMessage {
    pub fn user_text(text: impl Into<String>) -> Self {
        Self {
            id: Uuid::new_v4().to_string(),
            role: Role::User,
            content: vec![ContentPart::text(text)],
            reasoning_content: None,
            tool_calls: Vec::new(),
            tool_call_id: None,
            tool_name: None,
            created_at: Utc::now(),
        }
    }

    pub fn user_parts(parts: Vec<ContentPart>) -> Self {
        Self {
            id: Uuid::new_v4().to_string(),
            role: Role::User,
            content: parts,
            reasoning_content: None,
            tool_calls: Vec::new(),
            tool_call_id: None,
            tool_name: None,
            created_at: Utc::now(),
        }
    }

    pub fn assistant(
        text: String,
        reasoning_content: Option<String>,
        tool_calls: Vec<ToolCall>,
    ) -> Self {
        let content = if text.is_empty() {
            Vec::new()
        } else {
            vec![ContentPart::text(text)]
        };
        Self {
            id: Uuid::new_v4().to_string(),
            role: Role::Assistant,
            content,
            reasoning_content,
            tool_calls,
            tool_call_id: None,
            tool_name: None,
            created_at: Utc::now(),
        }
    }

    pub fn tool_result(
        tool_call_id: impl Into<String>,
        tool_name: impl Into<String>,
        output: impl Into<String>,
    ) -> Self {
        Self {
            id: Uuid::new_v4().to_string(),
            role: Role::Tool,
            content: vec![ContentPart::text(output)],
            reasoning_content: None,
            tool_calls: Vec::new(),
            tool_call_id: Some(tool_call_id.into()),
            tool_name: Some(tool_name.into()),
            created_at: Utc::now(),
        }
    }

    pub fn plain_text(&self) -> String {
        self.content
            .iter()
            .filter_map(|p| match p {
                ContentPart::Text { text } => Some(text.as_str()),
                ContentPart::ImageUrl { .. } => None,
            })
            .collect::<Vec<_>>()
            .join("\n")
    }

    pub fn has_images(&self) -> bool {
        self.content
            .iter()
            .any(|p| matches!(p, ContentPart::ImageUrl { .. }))
    }

    /// 估算消息的 Token 规模（中文约 0.7 token/char，ASCII 约 0.25 token/char，每图按 768 token 计）
    pub fn estimate_tokens(&self) -> usize {
        let mut total = 8usize;
        for part in &self.content {
            match part {
                ContentPart::Text { text } => total += estimate_str_tokens(text),
                ContentPart::ImageUrl { .. } => total += 768,
            }
        }
        for tc in &self.tool_calls {
            total += estimate_str_tokens(&tc.name) + estimate_str_tokens(&tc.arguments) + 12;
        }
        total
    }

    /// 序列化为 OpenAI Chat Completions 消息对象（支持附加动态尾部上下文而不污染历史）
    pub fn to_openai_json(&self, ephemeral_suffix: Option<&str>) -> Value {
        self.to_openai_json_with_reasoning(ephemeral_suffix, false)
    }

    /// 序列化为 OpenAI Chat Completions 消息对象；
    /// 对带 `tool_calls` 的 `assistant` 消息始终附带 `reasoning_content` 键以兼容云端思考模型回退校验
    /// （历史旧轮固定为空字符串以保护 Prefix KV Cache，当前活跃工具轮回传真实思考原文）。
    pub fn to_openai_json_with_reasoning(
        &self,
        ephemeral_suffix: Option<&str>,
        include_reasoning_content: bool,
    ) -> Value {
        self.to_openai_json_with_options(None, ephemeral_suffix, include_reasoning_content)
    }

    /// 完整参数化序列化：支持在文本前附着不可变时间锚点前缀（仅作用于渲染层，不改入库内容）与尾部动态上下文。
    pub fn to_openai_json_with_options(
        &self,
        ephemeral_prefix: Option<&str>,
        ephemeral_suffix: Option<&str>,
        include_reasoning_content: bool,
    ) -> Value {
        let role_str = match self.role {
            Role::System => "system",
            Role::User => "user",
            Role::Assistant => "assistant",
            Role::Tool => "tool",
        };
        let mut obj = serde_json::Map::new();
        obj.insert("role".to_string(), Value::String(role_str.to_string()));

        if self.has_images() {
            let mut parts: Vec<Value> = Vec::with_capacity(self.content.len() + 2);
            let mut prefix_applied = ephemeral_prefix.is_none_or(str::is_empty);
            for part in &self.content {
                if !prefix_applied
                    && let ContentPart::Text { text } = part
                    && let Some(prefix) = ephemeral_prefix
                {
                    parts.push(ContentPart::text(format!("{prefix}{text}")).to_openai_json());
                    prefix_applied = true;
                } else {
                    parts.push(part.to_openai_json());
                }
            }
            if !prefix_applied
                && let Some(prefix) = ephemeral_prefix
            {
                parts.insert(0, ContentPart::text(prefix.trim_end()).to_openai_json());
            }
            if let Some(suffix) = ephemeral_suffix
                && !suffix.is_empty()
            {
                parts.push(ContentPart::text(suffix).to_openai_json());
            }
            obj.insert("content".to_string(), Value::Array(parts));
        } else {
            let mut text = self.plain_text();
            if let Some(prefix) = ephemeral_prefix
                && !prefix.is_empty()
                && !text.is_empty()
            {
                text = format!("{prefix}{text}");
            }
            if let Some(suffix) = ephemeral_suffix
                && !suffix.is_empty()
            {
                if !text.is_empty() {
                    text.push_str("\n\n");
                }
                text.push_str(suffix);
            }
            if text.is_empty() && !self.tool_calls.is_empty() {
                obj.insert("content".to_string(), Value::Null);
            } else {
                obj.insert("content".to_string(), Value::String(text));
            }
        }

        if !self.tool_calls.is_empty() {
            let calls: Vec<Value> = self
                .tool_calls
                .iter()
                .map(|tc| {
                    serde_json::json!({
                        "id": tc.id,
                        "type": "function",
                        "function": {
                            "name": tc.name,
                            "arguments": tc.arguments,
                        }
                    })
                })
                .collect();
            obj.insert("tool_calls".to_string(), Value::Array(calls));
            if self.role == Role::Assistant {
                if include_reasoning_content {
                    // 本地 Qwen4 preserve_thinking 路径仅保留非空思考原文，绝不塞空串诱发连续空 <think></think> 思考坍缩
                    if let Some(rc) = self.reasoning_content.as_deref()
                        && !rc.trim().is_empty()
                    {
                        obj.insert("reasoning_content".to_string(), Value::String(rc.to_string()));
                    }
                } else {
                    obj.insert("reasoning_content".to_string(), Value::String(String::new()));
                }
            }
        } else if self.role == Role::Assistant
            && include_reasoning_content
            && let Some(rc) = self.reasoning_content.as_deref()
            && !rc.trim().is_empty()
        {
            obj.insert("reasoning_content".to_string(), Value::String(rc.to_string()));
        }
        if let Some(id) = &self.tool_call_id {
            obj.insert("tool_call_id".to_string(), Value::String(id.clone()));
        }
        if let Some(name) = &self.tool_name {
            obj.insert("name".to_string(), Value::String(name.clone()));
        }
        Value::Object(obj)
    }
}

pub fn estimate_str_tokens(s: &str) -> usize {
    let mut ascii = 0usize;
    let mut non_ascii = 0usize;
    for ch in s.chars() {
        if ch.is_ascii() {
            ascii += 1;
        } else {
            non_ascii += 1;
        }
    }
    (ascii / 4) + (non_ascii * 7 / 10) + 1
}

/// 入站附件：图片直通视觉塔，语音走 ASR，任意文件统一落盘到 workspace/inbox/
#[derive(Debug, Clone)]
pub enum InboundAttachment {
    ImageBytes {
        data: Vec<u8>,
        mime: String,
        filename: Option<String>,
    },
    ImageUrl {
        url: String,
    },
    AudioBytes {
        data: Vec<u8>,
        mime: String,
        filename: String,
    },
    /// 任意下载落盘后的本地文件（文档/压缩包/视频/APK/图片/音频原档等）
    FileSaved {
        path: String,
        filename: String,
        mime: String,
        size_bytes: usize,
    },
}

/// 引用消息索引记录（持久化于 SQLite `qq_ref_index`，用于将 QQ `REFIDX_xxx` 映射回发送者、时间与完整正文）
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MessageRefRecord {
    pub ref_idx: String,
    pub message_id: String,
    pub session_id: String,
    pub sender_id: String,
    pub sender_name: Option<String>,
    pub is_bot: bool,
    pub content: String,
    pub attachments_summary: String,
    pub created_at: DateTime<Utc>,
}

/// 从 `messages` 历史表按正文片段反查到的命中信息（用于未命中 `qq_ref_index` 时的兜底定位）
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HistorySnippetHit {
    pub role: Role,
    pub created_at: DateTime<Utc>,
}

/// 已解析的入站引用消息上下文（与当前新消息分离，防止模型误把引用原文当新消息）
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QuotedMessage {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ref_idx: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sender_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sender_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub is_bot: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub content: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub attachments_summary: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timestamp: Option<DateTime<Utc>>,
    /// "store+elements" | "store" | "elements+history" | "elements" | "unresolved"
    pub source: String,
}

#[async_trait]
pub trait MessageRefStore: Send + Sync {
    async fn upsert_message_ref(&self, rec: &MessageRefRecord) -> Result<()>;
    async fn get_message_ref(&self, key: &str) -> Result<Option<MessageRefRecord>>;
    async fn find_history_by_snippet(
        &self,
        session_id: &str,
        snippet: &str,
    ) -> Result<Option<HistorySnippetHit>>;
    /// 按会话拉取近期入站/出站消息索引（按时间升序返回，供群聊旁听上下文窗口使用）
    async fn list_recent_message_refs(
        &self,
        session_id: &str,
        limit: usize,
        since: Option<DateTime<Utc>>,
    ) -> Result<Vec<MessageRefRecord>> {
        let _ = (session_id, limit, since);
        Ok(Vec::new())
    }
}

/// 通道统一入站事件
#[derive(Debug, Clone)]
pub struct InboundMessage {
    pub id: String,
    pub channel: String,
    pub session_id: String,
    pub sender_id: String,
    pub sender_name: Option<String>,
    pub text: String,
    pub attachments: Vec<InboundAttachment>,
    /// 供通道回复定位的元数据（如 QQ msg_id / openid / group_openid）
    pub reply_meta: Value,
    /// 已解析的引用历史消息（若有）；与 `text` 分离以便模型精准区分引用上下文与新消息
    pub quote: Option<QuotedMessage>,
    /// A2A、CLI、心跳唤醒等场景跳过连发防抖立即推理
    pub bypass_debounce: bool,
    pub timestamp: DateTime<Utc>,
}

/// 请求主体角色分级（Owner > TrustedUser > Guest）
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum ActorRole {
    #[default]
    Owner,
    TrustedUser,
    Guest,
}

impl ActorRole {
    pub fn is_owner(self) -> bool {
        matches!(self, Self::Owner)
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Owner => "owner",
            Self::TrustedUser => "trusted_user",
            Self::Guest => "guest",
        }
    }
}

/// 工具风险与能力分级（替代单一 has_side_effects，驱动 Allow/Ask/Deny 三态权限决策）
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ToolRiskTier {
    /// 纯只读查询与解析（读工作区、识图、文档解析、搜网、读记忆）
    ReadOnly,
    /// 无系统破坏性的算力消费工具（生图、语音合成），受动态算力感知限流控制
    SafeCompute,
    /// 工作区写入与个人状态修改（写文件、记记忆、定提醒）
    WorkspaceWrite,
    /// 主动对外发送消息（跨会话发 QQ、A2A）
    ExternalSend,
    /// 系统命令执行与后台长任务（exec_shell、spawn_background_task）
    SystemExec,
    /// 权限与信任名单管理（仅 Owner 可调用，污点态需确认）
    AdminControl,
}

impl ToolRiskTier {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::ReadOnly => "read_only",
            Self::SafeCompute => "safe_compute",
            Self::WorkspaceWrite => "workspace_write",
            Self::ExternalSend => "external_send",
            Self::SystemExec => "system_exec",
            Self::AdminControl => "admin_control",
        }
    }

    pub fn infer_for_tool(name: &str, has_side_effects: bool) -> Self {
        match name {
            "read_file"
            | "list_dir"
            | "search_files"
            | "view_image"
            | "vl4b_batch_vision"
            | "inspect_file"
            | "web_search"
            | "web_fetch"
            | "memory_recall"
            | "list_reminders"
            | "load_skill"
            | "job_status"
            | "list_background_jobs" => Self::ReadOnly,
            "comfy_generate" | "breeze_speak" => Self::SafeCompute,
            "write_file"
            | "edit_file"
            | "memory_append"
            | "schedule_reminder"
            | "cancel_reminder" => Self::WorkspaceWrite,
            "send_message" | "a2a_send" => Self::ExternalSend,
            "exec_shell" | "spawn_background_job" | "spawn_background_task" => Self::SystemExec,
            "manage_trusted_users" => Self::AdminControl,
            _ if !has_side_effects => Self::ReadOnly,
            _ => Self::SystemExec,
        }
    }
}

/// 工具规格声明（按名称确定性排序后写入 Segment 0，确保 KV Cache 字节稳定）
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ToolDefinition {
    pub name: String,
    pub description: String,
    pub parameters: Value,
    /// 具有不可逆外部副作用（如发消息、写文件、执行 Shell）的工具在执行期间不允许被新消息粗暴打断
    #[serde(default)]
    pub has_side_effects: bool,
}

impl ToolDefinition {
    pub fn effective_risk_tier(&self) -> ToolRiskTier {
        ToolRiskTier::infer_for_tool(&self.name, self.has_side_effects)
    }

    pub fn to_openai_json(&self) -> Value {
        serde_json::json!({
            "type": "function",
            "function": {
                "name": self.name,
                "description": self.description,
                "parameters": self.parameters,
            }
        })
    }
}

#[derive(Debug, Clone)]
pub struct ToolCallContext {
    pub session_id: String,
    pub channel: String,
    pub sender_id: String,
    pub actor_role: ActorRole,
    pub is_owner: bool,
    pub tainted: bool,
    /// 仅当该次调用已通过主人一次性审批单（ApprovalManager）精准放行时为 true
    pub approved_sensitive_access: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ToolOutput {
    pub content: String,
    #[serde(default)]
    pub is_error: bool,
}

impl ToolOutput {
    pub fn ok(content: impl Into<String>) -> Self {
        Self {
            content: content.into(),
            is_error: false,
        }
    }

    pub fn err(content: impl Into<String>) -> Self {
        Self {
            content: content.into(),
            is_error: true,
        }
    }
}

#[async_trait]
pub trait ToolExecutor: Send + Sync {
    async fn list_definitions(&self) -> Vec<ToolDefinition>;
    /// 返回全部已注册工具（含被 tools.deny 临时禁用的条目，供管理后台展示与启停）
    async fn list_all_definitions(&self) -> Vec<ToolDefinition> {
        self.list_definitions().await
    }
    async fn has_side_effects(&self, name: &str) -> bool;
    async fn execute(&self, name: &str, arguments: Value, ctx: &ToolCallContext) -> ToolOutput;
}

/// 记忆与会话持久化抽象（由 cheshire-memory 实现）
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RecallHit {
    pub source: String,
    pub snippet: String,
    pub score: f64,
}

#[async_trait]
pub trait SessionStore: Send + Sync {
    async fn load_messages(&self, session_id: &str, limit: usize) -> Result<Vec<ChatMessage>>;
    async fn append_message(&self, session_id: &str, msg: &ChatMessage) -> Result<()>;
    async fn replace_messages(&self, session_id: &str, messages: &[ChatMessage]) -> Result<()>;
    async fn clear_session(&self, session_id: &str) -> Result<()>;
    async fn delete_messages_by_ids(&self, _session_id: &str, _ids: &[String]) -> Result<usize> {
        Ok(0)
    }
    async fn recall(&self, query: &str, limit: usize) -> Result<Vec<RecallHit>>;
    async fn vector_recall(
        &self,
        _query_vec: &[f32],
        _model: &str,
        _limit: usize,
    ) -> Result<Vec<RecallHit>> {
        Ok(Vec::new())
    }
    async fn list_sessions(&self) -> Result<Vec<SessionSummary>>;
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SessionSummary {
    pub session_id: String,
    pub message_count: usize,
    pub updated_at: DateTime<Utc>,
}

/// 持久化定时提醒记录（SQLite `reminders` 表）
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReminderRecord {
    pub id: String,
    pub session_id: String,
    pub channel: String,
    pub title: String,
    pub message: String,
    pub fire_at: DateTime<Utc>,
    /// None=一次性；支持 "daily:HH:MM" / "weekday:HH:MM" / "every:<secs>"
    pub repeat_spec: Option<String>,
    /// "pending" | "done" | "cancelled"
    pub status: String,
    pub created_at: DateTime<Utc>,
    pub last_fired_at: Option<DateTime<Utc>>,
}

#[async_trait]
pub trait ReminderStore: Send + Sync {
    async fn add_reminder(&self, rec: &ReminderRecord) -> Result<()>;
    async fn list_reminders(&self, include_done: bool) -> Result<Vec<ReminderRecord>>;
    async fn cancel_reminder(&self, id: &str) -> Result<bool>;
    async fn take_due_reminders(&self, now: DateTime<Utc>, tz_offset_secs: i32) -> Result<Vec<ReminderRecord>>;
}

/// 主动跨会话外发抽象（由 CompanionRuntime 实现，供 `send_message` 工具调用）
#[derive(Debug, Clone)]
pub struct OutboundDispatchRequest {
    pub target_session: String,
    pub text: Option<String>,
    pub voice_text: Option<String>,
    pub voice_instruct: Option<String>,
    pub audio_path: Option<String>,
    pub image_path: Option<String>,
    pub image_caption: Option<String>,
}

#[async_trait]
pub trait OutboundDispatcher: Send + Sync {
    async fn dispatch_outbound(&self, req: OutboundDispatchRequest) -> Result<String>;
}

/// 通道自动记录的可见联系人/群友目录（支撑群里 @ 提及与私聊指名道姓授/撤权）
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct KnownUserRecord {
    pub user_id: String,
    pub channel: String,
    pub last_group_id: Option<String>,
    pub observed_name: Option<String>,
    pub alias: Option<String>,
    pub last_snippet: Option<String>,
    pub last_seen_at: DateTime<Utc>,
}

/// 安全权限决策与审批审计记录（SQLite `security_audit` 表）
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SecurityAuditRecord {
    pub id: i64,
    pub timestamp: DateTime<Utc>,
    pub session_id: String,
    pub channel: String,
    pub sender_id: String,
    pub actor_role: String,
    pub tool_name: String,
    pub risk_tier: String,
    pub tainted: bool,
    /// "allow" | "ask" | "deny" | "approved_executed" | "rejected" | "rate_limited"
    pub decision: String,
    pub reason: String,
    pub args_preview: String,
}

#[async_trait]
pub trait SecurityStore: Send + Sync {
    async fn upsert_known_user(&self, rec: &KnownUserRecord) -> Result<()>;
    async fn list_known_users(&self, limit: usize) -> Result<Vec<KnownUserRecord>>;
    async fn find_known_users(&self, query: &str, limit: usize) -> Result<Vec<KnownUserRecord>>;
    async fn set_known_user_alias(&self, user_id: &str, alias: &str) -> Result<()>;
    async fn record_security_audit(&self, rec: &SecurityAuditRecord) -> Result<()>;
    async fn list_security_audits(&self, limit: usize) -> Result<Vec<SecurityAuditRecord>>;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn preserves_non_empty_reasoning_content_for_text_and_tool_messages() {
        let txt_msg = ChatMessage::assistant("回复正文".into(), Some("思考过程".into()), vec![]);
        let with_rc = txt_msg.to_openai_json_with_reasoning(None, true);
        assert_eq!(with_rc["reasoning_content"], "思考过程");
        let without_rc = txt_msg.to_openai_json_with_reasoning(None, false);
        assert!(without_rc.get("reasoning_content").is_none());

        let blank_msg = ChatMessage::assistant("回复正文".into(), Some("   ".into()), vec![]);
        let blank_json = blank_msg.to_openai_json_with_reasoning(None, true);
        assert!(blank_json.get("reasoning_content").is_none());

        let tool_msg = ChatMessage::assistant(
            String::new(),
            Some("工具思考".into()),
            vec![ToolCall {
                id: "call_1".into(),
                name: "demo".into(),
                arguments: "{}".into(),
            }],
        );
        let t_with = tool_msg.to_openai_json_with_reasoning(None, true);
        assert_eq!(t_with["reasoning_content"], "工具思考");
        let t_without = tool_msg.to_openai_json_with_reasoning(None, false);
        assert_eq!(t_without["reasoning_content"], "");

        let empty_tool_msg = ChatMessage::assistant(
            String::new(),
            None,
            vec![ToolCall {
                id: "call_empty".into(),
                name: "demo".into(),
                arguments: "{}".into(),
            }],
        );
        let et_with = empty_tool_msg.to_openai_json_with_reasoning(None, true);
        assert!(et_with.get("reasoning_content").is_none());
        let et_without = empty_tool_msg.to_openai_json_with_reasoning(None, false);
        assert_eq!(et_without["reasoning_content"], "");
    }

    #[test]
    fn applies_ephemeral_prefix_and_suffix_to_text_and_multimodal_messages() {
        let plain = ChatMessage::user_text("回家了");
        let pj = plain.to_openai_json_with_options(Some("[12-31 21:13] "), Some("<tail/>"), true);
        assert_eq!(pj["content"], "[12-31 21:13] 回家了\n\n<tail/>");

        let mm = ChatMessage::user_parts(vec![
            ContentPart::text("看图"),
            ContentPart::image_url("data:image/jpeg;base64,AAAA"),
        ]);
        let mj = mm.to_openai_json_with_options(Some("[12-31 21:13] "), Some("<tail/>"), true);
        let arr = mj["content"].as_array().expect("multimodal array");
        assert_eq!(arr.len(), 3);
        assert_eq!(arr[0]["text"], "[12-31 21:13] 看图");
        assert_eq!(arr[1]["type"], "image_url");
        assert_eq!(arr[2]["text"], "<tail/>");

        let img_only = ChatMessage::user_parts(vec![ContentPart::image_url("data:image/jpeg;base64,BBBB")]);
        let ij = img_only.to_openai_json_with_options(Some("[12-31 21:14] "), None, true);
        let iarr = ij["content"].as_array().expect("image-only array");
        assert_eq!(iarr.len(), 2);
        assert_eq!(iarr[0]["text"], "[12-31 21:14]");
        assert_eq!(iarr[1]["type"], "image_url");
    }
}
