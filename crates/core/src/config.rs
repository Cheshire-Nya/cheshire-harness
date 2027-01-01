//! TOML 配置模型与基于 `notify` 的热重载存储。

use anyhow::{Context, Result};
use notify::{Event, EventKind, RecommendedWatcher, RecursiveMode, Watcher};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use tokio::sync::RwLock;
use tracing::{info, warn};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AgentConfig {
    pub agent: AgentSection,
    pub llm: LlmSection,
    #[serde(default)]
    pub server: ServerSection,
    #[serde(default)]
    pub companion: CompanionSection,
    #[serde(default)]
    pub hooks: HooksSection,
    #[serde(default)]
    pub multimodal: MultimodalSection,
    #[serde(default)]
    pub memory: MemorySection,
    #[serde(default)]
    pub channels: ChannelsSection,
    #[serde(default)]
    pub mcp: McpSection,
    #[serde(default)]
    pub tools: ToolsSection,
    #[serde(default)]
    pub web: WebSection,
    #[serde(default)]
    pub browser: BrowserSection,
    #[serde(default)]
    pub security: SecuritySection,
    #[serde(default)]
    pub cron: Vec<CronJobConfig>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AgentSection {
    pub id: String,
    pub name: String,
    pub workspace: PathBuf,
    #[serde(default = "default_data_dir")]
    pub data_dir: PathBuf,
    #[serde(default = "default_timezone")]
    pub timezone: String,
    #[serde(default = "default_max_tool_steps")]
    pub max_tool_steps: usize,
    #[serde(default = "default_max_context_tokens")]
    pub max_context_tokens: usize,
    #[serde(default = "default_compact_trigger_tokens")]
    pub compact_trigger_tokens: usize,
    #[serde(default = "default_keep_recent_messages")]
    pub keep_recent_messages: usize,
    /// 单个常驻 Markdown 文件最大字符数（避免历史巨型 AGENTS.md 占满前缀）
    #[serde(default = "default_bootstrap_max_chars")]
    pub bootstrap_max_chars: usize,
    /// 常驻冻结前缀加载的引导文件列表（按确定顺序拼接）
    #[serde(default = "default_bootstrap_files")]
    pub bootstrap_files: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LlmSection {
    pub base_url: String,
    #[serde(default)]
    pub api_key: String,
    #[serde(default)]
    pub api_key_env: Option<String>,
    pub model: String,
    #[serde(default)]
    pub fallback_base_url: Option<String>,
    #[serde(default)]
    pub fallback_api_key: Option<String>,
    #[serde(default)]
    pub fallback_model: Option<String>,
    #[serde(default)]
    pub temperature: Option<f32>,
    #[serde(default = "default_max_tokens")]
    pub max_tokens: u32,
    #[serde(default = "default_llm_timeout_secs")]
    pub timeout_secs: u64,
    /// 发往原生视觉多模态模型前的图片最大边长
    #[serde(default = "default_vision_max_edge")]
    pub vision_max_edge: u32,
    #[serde(default = "default_vision_jpeg_quality")]
    pub vision_jpeg_quality: u8,
    /// 透传给 OpenAI 兼容网关的附加字段（注意：不要强塞网关不支持的 reasoning_effort）
    #[serde(default)]
    pub extra_body: BTreeMap<String, serde_json::Value>,
}

impl LlmSection {
    pub fn resolved_api_key(&self) -> String {
        if let Some(env_name) = &self.api_key_env
            && let Ok(val) = std::env::var(env_name)
            && !val.trim().is_empty()
        {
            return val;
        }
        self.api_key.clone()
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ServerSection {
    #[serde(default = "default_bind")]
    pub bind: String,
    #[serde(default)]
    pub base_path: String,
    #[serde(default)]
    pub auth_token: Option<String>,
    #[serde(default = "default_true")]
    pub console_enabled: bool,
    #[serde(default = "default_true")]
    pub telemetry_enabled: bool,
    #[serde(default)]
    pub hub_webhook_url: Option<String>,
}

impl Default for ServerSection {
    fn default() -> Self {
        Self {
            bind: default_bind(),
            base_path: String::new(),
            auth_token: None,
            console_enabled: true,
            telemetry_enabled: true,
            hub_webhook_url: None,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CompanionSection {
    /// 连发消息基础防抖窗口（毫秒）
    #[serde(default = "default_debounce_ms")]
    pub debounce_ms: u64,
    /// 持续连发时的最大合并等待上限（毫秒）
    #[serde(default = "default_debounce_max_ms")]
    pub debounce_max_ms: u64,
    /// 模型生成回复中途（尚未触发不可逆外部工具副作用前）允许新消息优雅打断
    #[serde(default = "default_true")]
    pub interrupt_on_new_message: bool,
    /// 是否按自然短句切分气泡发送
    #[serde(default = "default_true")]
    pub bubble_split: bool,
    #[serde(default = "default_bubble_min_delay_ms")]
    pub bubble_min_delay_ms: u64,
    #[serde(default = "default_bubble_max_delay_ms")]
    pub bubble_max_delay_ms: u64,
    /// 单轮最大气泡数：0=按自然空行全拆不强行合并尾段（内置防刷屏保护上限 24）；1=单条不拆；>=2=最多拆 N 条
    #[serde(default = "default_bubble_max_count")]
    pub bubble_max_count: usize,
    /// 自动解析 `<voice instruct="...">...</voice>` 情绪语音标签
    #[serde(default = "default_true")]
    pub tts_auto_tagged: bool,
    /// 边生成边吐气泡（无工具调用时，SSE 每完成一个完整段落立刻先发出首气泡）
    #[serde(default = "default_true")]
    pub stream_bubbles: bool,
    /// 空闲异步记账与记忆提炼（停聊 N 秒或满 M 轮后后台异步提炼，零聊天延迟）
    #[serde(default)]
    pub idle_consolidate_enabled: bool,
    #[serde(default = "default_idle_consolidate_secs")]
    pub idle_consolidate_secs: u64,
    #[serde(default = "default_idle_consolidate_min_turns")]
    pub idle_consolidate_min_turns: usize,
    /// 跳过空闲异步记忆提炼与状态补记的会话 ID 前缀列表（例如 `["mc:"]`）
    #[serde(default)]
    pub idle_consolidate_exclude_prefixes: Vec<String>,
    /// 双 Agent 同群时的防抢话冷却秒数
    #[serde(default = "default_group_turn_cooldown_secs")]
    pub group_turn_cooldown_secs: u64,
    /// 同群中已知同伴 Agent 的 sender_id 列表（用于防互相刷屏协调）
    #[serde(default)]
    pub peer_bot_ids: Vec<String>,
}

impl Default for CompanionSection {
    fn default() -> Self {
        Self {
            debounce_ms: default_debounce_ms(),
            debounce_max_ms: default_debounce_max_ms(),
            interrupt_on_new_message: true,
            bubble_split: true,
            bubble_min_delay_ms: default_bubble_min_delay_ms(),
            bubble_max_delay_ms: default_bubble_max_delay_ms(),
            bubble_max_count: default_bubble_max_count(),
            tts_auto_tagged: true,
            stream_bubbles: true,
            idle_consolidate_enabled: false,
            idle_consolidate_secs: default_idle_consolidate_secs(),
            idle_consolidate_min_turns: default_idle_consolidate_min_turns(),
            idle_consolidate_exclude_prefixes: Vec::new(),
            group_turn_cooldown_secs: default_group_turn_cooldown_secs(),
            peer_bot_ids: Vec::new(),
        }
    }
}

/// 生命周期 Hook 与静音心跳配置（所有状态机算法全部外置热改，绝不写死在 Rust 里）
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HooksSection {
    /// 统一注入到所有外部状态脚本的环境变量（例如 STATE_FILE、LEDGER_FILE、MISSING_STATE_FILE）
    #[serde(default)]
    pub env: BTreeMap<String, String>,
    #[serde(default = "default_hook_timeout_secs")]
    pub timeout_secs: u64,
    /// 是否启用后台随机抖动心跳
    #[serde(default)]
    pub heartbeat_enabled: bool,
    /// 心跳基础周期（秒，默认 27 分钟 = 1620s）
    #[serde(default = "default_heartbeat_interval_secs")]
    pub heartbeat_interval_secs: u64,
    /// 心跳随机抖动范围（秒，±jitter）
    #[serde(default = "default_heartbeat_jitter_secs")]
    pub heartbeat_jitter_secs: u64,
    /// 心跳先执行的状态补算命令（例如 state_tick_v2.py tick），不触发 LLM
    #[serde(default)]
    pub heartbeat_tick_cmd: Vec<String>,
    /// 唤醒判定命令（例如 missing_heartbeat.py check）：退出码 0 才唤醒 LLM，非 0 安静跳过（0 token）
    #[serde(default)]
    pub wake_check_cmd: Vec<String>,
    /// 唤醒通过后才按需读取并注入尾部提示的 Markdown 文件（如主人格 + 惦记模式）
    #[serde(default)]
    pub wake_prompt_files: Vec<String>,
    /// 唤醒后默认投递目标会话（例如 "qqbot:c2c:<openid>" 或 "console:main"）
    #[serde(default = "default_wake_session")]
    pub wake_target_session: String,
    /// 每轮推理前（Segment 3 尾部构建）只读拉取状态快照的命令（stdout 直接作为尾部状态块）
    #[serde(default)]
    pub before_prompt_cmd: Vec<String>,
    /// 每轮对话结束后异步执行的记账钩子（通过 stdin 传入当轮 JSON 摘要）
    #[serde(default)]
    pub after_turn_cmd: Vec<String>,
    /// 空闲异步整理检测到情绪/互动增量时调用的状态记账前缀命令（末尾自动追加 `--kind <kind>`）
    #[serde(default)]
    pub idle_state_cmd: Vec<String>,
    /// 凌晨做梦与记忆归档开关
    #[serde(default)]
    pub dream_enabled: bool,
    #[serde(default = "default_dream_hour")]
    pub dream_hour: u32,
    #[serde(default)]
    pub dream_minute: u32,
    #[serde(default)]
    pub dream_prompt: Option<String>,
    /// 每天凌晨做梦归档完成后自动对 workspace 执行一次 git 快照提交
    #[serde(default = "default_true")]
    pub dream_git_snapshot: bool,
}

impl Default for HooksSection {
    fn default() -> Self {
        Self {
            env: BTreeMap::new(),
            timeout_secs: default_hook_timeout_secs(),
            heartbeat_enabled: false,
            heartbeat_interval_secs: default_heartbeat_interval_secs(),
            heartbeat_jitter_secs: default_heartbeat_jitter_secs(),
            heartbeat_tick_cmd: Vec::new(),
            wake_check_cmd: Vec::new(),
            wake_prompt_files: Vec::new(),
            wake_target_session: default_wake_session(),
            before_prompt_cmd: Vec::new(),
            after_turn_cmd: Vec::new(),
            idle_state_cmd: Vec::new(),
            dream_enabled: false,
            dream_hour: default_dream_hour(),
            dream_minute: 0,
            dream_prompt: None,
            dream_git_snapshot: true,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MultimodalSection {
    /// Breeze TTS OpenAI 兼容端点（如 http://127.0.0.1:8091/v1/audio/speech）
    #[serde(default)]
    pub breeze_url: Option<String>,
    #[serde(default)]
    pub breeze_api_key: String,
    #[serde(default = "default_breeze_voice")]
    pub breeze_voice: String,
    #[serde(default = "default_breeze_model")]
    pub breeze_model: String,
    #[serde(default = "default_breeze_format")]
    pub breeze_format: String,
    /// 语音条转文字 ASR 端点（如 http://127.0.0.1:8099/v1/audio/transcriptions）
    #[serde(default)]
    pub asr_url: Option<String>,
    #[serde(default)]
    pub asr_api_key: String,
    #[serde(default)]
    pub asr_api_key_file: Option<PathBuf>,
    #[serde(default = "default_asr_model")]
    pub asr_model: String,
    /// VL4B 专职批量识图工具端点（仅在批量识别任务时由工具显式调用，不拦截日常聊天图片）
    #[serde(default)]
    pub vl4b_url: Option<String>,
    #[serde(default)]
    pub vl4b_api_key: String,
    #[serde(default)]
    pub vl4b_api_key_file: Option<PathBuf>,
    #[serde(default = "default_vl4b_model")]
    pub vl4b_model: String,
    /// 可选 ComfyUI 或自定义生图 API 端点
    #[serde(default)]
    pub comfy_url: Option<String>,
}

impl MultimodalSection {
    pub fn resolved_asr_api_key(&self) -> String {
        if let Some(path) = &self.asr_api_key_file
            && let Ok(val) = std::fs::read_to_string(path)
            && !val.trim().is_empty()
        {
            return val.trim().to_string();
        }
        self.asr_api_key.trim().to_string()
    }

    pub fn resolved_vl4b_api_key(&self) -> String {
        if let Some(path) = &self.vl4b_api_key_file
            && let Ok(val) = std::fs::read_to_string(path)
            && !val.trim().is_empty()
        {
            return val.trim().to_string();
        }
        self.vl4b_api_key.trim().to_string()
    }
}

impl Default for MultimodalSection {
    fn default() -> Self {
        Self {
            breeze_url: None,
            breeze_api_key: String::new(),
            breeze_voice: default_breeze_voice(),
            breeze_model: default_breeze_model(),
            breeze_format: default_breeze_format(),
            asr_url: None,
            asr_api_key: String::new(),
            asr_api_key_file: None,
            asr_model: default_asr_model(),
            vl4b_url: None,
            vl4b_api_key: String::new(),
            vl4b_api_key_file: None,
            vl4b_model: default_vl4b_model(),
            comfy_url: None,
        }
    }
}

/// 记忆检索与二段式重排（Rerank）配置
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MemorySection {
    /// 每轮自动执行主动记忆召回并注入 Segment 3 动态尾部
    #[serde(default = "default_true")]
    pub auto_recall: bool,
    /// 一段式宽召回候选条数（送给 Rerank 精排）
    #[serde(default = "default_recall_candidates")]
    pub recall_candidates: usize,
    /// 精排后最终保留注入 Segment 3 的条数
    #[serde(default = "default_recall_top_k")]
    pub recall_top_k: usize,
    /// 低于该字符数的极短消息（如“嗯”“好”）跳过自动召回重排
    #[serde(default = "default_recall_min_query_chars")]
    pub recall_min_query_chars: usize,
    /// 路由网关或本地重排端点（如 http://127.0.0.1:8390/v1/rerank）
    #[serde(default)]
    pub rerank_url: Option<String>,
    #[serde(default = "default_rerank_model")]
    pub rerank_model: String,
    /// 留空时自动复用 `[llm].api_key`（同一路由网关鉴权）
    #[serde(default)]
    pub rerank_api_key: String,
    /// bge-reranker-v2-m3 返回原始 logit，默认 -1.0（低于此分数的无关噪音直接滤掉）
    #[serde(default = "default_rerank_min_score")]
    pub rerank_min_score: f64,
    #[serde(default = "default_rerank_timeout_secs")]
    pub rerank_timeout_secs: u64,
    /// OpenAI 兼容向量嵌入端点（如 https://tokenhub.tencentmaas.com/v1/embeddings）
    #[serde(default)]
    pub embedding_url: Option<String>,
    #[serde(default = "default_embedding_model")]
    pub embedding_model: String,
    #[serde(default)]
    pub embedding_api_key: String,
    #[serde(default = "default_embedding_timeout_secs")]
    pub embedding_timeout_secs: u64,
    /// 启动后低优先级后台分批补齐历史记忆向量索引（不阻塞启动与聊天）
    #[serde(default = "default_true")]
    pub embedding_bg_enabled: bool,
    #[serde(default = "default_embedding_bg_batch")]
    pub embedding_bg_batch_size: usize,
}

impl Default for MemorySection {
    fn default() -> Self {
        Self {
            auto_recall: true,
            recall_candidates: default_recall_candidates(),
            recall_top_k: default_recall_top_k(),
            recall_min_query_chars: default_recall_min_query_chars(),
            rerank_url: None,
            rerank_model: default_rerank_model(),
            rerank_api_key: String::new(),
            rerank_min_score: default_rerank_min_score(),
            rerank_timeout_secs: default_rerank_timeout_secs(),
            embedding_url: None,
            embedding_model: default_embedding_model(),
            embedding_api_key: String::new(),
            embedding_timeout_secs: default_embedding_timeout_secs(),
            embedding_bg_enabled: true,
            embedding_bg_batch_size: default_embedding_bg_batch(),
        }
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ChannelsSection {
    #[serde(default)]
    pub a2a: A2aChannelConfig,
    #[serde(default)]
    pub qqbot: QqBotChannelConfig,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct A2aChannelConfig {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default = "default_a2a_rate_limit")]
    pub rate_limit_per_minute: u32,
    #[serde(default = "default_a2a_reply_timeout_ms")]
    pub reply_timeout_ms: u64,
    #[serde(default)]
    pub expose_agents: Vec<String>,
    #[serde(default)]
    pub advertised_url: Option<String>,
    /// 防止两个 Agent 互相发消息陷入无限循环的自动轮次预算
    #[serde(default = "default_a2a_max_auto_turns")]
    pub max_auto_turns: u32,
    #[serde(default)]
    pub peers: BTreeMap<String, A2aPeerConfig>,
}

impl Default for A2aChannelConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            rate_limit_per_minute: default_a2a_rate_limit(),
            reply_timeout_ms: default_a2a_reply_timeout_ms(),
            expose_agents: Vec::new(),
            advertised_url: None,
            max_auto_turns: default_a2a_max_auto_turns(),
            peers: BTreeMap::new(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct A2aPeerConfig {
    /// 对方调用我方 /a2a/v1 时携带的 Bearer Token
    pub token: String,
    /// 我方主动发往对方的 /a2a/v1 URL（可选）
    #[serde(default)]
    pub url: Option<String>,
    /// 我方主动发往对方时携带的 Bearer Token（可选）
    #[serde(default)]
    pub outbound_token: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QqGroupConfig {
    #[serde(default)]
    pub name: String,
    #[serde(default)]
    pub require_mention: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QqBotChannelConfig {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default)]
    pub app_id: String,
    #[serde(default)]
    pub client_secret: String,
    #[serde(default)]
    pub sandbox: bool,
    /// "open" 或 "allowlist"
    #[serde(default = "default_dm_policy")]
    pub dm_policy: String,
    #[serde(default)]
    pub allow_from: Vec<String>,
    #[serde(default)]
    pub require_mention_in_group: bool,
    /// 按群 group_openid 独立配置是否需要 @（覆盖全局 require_mention_in_group）
    #[serde(default)]
    pub groups: BTreeMap<String, QqGroupConfig>,
    /// 入站任意文件附件单文件下载大小上限（默认 50 MB）
    #[serde(default = "default_max_attachment_bytes")]
    pub max_attachment_bytes: usize,
    #[serde(default = "default_true")]
    pub markdown_support: bool,
    /// 默认订阅 GROUP_AND_C2C_EVENT (1 << 25 = 33554432)
    #[serde(default = "default_qqbot_intents")]
    pub intents: u64,
    /// 群聊触发回复时自动注入的近期旁听消息条数上限（含未 @ 消息；0 = 关闭，默认 25）
    #[serde(default = "default_group_context_messages")]
    pub group_context_messages: usize,
    /// 群聊近期旁听窗口回溯小时数（0 = 不限时间，默认 12 小时）
    #[serde(default = "default_group_context_hours")]
    pub group_context_hours: u64,
}

impl QqBotChannelConfig {
    pub fn group_requires_mention(&self, group_openid: &str) -> bool {
        if let Some(g) = self.groups.get(group_openid) {
            return g.require_mention;
        }
        self.require_mention_in_group
    }
}

impl Default for QqBotChannelConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            app_id: String::new(),
            client_secret: String::new(),
            sandbox: false,
            dm_policy: default_dm_policy(),
            allow_from: Vec::new(),
            require_mention_in_group: false,
            groups: BTreeMap::new(),
            max_attachment_bytes: default_max_attachment_bytes(),
            markdown_support: true,
            intents: default_qqbot_intents(),
            group_context_messages: default_group_context_messages(),
            group_context_hours: default_group_context_hours(),
        }
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct McpSection {
    #[serde(default)]
    pub servers: Vec<McpServerConfig>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct McpServerConfig {
    pub name: String,
    /// "stdio" 或 "http"
    #[serde(default = "default_mcp_transport")]
    pub transport: String,
    #[serde(default = "default_true")]
    pub enabled: bool,
    #[serde(default)]
    pub command: Option<String>,
    #[serde(default)]
    pub args: Vec<String>,
    #[serde(default)]
    pub env: BTreeMap<String, String>,
    #[serde(default)]
    pub url: Option<String>,
    #[serde(default)]
    pub headers: BTreeMap<String, String>,
    /// 单次 MCP 工具调用超时（秒），默认 60s
    #[serde(default = "default_mcp_timeout_secs")]
    pub timeout_secs: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ToolsSection {
    #[serde(default = "default_true")]
    pub shell_enabled: bool,
    #[serde(default = "default_shell_timeout_secs")]
    pub shell_timeout_secs: u64,
    #[serde(default = "default_shell_max_output_bytes")]
    pub shell_max_output_bytes: usize,
    #[serde(default)]
    pub deny: Vec<String>,
    /// 额外扫描 SKILL.md 的目录（默认自动扫描 <workspace>/skills）
    #[serde(default)]
    pub extra_skill_dirs: Vec<PathBuf>,
}

impl Default for ToolsSection {
    fn default() -> Self {
        Self {
            shell_enabled: true,
            shell_timeout_secs: default_shell_timeout_secs(),
            shell_max_output_bytes: default_shell_max_output_bytes(),
            deny: Vec::new(),
            extra_skill_dirs: Vec::new(),
        }
    }
}

/// 联网搜索与三级网页抓取配置（SearXNG 主搜 -> DeepSeek Responses API 兜底；HTTP -> Jina Reader -> 真实浏览器）
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WebSection {
    #[serde(default = "default_true")]
    pub enabled: bool,
    /// 自建鉴权 SearXNG 地址（如 https://search.example.com）
    #[serde(default)]
    pub searxng_url: Option<String>,
    #[serde(default)]
    pub searxng_token: String,
    #[serde(default)]
    pub searxng_token_file: Option<PathBuf>,
    /// DeepSeek Responses API 联网搜索兜底端点（如 https://api.deepseek.com/v1/responses）
    #[serde(default)]
    pub deepseek_search_url: Option<String>,
    #[serde(default = "default_deepseek_search_model")]
    pub deepseek_search_model: String,
    #[serde(default)]
    pub deepseek_search_api_key: String,
    #[serde(default)]
    pub deepseek_search_api_key_file: Option<PathBuf>,
    /// 抓取海外网页可选 HTTP/SOCKS 代理（如 http://127.0.0.1:1081）
    #[serde(default)]
    pub proxy_url: Option<String>,
    /// 公开网页遇 SPA 空壳或 403 时是否启用 r.jina.ai 阅读器作为第二级兜底
    #[serde(default = "default_true")]
    pub jina_reader_enabled: bool,
    /// 第三级终极兜底：真实无头浏览器抓取命令（如 [".../python", ".../cheshire_browser_fetch.py"]）
    #[serde(default)]
    pub browser_fetch_cmd: Vec<String>,
    #[serde(default = "default_web_timeout_secs")]
    pub timeout_secs: u64,
    #[serde(default = "default_max_fetch_chars")]
    pub max_fetch_chars: usize,
}

impl WebSection {
    pub fn resolved_searxng_token(&self) -> String {
        if let Some(path) = &self.searxng_token_file
            && let Ok(val) = std::fs::read_to_string(path)
            && !val.trim().is_empty()
        {
            return val.trim().to_string();
        }
        self.searxng_token.trim().to_string()
    }

    pub fn resolved_deepseek_search_key(&self) -> String {
        if let Some(path) = &self.deepseek_search_api_key_file
            && let Ok(val) = std::fs::read_to_string(path)
            && !val.trim().is_empty()
        {
            return val.trim().to_string();
        }
        self.deepseek_search_api_key.trim().to_string()
    }
}

impl Default for WebSection {
    fn default() -> Self {
        Self {
            enabled: true,
            searxng_url: None,
            searxng_token: String::new(),
            searxng_token_file: None,
            deepseek_search_url: None,
            deepseek_search_model: default_deepseek_search_model(),
            deepseek_search_api_key: String::new(),
            deepseek_search_api_key_file: None,
            proxy_url: None,
            jina_reader_enabled: true,
            browser_fetch_cmd: Vec::new(),
            timeout_secs: default_web_timeout_secs(),
            max_fetch_chars: default_max_fetch_chars(),
        }
    }
}

/// 控制台内置共用浏览器（基于 Chrome DevTools Protocol 实时 Screencast 与交互桥接）
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BrowserSection {
    /// 是否启用控制台「共用浏览器」面板（默认关闭，按需指向本机或内网 CDP 端口）
    #[serde(default)]
    pub enabled: bool,
    /// Chrome CDP HTTP 调试端点（仅允许回环或私网地址，默认 http://127.0.0.1:9222）
    #[serde(default = "default_browser_cdp_url")]
    pub cdp_url: String,
    /// JPEG Screencast 推流画质（30..=95，默认 75）
    #[serde(default = "default_browser_quality")]
    pub quality: u8,
    /// 默认桌面视口宽度（320..=2560，默认 1280）
    #[serde(default = "default_browser_viewport_width")]
    pub viewport_width: u32,
    /// 默认桌面视口高度（320..=1600，默认 800）
    #[serde(default = "default_browser_viewport_height")]
    pub viewport_height: u32,
}

impl Default for BrowserSection {
    fn default() -> Self {
        Self {
            enabled: false,
            cdp_url: default_browser_cdp_url(),
            quality: default_browser_quality(),
            viewport_width: default_browser_viewport_width(),
            viewport_height: default_browser_viewport_height(),
        }
    }
}

/// 可选的算力感知动态限流配置（默认关闭；推荐仅在本地自部署 GPU 生图/推理服务时按需启用）
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ComputeGuardConfig {
    #[serde(default)]
    pub enabled: bool,
    /// 模型路由网关健康接口（如 http://127.0.0.1:8390/health，探测 inflight/queued/shed_active）
    #[serde(default)]
    pub router_health_url: Option<String>,
    /// 推理引擎 Prometheus 指标接口（如 http://127.0.0.1:8080/metrics，探测 num_requests_running/waiting）
    #[serde(default)]
    pub inference_metrics_url: Option<String>,
    /// 本机 GPU 利用率 >= 该阈值（%）判定为高负载忙态，暂停非主人生图
    #[serde(default = "default_gpu_busy_threshold")]
    pub gpu_busy_threshold_pct: u32,
    /// 本机 GPU 利用率 >= 该阈值（%）判定为中度负载，自动收紧配额
    #[serde(default = "default_gpu_moderate_threshold")]
    pub gpu_moderate_threshold_pct: u32,
    /// TrustedUser 全局空闲态令牌桶容量（可连画张数）
    #[serde(default = "default_trusted_idle_burst")]
    pub trusted_idle_burst: u32,
    /// TrustedUser 全局空闲态恢复 1 张额度所需秒数
    #[serde(default = "default_trusted_idle_refill")]
    pub trusted_idle_refill_secs: u64,
    /// TrustedUser 中度负载态令牌桶容量
    #[serde(default = "default_trusted_mod_burst")]
    pub trusted_moderate_burst: u32,
    /// TrustedUser 中度负载态恢复 1 张额度所需秒数
    #[serde(default = "default_trusted_mod_refill")]
    pub trusted_moderate_refill_secs: u64,
    /// 普通群友（Guest）全局空闲态令牌桶容量
    #[serde(default = "default_guest_idle_burst")]
    pub guest_idle_burst: u32,
    /// 普通群友（Guest）全局空闲态恢复 1 张额度所需秒数
    #[serde(default = "default_guest_idle_refill")]
    pub guest_idle_refill_secs: u64,
}

impl Default for ComputeGuardConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            router_health_url: None,
            inference_metrics_url: None,
            gpu_busy_threshold_pct: default_gpu_busy_threshold(),
            gpu_moderate_threshold_pct: default_gpu_moderate_threshold(),
            trusted_idle_burst: default_trusted_idle_burst(),
            trusted_idle_refill_secs: default_trusted_idle_refill(),
            trusted_moderate_burst: default_trusted_mod_burst(),
            trusted_moderate_refill_secs: default_trusted_mod_refill(),
            guest_idle_burst: default_guest_idle_burst(),
            guest_idle_refill_secs: default_guest_idle_refill(),
        }
    }
}

fn default_gpu_busy_threshold() -> u32 {
    65
}
fn default_gpu_moderate_threshold() -> u32 {
    30
}
fn default_trusted_idle_burst() -> u32 {
    5
}
fn default_trusted_idle_refill() -> u64 {
    90
}
fn default_trusted_mod_burst() -> u32 {
    2
}
fn default_trusted_mod_refill() -> u64 {
    180
}
fn default_guest_idle_burst() -> u32 {
    2
}
fn default_guest_idle_refill() -> u64 {
    300
}
fn default_approval_ttl_secs() -> u64 {
    120
}

/// 纵深防御与主流 Harness 权限控制配置（RBAC + Allow/Ask/Deny 规则 + 污点追踪 + 算力感知限流）
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SecuritySection {
    #[serde(default = "default_true")]
    pub enabled: bool,
    /// 受信任的主人 sender_id 列表（如 QQ openid）；为空时不区分主客
    #[serde(default)]
    pub owner_ids: Vec<String>,
    /// 受信任熟人/亲友 sender_id 列表（可通过对话口头授/撤权并自动持久化）
    #[serde(default)]
    pub trusted_user_ids: Vec<String>,
    /// 联系人可读别名映射（user_id -> 昵称/称呼，用于私聊指名道姓授/撤权）
    #[serde(default)]
    pub user_aliases: BTreeMap<String, String>,
    /// 群聊或非主人会话启用角色分级限制（非主人不可调用 SystemExec / WorkspaceWrite / ExternalSend / AdminControl）
    #[serde(default = "default_true")]
    pub group_non_owner_readonly: bool,
    /// 是否允许普通群友在全局算力空闲时调用 SafeCompute（如 comfy_generate 画图）
    #[serde(default = "default_true")]
    pub guest_allow_safe_compute: bool,
    /// 启用一次性当面审批闸门（主人私聊索要凭据、高破坏命令、污点态敏感操作弹出确认单）
    #[serde(default = "default_true")]
    pub approval_enabled: bool,
    /// 一次性审批单有效期（秒，默认 120s）
    #[serde(default = "default_approval_ttl_secs")]
    pub approval_ttl_secs: u64,
    /// 启用污点追踪（本轮读入网页/外部文件或群友消息后，敏感操作自动从 Allow 升级为 Ask）
    #[serde(default = "default_true")]
    pub taint_escalation: bool,
    /// 保护 ~/.ssh、token.txt、主 .toml 配置等敏感凭据路径（非主人/群聊 Deny；主人私聊需 Ask 审批）
    #[serde(default = "default_true")]
    pub protect_sensitive_paths: bool,
    /// 额外禁止/受保护的路径前缀
    #[serde(default)]
    pub extra_denied_paths: Vec<String>,
    /// 拦截毁灭性系统命令与直接外传已知凭据的 Shell 命令
    #[serde(default = "default_true")]
    pub block_dangerous_shell: bool,
    /// 对外部网页、搜索结果、外部文件与陌生群友消息包裹不可信数据边界标签
    #[serde(default = "default_true")]
    pub frame_untrusted_content: bool,
    /// 对工具输出与最终回复中意外出现的已知配置密钥自动打码脱敏（主人私聊审批通过的单次凭据查询除外）
    #[serde(default = "default_true")]
    pub redact_known_secrets: bool,
    /// 类 Claude Code 自定义规则覆写（格式："tool_name" 或 "tool_name(通配符*)"，优先级：deny > ask > allow）
    #[serde(default)]
    pub allow_rules: Vec<String>,
    #[serde(default)]
    pub ask_rules: Vec<String>,
    #[serde(default)]
    pub deny_rules: Vec<String>,
    /// `send_message` 允许主动外发的目标会话白名单（空则不限制）
    #[serde(default)]
    pub allowed_send_targets: Vec<String>,
    /// 便捷目标别名映射（如 owner / dm / group_main -> qqbot:c2c:...）
    #[serde(default)]
    pub target_aliases: BTreeMap<String, String>,
    /// 动态算力感知生图限流配置
    #[serde(default)]
    pub compute_guard: ComputeGuardConfig,
}

impl Default for SecuritySection {
    fn default() -> Self {
        Self {
            enabled: true,
            owner_ids: Vec::new(),
            trusted_user_ids: Vec::new(),
            user_aliases: BTreeMap::new(),
            group_non_owner_readonly: true,
            guest_allow_safe_compute: true,
            approval_enabled: true,
            approval_ttl_secs: default_approval_ttl_secs(),
            taint_escalation: true,
            protect_sensitive_paths: true,
            extra_denied_paths: Vec::new(),
            block_dangerous_shell: true,
            frame_untrusted_content: true,
            redact_known_secrets: true,
            allow_rules: Vec::new(),
            ask_rules: Vec::new(),
            deny_rules: Vec::new(),
            allowed_send_targets: Vec::new(),
            target_aliases: BTreeMap::new(),
            compute_guard: ComputeGuardConfig::default(),
        }
    }
}

/// 配置文件静态定时任务（例如早晚问候、巡逻脚本等，支持 daily:HH:MM / weekday:HH:MM / every:Ns）
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CronJobConfig {
    pub name: String,
    #[serde(default = "default_true")]
    pub enabled: bool,
    /// 触发规则：如 "daily:08:30"、"weekday:09:00"、"every:3600s"
    pub schedule: String,
    /// 投递目标会话（如 qqbot:c2c:... 或 cron:bili-duty）
    pub target_session: String,
    /// 触发时发给 Agent 的提示词
    pub prompt: String,
    /// true 表示静默后台会话（不外发 QQ），false 表示允许向目标会话说话
    #[serde(default)]
    pub silent: bool,
}

impl AgentConfig {
    pub fn load_from_file(path: &Path) -> Result<Self> {
        let raw = std::fs::read_to_string(path)
            .with_context(|| format!("读取配置文件失败: {}", path.display()))?;
        let mut cfg: Self = toml::from_str(&raw)
            .with_context(|| format!("解析 TOML 配置失败: {}", path.display()))?;
        cfg.expand_paths();
        Ok(cfg)
    }

    pub fn expand_paths(&mut self) {
        self.agent.workspace = expand_tilde(&self.agent.workspace);
        self.agent.data_dir = expand_tilde(&self.agent.data_dir);
        for d in &mut self.tools.extra_skill_dirs {
            *d = expand_tilde(d);
        }
        if let Some(p) = &mut self.web.searxng_token_file {
            *p = expand_tilde(p);
        }
        if let Some(p) = &mut self.web.deepseek_search_api_key_file {
            *p = expand_tilde(p);
        }
        if let Some(p) = &mut self.multimodal.asr_api_key_file {
            *p = expand_tilde(p);
        }
    }
}

fn expand_tilde(p: &Path) -> PathBuf {
    let s = p.to_string_lossy();
    if let Some(rest) = s.strip_prefix("~/")
        && let Ok(home) = std::env::var("HOME")
    {
        return PathBuf::from(home).join(rest);
    }
    p.to_path_buf()
}

/// 支持热重载的配置句柄
pub struct ConfigStore {
    path: PathBuf,
    inner: Arc<RwLock<AgentConfig>>,
    _watcher: Option<RecommendedWatcher>,
}

impl ConfigStore {
    pub fn load_and_watch(path: PathBuf) -> Result<Arc<Self>> {
        let initial = AgentConfig::load_from_file(&path)?;
        let inner = Arc::new(RwLock::new(initial));
        let watch_inner = Arc::clone(&inner);
        let watch_path = path.clone();

        // 监听配置文件所在目录（兼容 vim/sed 原子重命名替换）
        let watch_dir = path
            .parent()
            .map(Path::to_path_buf)
            .unwrap_or_else(|| PathBuf::from("."));
        let target_name = path.file_name().map(|n| n.to_os_string());

        let rt = tokio::runtime::Handle::try_current().ok();
        let watcher = notify::recommended_watcher(move |res: notify::Result<Event>| {
            let Ok(event) = res else { return };
            if !matches!(
                event.kind,
                EventKind::Modify(_) | EventKind::Create(_) | EventKind::Any
            ) {
                return;
            }
            let matched = event
                .paths
                .iter()
                .any(|p| p.file_name().map(|n| n.to_os_string()) == target_name);
            if !matched {
                return;
            }
            // 防抖重试：外部编辑器/脚本非原子覆盖写文件瞬间可能短暂为空，延迟 150ms 再读一次
            let loaded = match AgentConfig::load_from_file(&watch_path) {
                Ok(cfg) => Ok(cfg),
                Err(_) => {
                    std::thread::sleep(std::time::Duration::from_millis(150));
                    AgentConfig::load_from_file(&watch_path)
                }
            };
            match loaded {
                Ok(new_cfg) => {
                    if let Some(handle) = &rt {
                        let inner_clone = Arc::clone(&watch_inner);
                        handle.spawn(async move {
                            *inner_clone.write().await = new_cfg;
                            info!("配置文件已热重载生效");
                        });
                    }
                }
                Err(err) => {
                    warn!("配置文件变更但重载失败（保持旧配置运行）: {err:#}");
                }
            }
        });

        let watcher = match watcher {
            Ok(mut w) => {
                if let Err(err) = w.watch(&watch_dir, RecursiveMode::NonRecursive) {
                    warn!("监听配置目录失败（热重载将停用）: {err}");
                    None
                } else {
                    Some(w)
                }
            }
            Err(err) => {
                warn!("初始化配置监听器失败: {err}");
                None
            }
        };

        Ok(Arc::new(Self {
            path,
            inner,
            _watcher: watcher,
        }))
    }

    pub async fn snapshot(&self) -> AgentConfig {
        self.inner.read().await.clone()
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    /// 手动从磁盘重新读取配置文件并替换内存快照
    pub async fn reload_from_disk(&self) -> Result<AgentConfig> {
        let fresh = AgentConfig::load_from_file(&self.path)?;
        *self.inner.write().await = fresh.clone();
        info!("配置文件已从磁盘手动重载生效");
        Ok(fresh)
    }

    /// 运行期在线修改配置并原子写回磁盘（供 Web 调试台实时热调参数）
    pub async fn update_and_persist<F>(&self, mutate: F) -> Result<AgentConfig>
    where
        F: FnOnce(&mut AgentConfig),
    {
        let updated = {
            let mut g = self.inner.write().await;
            mutate(&mut g);
            g.expand_paths();
            g.clone()
        };
        let toml_str = toml::to_string_pretty(&updated).context("序列化配置失败")?;
        let tmp_path = self.path.with_extension("toml.tmp");
        std::fs::write(&tmp_path, toml_str.as_bytes())
            .with_context(|| format!("写入临时配置失败: {}", tmp_path.display()))?;
        std::fs::rename(&tmp_path, &self.path)
            .with_context(|| format!("原子替换配置失败: {}", self.path.display()))?;
        Ok(updated)
    }
}

fn default_true() -> bool {
    true
}
fn default_data_dir() -> PathBuf {
    PathBuf::from("~/.cheshire-harness")
}
fn default_timezone() -> String {
    "+08:00".to_string()
}
fn default_max_tool_steps() -> usize {
    16
}
fn default_max_context_tokens() -> usize {
    480_000
}
fn default_compact_trigger_tokens() -> usize {
    380_000
}
fn default_keep_recent_messages() -> usize {
    24
}
fn default_bootstrap_max_chars() -> usize {
    45_000
}
fn default_bootstrap_files() -> Vec<String> {
    vec![
        "IDENTITY.md".into(),
        "SOUL.md".into(),
        "USER.md".into(),
        "TOOLS.md".into(),
        "AGENTS.md".into(),
    ]
}
fn default_max_tokens() -> u32 {
    8192
}
fn default_llm_timeout_secs() -> u64 {
    300
}
fn default_vision_max_edge() -> u32 {
    1568
}
fn default_vision_jpeg_quality() -> u8 {
    85
}
fn default_bind() -> String {
    "0.0.0.0:24600".to_string()
}
fn default_debounce_ms() -> u64 {
    6000
}
fn default_debounce_max_ms() -> u64 {
    30000
}
fn default_idle_consolidate_secs() -> u64 {
    180
}
fn default_idle_consolidate_min_turns() -> usize {
    4
}
fn default_group_turn_cooldown_secs() -> u64 {
    12
}
fn default_bubble_min_delay_ms() -> u64 {
    350
}
fn default_bubble_max_delay_ms() -> u64 {
    1100
}
fn default_bubble_max_count() -> usize {
    10
}
fn default_hook_timeout_secs() -> u64 {
    15
}
fn default_heartbeat_interval_secs() -> u64 {
    1620
}
fn default_heartbeat_jitter_secs() -> u64 {
    300
}
fn default_wake_session() -> String {
    "console:main".to_string()
}
fn default_dream_hour() -> u32 {
    3
}
fn default_breeze_voice() -> String {
    "default".to_string()
}
fn default_breeze_model() -> String {
    "breeze-tts".to_string()
}
fn default_breeze_format() -> String {
    "wav".to_string()
}
fn default_asr_model() -> String {
    "sensevoice".to_string()
}
fn default_vl4b_model() -> String {
    "vl4b".to_string()
}
fn default_a2a_rate_limit() -> u32 {
    60
}
fn default_a2a_reply_timeout_ms() -> u64 {
    240_000
}
fn default_a2a_max_auto_turns() -> u32 {
    6
}
fn default_dm_policy() -> String {
    "allowlist".to_string()
}
fn default_qqbot_intents() -> u64 {
    1 << 25
}
fn default_group_context_messages() -> usize {
    25
}
fn default_group_context_hours() -> u64 {
    12
}
fn default_mcp_transport() -> String {
    "stdio".to_string()
}
fn default_mcp_timeout_secs() -> u64 {
    60
}
fn default_shell_timeout_secs() -> u64 {
    45
}
fn default_shell_max_output_bytes() -> usize {
    32_768
}
fn default_recall_candidates() -> usize {
    20
}
fn default_recall_top_k() -> usize {
    4
}
fn default_recall_min_query_chars() -> usize {
    4
}
fn default_rerank_model() -> String {
    "rerank.local".to_string()
}
fn default_rerank_min_score() -> f64 {
    -1.0
}
fn default_rerank_timeout_secs() -> u64 {
    8
}
fn default_embedding_model() -> String {
    "kinfra-text-embedding-4b".to_string()
}
fn default_embedding_timeout_secs() -> u64 {
    10
}
fn default_embedding_bg_batch() -> usize {
    16
}
fn default_deepseek_search_model() -> String {
    "deepseek-flash".to_string()
}
fn default_web_timeout_secs() -> u64 {
    20
}
fn default_max_fetch_chars() -> usize {
    12_000
}
fn default_max_attachment_bytes() -> usize {
    50 * 1024 * 1024
}
fn default_browser_cdp_url() -> String {
    "http://127.0.0.1:9222".to_string()
}
fn default_browser_quality() -> u8 {
    75
}
fn default_browser_viewport_width() -> u32 {
    1280
}
fn default_browser_viewport_height() -> u32 {
    800
}
