//! Cheshire Companion：外置状态机生命周期 Hook 宿主、静音心跳与做梦 Git 快照、
//! 自然短气泡 + 情绪语音 + 表情包/生图标签解析、空闲异步记账提炼、双 Agent 防抢话协调器与 Per-Session Actor。

pub mod actor;
pub mod coordinator;
pub mod heartbeat;
pub mod hooks;
pub mod idle;
pub mod pacer;

pub use actor::{CompanionRuntime, OutboundSink, SessionHandle, TurnDelivery};
pub use coordinator::TurnCoordinator;
pub use heartbeat::{spawn_background_schedulers, trigger_heartbeat_once};
pub use hooks::{HookRunner, WakeDecision};
pub use idle::IdleConsolidator;
pub use pacer::{
    ImageSegment, ParsedReply, VoiceSegment, is_standalone_silent_token, parse_reply_and_split,
    parse_reply_and_split_with_mode,
};
