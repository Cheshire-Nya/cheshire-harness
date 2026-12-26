//! Cheshire Channels：100% 兼容 OpenClaw 的 /a2a/v1 协议、原生 QQBot v2 WS/HTTP 通道、
//! 内置实时 Web 调试控制台与外部监控面板遥测服务器。

pub mod a2a;
pub mod browser_api;
pub mod control_api;
pub mod qqbot;
pub mod server;
pub mod web_console;

pub use a2a::A2aState;
pub use qqbot::{QqBotHandle, spawn_qqbot};
pub use server::serve_http;
