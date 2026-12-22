//! Cheshire Tools：确定性工具注册表、内置工作区/Shell/技能/记忆/A2A 工具、
//! VL4B 专职批量识图 / Breeze / ComfyUI 多模态工具，以及标准 MCP Client（stdio & HTTP）。

pub mod admin;
pub mod async_jobs;
pub mod builtin;
pub mod inspect;
pub mod mcp;
pub mod multimodal;
pub mod outbound;
pub mod registry;
pub mod scheduler;
pub mod web;

pub use async_jobs::{BackgroundJob, BackgroundJobCompletion, JobManager};
pub use mcp::McpManager;
pub use registry::{ToolHandler, ToolRegistry};
