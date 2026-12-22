//! Cheshire Memory：原位兼容 OpenClaw Workspace（SOUL/MEMORY/DREAMS/SKILL.md）与嵌入式 SQLite 记忆引擎。

pub mod indexer;
pub mod store;
pub mod workspace;

pub use indexer::spawn_embedding_indexer;
pub use store::{MigrateReport, SqliteMemoryStore};
pub use workspace::WorkspaceLoader;
