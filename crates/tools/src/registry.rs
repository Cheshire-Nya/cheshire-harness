//! 确定性排序的 ToolRegistry（保证发往 Radiance 的 tools JSON 顺序永不漂移）。

use async_trait::async_trait;
use cheshire_core::{
    ConfigStore, ToolCallContext, ToolDefinition, ToolExecutor, ToolOutput,
};
use serde_json::Value;
use std::collections::BTreeMap;
use std::sync::Arc;
use tokio::sync::RwLock;

#[async_trait]
pub trait ToolHandler: Send + Sync {
    fn definition(&self) -> ToolDefinition;
    async fn call(&self, args: Value, ctx: &ToolCallContext) -> ToolOutput;
}

pub struct ToolRegistry {
    config: Arc<ConfigStore>,
    handlers: RwLock<BTreeMap<String, Arc<dyn ToolHandler>>>,
}

impl ToolRegistry {
    pub fn new(config: Arc<ConfigStore>) -> Arc<Self> {
        Arc::new(Self {
            config,
            handlers: RwLock::new(BTreeMap::new()),
        })
    }

    pub async fn register(&self, handler: Arc<dyn ToolHandler>) {
        let name = handler.definition().name.clone();
        self.handlers.write().await.insert(name, handler);
    }

    pub async fn register_many(&self, handlers: Vec<Arc<dyn ToolHandler>>) {
        let mut map = self.handlers.write().await;
        for h in handlers {
            map.insert(h.definition().name.clone(), h);
        }
    }
}

#[async_trait]
impl ToolExecutor for ToolRegistry {
    async fn list_definitions(&self) -> Vec<ToolDefinition> {
        let cfg = self.config.snapshot().await;
        let denied = &cfg.tools.deny;
        let map = self.handlers.read().await;
        // BTreeMap 天然按工具名字典序输出，保证 KV Cache 字节稳定
        map.values()
            .map(|h| h.definition())
            .filter(|def| !denied.iter().any(|d| d == &def.name))
            .filter(|def| cfg.tools.shell_enabled || def.name != "exec_shell")
            .collect()
    }

    async fn list_all_definitions(&self) -> Vec<ToolDefinition> {
        let map = self.handlers.read().await;
        map.values().map(|h| h.definition()).collect()
    }

    async fn has_side_effects(&self, name: &str) -> bool {
        self.handlers
            .read()
            .await
            .get(name)
            .map(|h| h.definition().has_side_effects)
            .unwrap_or(true)
    }

    async fn execute(&self, name: &str, arguments: Value, ctx: &ToolCallContext) -> ToolOutput {
        let cfg = self.config.snapshot().await;
        if cfg.tools.deny.iter().any(|d| d == name) {
            return ToolOutput::err(format!("工具 `{name}` 已被配置禁用"));
        }
        if name == "exec_shell" && !cfg.tools.shell_enabled {
            return ToolOutput::err("工具 `exec_shell` 未启用");
        }
        let handler = self.handlers.read().await.get(name).cloned();
        match handler {
            Some(h) => h.call(arguments, ctx).await,
            None => ToolOutput::err(format!("未找到工具 `{name}`")),
        }
    }
}
