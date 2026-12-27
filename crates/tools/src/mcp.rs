//! 标准 MCP (Model Context Protocol) JSON-RPC 2.0 客户端：
//! 同时支持 `stdio` 子进程与 `http`（Streamable HTTP）两种传输方式，自动发现工具并挂载到 ToolRegistry。

use crate::registry::{ToolHandler, ToolRegistry};
use anyhow::{Context, Result, anyhow};
use async_trait::async_trait;
use cheshire_core::config::McpServerConfig;
use cheshire_core::{ToolCallContext, ToolDefinition, ToolOutput};
use reqwest::Client;
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::{Child, ChildStdin, ChildStdout, Command};
use tokio::sync::Mutex;
use tracing::{info, warn};

pub struct McpManager {
    clients: Vec<Arc<McpClient>>,
}

impl McpManager {
    /// 启动并连接所有启用的 MCP Server，将其工具自动注册到 ToolRegistry
    pub async fn connect_and_register(
        servers: &[McpServerConfig],
        registry: &ToolRegistry,
        http: Client,
    ) -> Self {
        let mut clients = Vec::new();
        for srv in servers {
            if !srv.enabled {
                continue;
            }
            match McpClient::connect(srv, http.clone()).await {
                Ok(client) => {
                    let client = Arc::new(client);
                    match client.list_tools().await {
                        Ok(tools) => {
                            let count = tools.len();
                            let handlers: Vec<Arc<dyn ToolHandler>> = tools
                                .into_iter()
                                .map(|spec| {
                                    Arc::new(McpToolAdapter {
                                        server_name: srv.name.clone(),
                                        raw_tool_name: spec.name.clone(),
                                        definition: ToolDefinition {
                                            name: format!("mcp__{}__{}", sanitize(&srv.name), sanitize(&spec.name)),
                                            description: format!("[MCP:{}] {}", srv.name, spec.description),
                                            parameters: spec.input_schema,
                                            has_side_effects: true,
                                        },
                                        client: Arc::clone(&client),
                                    }) as Arc<dyn ToolHandler>
                                })
                                .collect();
                            registry.register_many(handlers).await;
                            info!(server = %srv.name, tools = count, "MCP Server 已连接并注册工具");
                            clients.push(client);
                        }
                        Err(err) => {
                            warn!(server = %srv.name, "获取 MCP 工具列表失败: {err:#}");
                        }
                    }
                }
                Err(err) => {
                    warn!(server = %srv.name, "连接 MCP Server 失败（已跳过）: {err:#}");
                }
            }
        }
        Self { clients }
    }

    pub fn connected_count(&self) -> usize {
        self.clients.len()
    }
}

struct McpToolSpec {
    name: String,
    description: String,
    input_schema: Value,
}

enum McpTransport {
    Stdio(Box<Mutex<StdioConn>>),
    Http {
        client: Client,
        url: String,
        headers: BTreeMap<String, String>,
    },
}

struct StdioConn {
    _child: Child,
    stdin: ChildStdin,
    stdout: BufReader<ChildStdout>,
}

pub struct McpClient {
    name: String,
    transport: McpTransport,
    next_id: AtomicU64,
    timeout_secs: u64,
}

impl McpClient {
    async fn connect(cfg: &McpServerConfig, http: Client) -> Result<Self> {
        let transport = match cfg.transport.as_str() {
            "http" | "sse" => {
                let url = cfg
                    .url
                    .clone()
                    .ok_or_else(|| anyhow!("HTTP MCP Server `{}` 缺少 url", cfg.name))?;
                McpTransport::Http {
                    client: http,
                    url,
                    headers: cfg.headers.clone(),
                }
            }
            _ => {
                let cmd_bin = cfg
                    .command
                    .as_deref()
                    .ok_or_else(|| anyhow!("stdio MCP Server `{}` 缺少 command", cfg.name))?;
                let mut cmd = Command::new(cmd_bin);
                cmd.args(&cfg.args)
                    .envs(&cfg.env)
                    .stdin(std::process::Stdio::piped())
                    .stdout(std::process::Stdio::piped())
                    .stderr(std::process::Stdio::null())
                    .kill_on_drop(true);
                let mut child = cmd
                    .spawn()
                    .with_context(|| format!("启动 MCP 子进程失败: {cmd_bin}"))?;
                let stdin = child.stdin.take().ok_or_else(|| anyhow!("无法获取 stdin"))?;
                let stdout = child.stdout.take().ok_or_else(|| anyhow!("无法获取 stdout"))?;
                McpTransport::Stdio(Box::new(Mutex::new(StdioConn {
                    _child: child,
                    stdin,
                    stdout: BufReader::new(stdout),
                })))
            }
        };

        let client = Self {
            name: cfg.name.clone(),
            transport,
            next_id: AtomicU64::new(1),
            timeout_secs: cfg.timeout_secs.clamp(5, 600),
        };

        // 标准 MCP 握手：initialize -> notifications/initialized
        let _ = client
            .rpc_call(
                "initialize",
                json!({
                    "protocolVersion": "2025-03-26",
                    "capabilities": {},
                    "clientInfo": {
                        "name": "cheshire-harness",
                        "version": env!("CARGO_PKG_VERSION")
                    }
                }),
            )
            .await?;
        let _ = client.notify("notifications/initialized", json!({})).await;
        Ok(client)
    }

    async fn list_tools(&self) -> Result<Vec<McpToolSpec>> {
        let res = self.rpc_call("tools/list", json!({})).await?;
        let arr = res
            .get("tools")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
        let mut specs = Vec::new();
        for t in arr {
            let Some(name) = t.get("name").and_then(Value::as_str) else {
                continue;
            };
            let description = t
                .get("description")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string();
            let input_schema = t
                .get("inputSchema")
                .cloned()
                .unwrap_or_else(|| json!({ "type": "object", "properties": {} }));
            specs.push(McpToolSpec {
                name: name.to_string(),
                description,
                input_schema,
            });
        }
        Ok(specs)
    }

    async fn call_tool(&self, tool_name: &str, arguments: Value) -> Result<ToolOutput> {
        let res = self
            .rpc_call(
                "tools/call",
                json!({
                    "name": tool_name,
                    "arguments": arguments
                }),
            )
            .await?;
        let is_error = res.get("isError").and_then(Value::as_bool).unwrap_or(false);
        let mut parts = Vec::new();
        if let Some(arr) = res.get("content").and_then(Value::as_array) {
            for item in arr {
                if let Some(txt) = item.get("text").and_then(Value::as_str) {
                    parts.push(txt.to_string());
                } else {
                    parts.push(item.to_string());
                }
            }
        }
        let body = if parts.is_empty() {
            res.to_string()
        } else {
            parts.join("\n")
        };
        Ok(ToolOutput {
            content: body,
            is_error,
        })
    }

    async fn notify(&self, method: &str, params: Value) -> Result<()> {
        let msg = json!({
            "jsonrpc": "2.0",
            "method": method,
            "params": params
        });
        match &self.transport {
            McpTransport::Stdio(conn) => {
                let mut g = conn.lock().await;
                let line = format!("{}\n", serde_json::to_string(&msg)?);
                g.stdin.write_all(line.as_bytes()).await?;
                g.stdin.flush().await?;
                Ok(())
            }
            McpTransport::Http { client, url, headers } => {
                let mut req = client.post(url).timeout(Duration::from_secs(10)).json(&msg);
                for (k, v) in headers {
                    req = req.header(k, v);
                }
                let _ = req.send().await;
                Ok(())
            }
        }
    }

    async fn rpc_call(&self, method: &str, params: Value) -> Result<Value> {
        let id = self.next_id.fetch_add(1, Ordering::SeqCst);
        let req_json = json!({
            "jsonrpc": "2.0",
            "id": id,
            "method": method,
            "params": params
        });

        let resp_val: Value = match &self.transport {
            McpTransport::Stdio(conn) => {
                let mut g = conn.lock().await;
                let line = format!("{}\n", serde_json::to_string(&req_json)?);
                g.stdin.write_all(line.as_bytes()).await?;
                g.stdin.flush().await?;

                let read_fut = async {
                    let mut buf = String::new();
                    loop {
                        buf.clear();
                        let n = g.stdout.read_line(&mut buf).await?;
                        if n == 0 {
                            return Err(anyhow!("MCP stdio `{}` 提前关闭连接", self.name));
                        }
                        let trimmed = buf.trim();
                        if trimmed.is_empty() {
                            continue;
                        }
                        if let Ok(v) = serde_json::from_str::<Value>(trimmed)
                            && v.get("id").and_then(Value::as_u64) == Some(id)
                        {
                            return Ok(v);
                        }
                    }
                };
                tokio::time::timeout(Duration::from_secs(self.timeout_secs), read_fut)
                    .await
                    .map_err(|_| {
                        anyhow!(
                            "MCP `{}` 调用 `{method}` 超时（>{}s，服务端动作可能仍在后台执行）",
                            self.name,
                            self.timeout_secs
                        )
                    })??
            }
            McpTransport::Http { client, url, headers } => {
                let mut req = client
                    .post(url)
                    .timeout(Duration::from_secs(self.timeout_secs))
                    .header("Accept", "application/json, text/event-stream")
                    .json(&req_json);
                for (k, v) in headers {
                    req = req.header(k, v);
                }
                let resp = req.send().await.map_err(|err| {
                    if err.is_timeout() {
                        anyhow!(
                            "MCP HTTP `{}` 调用 `{method}` 超时（>{}s，服务端动作可能仍在后台执行）",
                            self.name,
                            self.timeout_secs
                        )
                    } else if err.is_connect() {
                        anyhow!(
                            "MCP HTTP `{}` 连接失败（{url}，请检查 MCP 服务是否在线）: {err}",
                            self.name
                        )
                    } else {
                        anyhow!("MCP HTTP `{}` 请求失败: {err}", self.name)
                    }
                })?;
                let status = resp.status();
                let text = resp.text().await.unwrap_or_default();
                if !status.is_success() {
                    return Err(anyhow!("MCP HTTP `{}` 返回 {status}: {text}", self.name));
                }
                if let Ok(v) = serde_json::from_str::<Value>(&text) {
                    v
                } else {
                    // 兼容 Streamable HTTP SSE 包裹格式
                    text.lines()
                        .filter_map(|l| l.strip_prefix("data:").map(str::trim))
                        .filter_map(|d| serde_json::from_str::<Value>(d).ok())
                        .find(|v| v.get("id").is_some())
                        .ok_or_else(|| anyhow!("无法解析 MCP HTTP 响应: {text}"))?
                }
            }
        };

        if let Some(err) = resp_val.get("error") {
            return Err(anyhow!("MCP `{}` 错误: {err}", self.name));
        }
        Ok(resp_val.get("result").cloned().unwrap_or(Value::Null))
    }
}

struct McpToolAdapter {
    server_name: String,
    raw_tool_name: String,
    definition: ToolDefinition,
    client: Arc<McpClient>,
}

#[async_trait]
impl ToolHandler for McpToolAdapter {
    fn definition(&self) -> ToolDefinition {
        self.definition.clone()
    }

    async fn call(&self, args: Value, _ctx: &ToolCallContext) -> ToolOutput {
        match self.client.call_tool(&self.raw_tool_name, args).await {
            Ok(out) => out,
            Err(e) => ToolOutput::err(format!("MCP {}:{} 调用失败: {e}", self.server_name, self.raw_tool_name)),
        }
    }
}

fn sanitize(s: &str) -> String {
    s.chars()
        .map(|c| if c.is_ascii_alphanumeric() || c == '_' { c } else { '_' })
        .collect()
}
