//! OpenAI 兼容流式 SSE 客户端（对接本地/局域网模型路由网关，支持思考流、增量 tool_calls 与优雅中断）。

use crate::config::LlmSection;
use crate::types::{ToolCall, ToolDefinition};
use anyhow::{Context, Result, anyhow};
use futures_util::StreamExt;
use reqwest::Client;
use serde_json::Value;
use std::collections::BTreeMap;
use std::time::{Duration, Instant};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use tracing::warn;

#[derive(Debug, Clone)]
pub enum LlmStreamEvent {
    ThinkingDelta(String),
    ContentDelta(String),
}

#[derive(Debug, Clone, Default)]
pub struct LlmUsage {
    pub prompt_tokens: usize,
    pub completion_tokens: usize,
    pub cached_tokens: usize,
}

#[derive(Debug, Clone)]
pub struct LlmResponse {
    pub content: String,
    pub reasoning_content: Option<String>,
    pub tool_calls: Vec<ToolCall>,
    pub usage: LlmUsage,
    pub ttft_ms: u64,
    pub interrupted: bool,
    pub finish_reason: Option<String>,
}

#[derive(Clone)]
pub struct LlmClient {
    http: Client,
}

impl LlmClient {
    pub fn new() -> Result<Self> {
        let http = Client::builder()
            .connect_timeout(Duration::from_secs(15))
            .pool_idle_timeout(Duration::from_secs(90))
            .build()
            .context("构建 HTTP 客户端失败")?;
        Ok(Self { http })
    }

    pub fn http(&self) -> &Client {
        &self.http
    }

    /// 发起一次流式 Chat Completion 请求；若配置了 fallback 且主节点在首字前失败，则自动回退。
    pub async fn stream_chat(
        &self,
        cfg: &LlmSection,
        messages: Vec<Value>,
        tools: &[ToolDefinition],
        cancel: CancellationToken,
        event_tx: Option<mpsc::UnboundedSender<LlmStreamEvent>>,
    ) -> Result<LlmResponse> {
        let primary_key = cfg.resolved_api_key();
        match self
            .stream_single(
                &cfg.base_url,
                &primary_key,
                &cfg.model,
                cfg,
                &messages,
                tools,
                cancel.clone(),
                event_tx.clone(),
            )
            .await
        {
            Ok(resp) => Ok(resp),
            Err(primary_err) => {
                if cancel.is_cancelled() {
                    return Ok(LlmResponse {
                        content: String::new(),
                        reasoning_content: None,
                        tool_calls: Vec::new(),
                        usage: LlmUsage::default(),
                        ttft_ms: 0,
                        interrupted: true,
                        finish_reason: Some("cancelled".into()),
                    });
                }
                if let (Some(fb_url), Some(fb_model)) =
                    (&cfg.fallback_base_url, &cfg.fallback_model)
                {
                    warn!("主 LLM 端点失败（{primary_err:#}），回退至 {fb_url} ({fb_model})");
                    let fb_key = cfg.fallback_api_key.as_deref().unwrap_or("");
                    return self
                        .stream_single(
                            fb_url,
                            fb_key,
                            fb_model,
                            cfg,
                            &messages,
                            tools,
                            cancel,
                            event_tx,
                        )
                        .await;
                }
                Err(primary_err)
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn stream_single(
        &self,
        base_url: &str,
        api_key: &str,
        model: &str,
        cfg: &LlmSection,
        messages: &[Value],
        tools: &[ToolDefinition],
        cancel: CancellationToken,
        event_tx: Option<mpsc::UnboundedSender<LlmStreamEvent>>,
    ) -> Result<LlmResponse> {
        let endpoint = format!("{}/chat/completions", base_url.trim_end_matches('/'));
        let mut body = serde_json::Map::new();
        body.insert("model".into(), Value::String(model.to_string()));
        body.insert("messages".into(), Value::Array(messages.to_vec()));
        body.insert("stream".into(), Value::Bool(true));
        body.insert(
            "stream_options".into(),
            serde_json::json!({ "include_usage": true }),
        );
        body.insert("max_tokens".into(), Value::Number(cfg.max_tokens.into()));
        if let Some(temp) = cfg.temperature
            && let Some(num) = serde_json::Number::from_f64(temp as f64)
        {
            body.insert("temperature".into(), Value::Number(num));
        }

        if !tools.is_empty() {
            // 工具按名称确定性排序，确保发往 Radiance 的 JSON 字节流稳定、不打碎 KV Cache
            let mut sorted: Vec<&ToolDefinition> = tools.iter().collect();
            sorted.sort_by(|a, b| a.name.cmp(&b.name));
            let tool_json: Vec<Value> = sorted.into_iter().map(ToolDefinition::to_openai_json).collect();
            body.insert("tools".into(), Value::Array(tool_json));
            body.insert("tool_choice".into(), Value::String("auto".into()));
        }

        for (k, v) in &cfg.extra_body {
            body.insert(k.clone(), v.clone());
        }

        let start = Instant::now();
        let mut req = self
            .http
            .post(&endpoint)
            .timeout(Duration::from_secs(cfg.timeout_secs))
            .header("Accept", "text/event-stream")
            .json(&Value::Object(body));
        if !api_key.trim().is_empty() {
            req = req.bearer_auth(api_key.trim());
        }

        let resp = tokio::select! {
            _ = cancel.cancelled() => {
                return Ok(LlmResponse {
                    content: String::new(),
                    reasoning_content: None,
                    tool_calls: Vec::new(),
                    usage: LlmUsage::default(),
                    ttft_ms: 0,
                    interrupted: true,
                    finish_reason: Some("cancelled".into()),
                });
            }
            res = req.send() => res.with_context(|| format!("连接 LLM 端点失败: {endpoint}"))?,
        };

        let status = resp.status();
        if !status.is_success() {
            let err_body = resp.text().await.unwrap_or_default();
            return Err(anyhow!("LLM 端点 {endpoint} 返回 {status}: {err_body}"));
        }

        let mut content = String::new();
        let mut reasoning = String::new();
        let mut tool_acc: BTreeMap<usize, PartialToolCall> = BTreeMap::new();
        let mut usage = LlmUsage::default();
        let mut ttft_ms: Option<u64> = None;
        let mut finish_reason: Option<String> = None;
        let mut interrupted = false;

        let mut stream = resp.bytes_stream();
        let mut line_buf = String::new();

        loop {
            let chunk_opt = tokio::select! {
                biased;
                _ = cancel.cancelled() => {
                    interrupted = true;
                    break;
                }
                item = stream.next() => item,
            };

            let Some(chunk_res) = chunk_opt else {
                break;
            };
            let bytes = chunk_res.context("读取 LLM SSE 数据块失败")?;
            let chunk_str = String::from_utf8_lossy(&bytes);
            line_buf.push_str(&chunk_str);

            while let Some(pos) = line_buf.find('\n') {
                let raw_line = line_buf[..pos].trim_end_matches('\r').to_string();
                line_buf.drain(..=pos);
                if raw_line.is_empty() || raw_line.starts_with(':') {
                    continue;
                }
                let Some(data) = raw_line
                    .strip_prefix("data:")
                    .map(str::trim)
                else {
                    continue;
                };
                if data == "[DONE]" {
                    continue;
                }
                let Ok(val) = serde_json::from_str::<Value>(data) else {
                    continue;
                };
                if let Some(u) = val.get("usage").and_then(Value::as_object) {
                    if let Some(pt) = u.get("prompt_tokens").and_then(Value::as_u64) {
                        usage.prompt_tokens = pt as usize;
                    }
                    if let Some(ct) = u.get("completion_tokens").and_then(Value::as_u64) {
                        usage.completion_tokens = ct as usize;
                    }
                    if let Some(cached) = u
                        .get("prompt_tokens_details")
                        .and_then(|d| d.get("cached_tokens"))
                        .and_then(Value::as_u64)
                        .or_else(|| u.get("cache_read_input_tokens").and_then(Value::as_u64))
                    {
                        usage.cached_tokens = cached as usize;
                    }
                }

                let Some(choice) = val
                    .get("choices")
                    .and_then(Value::as_array)
                    .and_then(|a| a.first())
                else {
                    continue;
                };
                if let Some(fr) = choice.get("finish_reason").and_then(Value::as_str) {
                    finish_reason = Some(fr.to_string());
                }
                let Some(delta) = choice.get("delta") else {
                    continue;
                };

                // 兼容 reasoning_content 与 reasoning 两种思考字段
                if let Some(r_delta) = delta
                    .get("reasoning_content")
                    .or_else(|| delta.get("reasoning"))
                    .and_then(Value::as_str)
                    && !r_delta.is_empty()
                {
                    if ttft_ms.is_none() {
                        ttft_ms = Some(start.elapsed().as_millis() as u64);
                    }
                    reasoning.push_str(r_delta);
                    if let Some(tx) = &event_tx {
                        let _ = tx.send(LlmStreamEvent::ThinkingDelta(r_delta.to_string()));
                    }
                }

                if let Some(c_delta) = delta.get("content").and_then(Value::as_str)
                    && !c_delta.is_empty()
                {
                    if ttft_ms.is_none() {
                        ttft_ms = Some(start.elapsed().as_millis() as u64);
                    }
                    content.push_str(c_delta);
                    if let Some(tx) = &event_tx {
                        let _ = tx.send(LlmStreamEvent::ContentDelta(c_delta.to_string()));
                    }
                }

                if let Some(tc_arr) = delta.get("tool_calls").and_then(Value::as_array) {
                    if ttft_ms.is_none() {
                        ttft_ms = Some(start.elapsed().as_millis() as u64);
                    }
                    for tc in tc_arr {
                        let idx = tc.get("index").and_then(Value::as_u64).unwrap_or(0) as usize;
                        let entry = tool_acc.entry(idx).or_default();
                        if let Some(id) = tc.get("id").and_then(Value::as_str)
                            && !id.is_empty()
                        {
                            entry.id = id.to_string();
                        }
                        if let Some(func) = tc.get("function") {
                            if let Some(name) = func.get("name").and_then(Value::as_str)
                                && !name.is_empty()
                            {
                                entry.name.push_str(name);
                            }
                            if let Some(args) = func.get("arguments").and_then(Value::as_str) {
                                entry.arguments.push_str(args);
                            }
                        }
                    }
                }
            }
        }

        let tool_calls: Vec<ToolCall> = tool_acc
            .into_iter()
            .filter(|(_, p)| !p.name.trim().is_empty())
            .map(|(idx, p)| ToolCall {
                id: if p.id.is_empty() {
                    format!("call_{idx}")
                } else {
                    p.id
                },
                name: p.name.trim().to_string(),
                arguments: if p.arguments.trim().is_empty() {
                    "{}".to_string()
                } else {
                    p.arguments
                },
            })
            .collect();

        Ok(LlmResponse {
            content,
            reasoning_content: if reasoning.is_empty() {
                None
            } else {
                Some(reasoning)
            },
            tool_calls,
            usage,
            ttft_ms: ttft_ms.unwrap_or_else(|| start.elapsed().as_millis() as u64),
            interrupted,
            finish_reason,
        })
    }
}

#[derive(Default)]
struct PartialToolCall {
    id: String,
    name: String,
    arguments: String,
}
