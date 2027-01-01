//! 专职多模态工具：
//! - `view_image`：读取本地单张/少量图片（如截图、生图产物）并直通主模型原生视觉输入识别，无需依赖独立批量识图服务。
//! - `vl4b_batch_vision`：仅在批量识图/大量截图 OCR 任务时按需调用 VL4B；当 VL4B 离线且图片数 ≤ 3 时自动回退主模型原生视觉塔。
//! - `breeze_speak`：主动调用 Breeze TTS (:8091) 合成情绪语音并保存音频文件。
//! - `comfy_generate`：调用本地生图服务生成图片。

use crate::registry::ToolHandler;
use async_trait::async_trait;
use cheshire_core::media::{prepare_image_for_vision, synthesize_breeze_tts};
use cheshire_core::{
    AgentConfig, ComputeGuard, ConfigStore, TelemetryHub, ToolCallContext, ToolDefinition,
    ToolOutput, check_sensitive_path,
};
use reqwest::Client;
use serde_json::{Value, json};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;
use tracing::{info, warn};
use uuid::Uuid;

pub fn build_multimodal_tools(
    config: Arc<ConfigStore>,
    http: Client,
    telemetry: Arc<TelemetryHub>,
    compute_guard: Arc<ComputeGuard>,
    include_comfy: bool,
) -> Vec<Arc<dyn ToolHandler>> {
    let mut tools: Vec<Arc<dyn ToolHandler>> = vec![
        Arc::new(ViewImageTool {
            config: Arc::clone(&config),
            http: http.clone(),
        }),
        Arc::new(Vl4bBatchVisionTool {
            config: Arc::clone(&config),
            http: http.clone(),
        }),
        Arc::new(BreezeSpeakTool {
            config: Arc::clone(&config),
            http: http.clone(),
        }),
    ];
    if include_comfy {
        tools.push(Arc::new(ComfyGenerateTool {
            config,
            http,
            telemetry,
            compute_guard,
        }));
    }
    tools
}

fn resolve_image_path(cfg: &AgentConfig, raw: &str) -> PathBuf {
    let trimmed = raw.trim();
    if let Some(rest) = trimmed.strip_prefix("~/")
        && let Ok(home) = std::env::var("HOME")
    {
        return PathBuf::from(home).join(rest);
    }
    let p = Path::new(trimmed);
    if p.is_absolute() {
        p.to_path_buf()
    } else {
        cfg.agent.workspace.join(p)
    }
}

fn guess_image_mime(path: &Path) -> &'static str {
    match path
        .extension()
        .and_then(|e| e.to_str())
        .map(|s| s.to_ascii_lowercase())
        .as_deref()
    {
        Some("png") => "image/png",
        Some("webp") => "image/webp",
        Some("gif") => "image/gif",
        _ => "image/jpeg",
    }
}

fn load_image_as_data_uri(
    cfg: &AgentConfig,
    raw: &str,
    max_edge: u32,
    jpeg_quality: u8,
) -> Result<String, String> {
    let s = raw.trim();
    if s.starts_with("http://") || s.starts_with("https://") || s.starts_with("data:") {
        return Ok(s.to_string());
    }
    let full = resolve_image_path(cfg, s);
    check_sensitive_path(&full, &cfg.security)?;
    let bytes = fs::read(&full).map_err(|e| format!("读取失败 ({}): {e}", full.display()))?;
    let mime = guess_image_mime(&full);
    Ok(prepare_image_for_vision(&bytes, mime, max_edge, jpeg_quality))
}

/// 直通主模型原生视觉输入识图
async fn call_main_llm_vision(
    http: &Client,
    cfg: &AgentConfig,
    data_uris: &[String],
    prompt: &str,
) -> Result<String, String> {
    let url = format!("{}/chat/completions", cfg.llm.base_url.trim_end_matches('/'));
    let mut parts = Vec::with_capacity(data_uris.len() + 1);
    parts.push(json!({ "type": "text", "text": prompt }));
    for uri in data_uris {
        parts.push(json!({
            "type": "image_url",
            "image_url": { "url": uri }
        }));
    }
    let payload = json!({
        "model": cfg.llm.model,
        "messages": [{
            "role": "user",
            "content": parts
        }],
        "reasoning_effort": "low",
        "max_tokens": 2048
    });

    let mut req = http
        .post(&url)
        .timeout(Duration::from_secs(cfg.llm.timeout_secs.min(120)))
        .json(&payload);
    let api_key = cfg.llm.resolved_api_key();
    if !api_key.trim().is_empty() {
        req = req.bearer_auth(api_key.trim());
    }

    let resp = req
        .send()
        .await
        .map_err(|e| format!("请求主模型视觉塔失败 ({e})"))?;
    if !resp.status().is_success() {
        let status = resp.status();
        let err_body = resp.text().await.unwrap_or_default();
        return Err(format!("主模型视觉塔返回 {status}: {}", err_body.trim()));
    }
    let body: Value = resp
        .json()
        .await
        .map_err(|e| format!("解析主模型视觉响应失败 ({e})"))?;
    let msg = &body["choices"][0]["message"];
    let raw_content = msg["content"].as_str().unwrap_or("").trim();
    if !raw_content.is_empty() {
        return Ok(raw_content.to_string());
    }
    // 兜底：若模型把分析全写进 reasoning_content 导致 content 为空，截取末尾摘要避免死循环重试
    if let Some(rc) = msg["reasoning_content"]
        .as_str()
        .or_else(|| msg["reasoning"].as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        let chars: Vec<char> = rc.chars().collect();
        let tail: String = if chars.len() > 600 {
            chars[chars.len() - 600..].iter().collect()
        } else {
            rc.to_string()
        };
        return Ok(format!("[视觉推理摘要] {tail}"));
    }
    Ok("(无文本输出)".to_string())
}

struct ViewImageTool {
    config: Arc<ConfigStore>,
    http: Client,
}

#[async_trait]
impl ToolHandler for ViewImageTool {
    fn definition(&self) -> ToolDefinition {
        ToolDefinition {
            name: "view_image".into(),
            description: "读取本地图片文件（如截图、生图产物，单次 1~4 张）并直通主模型原生视觉输入识别画面内容，无需依赖独立批量识图服务。".into(),
            parameters: json!({
                "type": "object",
                "properties": {
                    "image_path": {
                        "type": "string",
                        "description": "单张本地图片路径（支持相对工作区路径、绝对路径或 URL）"
                    },
                    "image_paths": {
                        "type": "array",
                        "items": { "type": "string" },
                        "description": "多张本地图片路径列表（可选，最多 4 张；与 image_path 二选一）"
                    },
                    "prompt": {
                        "type": "string",
                        "description": "看图关注点（如：正在看什么应用/页面内容/屏幕上的文字细节）"
                    }
                }
            }),
            has_side_effects: false,
        }
    }

    async fn call(&self, args: Value, _ctx: &ToolCallContext) -> ToolOutput {
        let mut raw_paths: Vec<String> = Vec::new();
        if let Some(p) = args.get("image_path").and_then(Value::as_str)
            && !p.trim().is_empty()
        {
            raw_paths.push(p.trim().to_string());
        }
        if let Some(arr) = args.get("image_paths").and_then(Value::as_array) {
            for v in arr.iter().take(4) {
                if let Some(s) = v.as_str()
                    && !s.trim().is_empty()
                {
                    raw_paths.push(s.trim().to_string());
                }
            }
        }
        if raw_paths.is_empty() {
            return ToolOutput::err("缺少参数 image_path 或 image_paths");
        }
        raw_paths.truncate(4);

        let prompt = args
            .get("prompt")
            .and_then(Value::as_str)
            .filter(|s| !s.trim().is_empty())
            .unwrap_or("请仔细观察图片内容，准确描述画面主体、正在使用的应用/页面、可见时间与关键文字细节。");

        let cfg = self.config.snapshot().await;
        let max_edge = cfg.llm.vision_max_edge.max(1024);
        let quality = cfg.llm.vision_jpeg_quality.clamp(60, 95);

        let mut uris = Vec::with_capacity(raw_paths.len());
        for p in &raw_paths {
            match load_image_as_data_uri(&cfg, p, max_edge, quality) {
                Ok(uri) => uris.push(uri),
                Err(e) => return ToolOutput::err(format!("{p}: {e}")),
            }
        }

        match call_main_llm_vision(&self.http, &cfg, &uris, prompt).await {
            Ok(txt) => ToolOutput::ok(txt),
            Err(e) => ToolOutput::err(e),
        }
    }
}

struct Vl4bBatchVisionTool {
    config: Arc<ConfigStore>,
    http: Client,
}

#[async_trait]
impl ToolHandler for Vl4bBatchVisionTool {
    fn definition(&self) -> ToolDefinition {
        ToolDefinition {
            name: "vl4b_batch_vision".into(),
            description: "专用于大批量图片识别/批量截图 OCR 的本地 VL4B 工具（日常单图查看请优先用 view_image 直通主模型原生视觉输入）。".into(),
            parameters: json!({
                "type": "object",
                "properties": {
                    "image_paths": {
                        "type": "array",
                        "items": { "type": "string" },
                        "description": "待批量识别的本地图片路径或 URL 列表（单次最多 20 张）"
                    },
                    "prompt": {
                        "type": "string",
                        "description": "对每张图片的识别或提取要求（如 OCR 提取文字/判断画面内容）"
                    }
                },
                "required": ["image_paths", "prompt"]
            }),
            has_side_effects: false,
        }
    }

    async fn call(&self, args: Value, _ctx: &ToolCallContext) -> ToolOutput {
        let cfg = self.config.snapshot().await;
        let Some(paths) = args.get("image_paths").and_then(Value::as_array) else {
            return ToolOutput::err("缺少参数 image_paths");
        };
        let prompt = args
            .get("prompt")
            .and_then(Value::as_str)
            .unwrap_or("请准确描述图片内容并提取图中文字。");
        let vl4b_url = cfg.multimodal.vl4b_url.as_deref().filter(|s| !s.is_empty());
        let allow_qwen_fallback = paths.len() <= 3;

        let mut results = Vec::new();
        for item in paths.iter().take(20) {
            let Some(p_str) = item.as_str() else { continue };
            let data_uri = match load_image_as_data_uri(&cfg, p_str, 1280, 82) {
                Ok(uri) => uri,
                Err(e) => {
                    results.push(format!("- {p_str}: {e}"));
                    continue;
                }
            };

            let vl4b_err = if let Some(url) = vl4b_url {
                let payload = json!({
                    "model": cfg.multimodal.vl4b_model,
                    "messages": [{
                        "role": "user",
                        "content": [
                            { "type": "text", "text": prompt },
                            { "type": "image_url", "image_url": { "url": data_uri.clone() } }
                        ]
                    }],
                    "max_tokens": 1024
                });

                let mut vreq = self
                    .http
                    .post(url)
                    .timeout(Duration::from_secs(180))
                    .json(&payload);
                let vl4b_key = {
                    let k = cfg.multimodal.resolved_vl4b_api_key();
                    if k.is_empty() {
                        cfg.llm.resolved_api_key()
                    } else {
                        k
                    }
                };
                if !vl4b_key.trim().is_empty() {
                    vreq = vreq.bearer_auth(vl4b_key.trim());
                }
                match vreq.send().await
                {
                    Ok(resp) if resp.status().is_success() => {
                        let body: Value = resp.json().await.unwrap_or(Value::Null);
                        let txt = body["choices"][0]["message"]["content"]
                            .as_str()
                            .unwrap_or("(无文本输出)");
                        results.push(format!("- {p_str}: {}", txt.trim()));
                        continue;
                    }
                    Ok(resp) => format!("VL4B 返回状态 {}", resp.status()),
                    Err(e) => format!("请求 VL4B 失败 ({e})"),
                }
            } else {
                "未配置 multimodal.vl4b_url".to_string()
            };

            if allow_qwen_fallback {
                warn!(
                    path = %p_str,
                    reason = %vl4b_err,
                    "VL4B 不可用且为少量图片，自动回退主模型原生视觉塔"
                );
                let hi_uri = load_image_as_data_uri(
                    &cfg,
                    p_str,
                    cfg.llm.vision_max_edge.max(1024),
                    cfg.llm.vision_jpeg_quality.clamp(60, 95),
                )
                .unwrap_or(data_uri);
                match call_main_llm_vision(&self.http, &cfg, &[hi_uri], prompt).await {
                    Ok(txt) => results.push(format!("- {p_str} [主模型原生视觉]: {txt}")),
                    Err(e2) => results.push(format!(
                        "- {p_str}: {vl4b_err}；回退主模型视觉亦失败 ({e2})"
                    )),
                }
            } else {
                results.push(format!("- {p_str}: {vl4b_err}"));
            }
        }
        ToolOutput::ok(results.join("\n"))
    }
}

struct BreezeSpeakTool {
    config: Arc<ConfigStore>,
    http: Client,
}

#[async_trait]
impl ToolHandler for BreezeSpeakTool {
    fn definition(&self) -> ToolDefinition {
        ToolDefinition {
            name: "breeze_speak".into(),
            description: "调用本地 Breeze TTS 生成并仅保存情绪语音音频文件到工作区（不会自动发给用户）。当前会话发语音请直接在回复正文中输出 <voice instruct=\"语气\">台词</voice>，不要先调用本工具；若确需发送已生成文件，请使用 send_message(audio_path=...) 投递。".into(),
            parameters: json!({
                "type": "object",
                "properties": {
                    "text": { "type": "string", "description": "要朗读的台词" },
                    "instruct": { "type": "string", "description": "语气与情绪指令（如 低沉耳语/温柔慢速/开心轻快）" },
                    "voice": { "type": "string", "description": "可选音色覆盖（默认使用配置的 breeze_voice）" }
                },
                "required": ["text"]
            }),
            has_side_effects: true,
        }
    }

    async fn call(&self, args: Value, _ctx: &ToolCallContext) -> ToolOutput {
        let Some(text) = args.get("text").and_then(Value::as_str) else {
            return ToolOutput::err("缺少参数 text");
        };
        let instruct = args.get("instruct").and_then(Value::as_str);
        let voice = args.get("voice").and_then(Value::as_str);
        let cfg = self.config.snapshot().await;
        match synthesize_breeze_tts(&self.http, &cfg.multimodal, text, instruct, voice).await {
            Ok((bytes, mime)) => {
                let out_dir = cfg.agent.workspace.join("outputs").join("tts");
                let _ = fs::create_dir_all(&out_dir);
                let ext = if mime.contains("ogg") { "ogg" } else if mime.contains("mpeg") { "mp3" } else { "wav" };
                let file = out_dir.join(format!("breeze-{}.{ext}", Uuid::new_v4()));
                match fs::write(&file, &bytes) {
                    Ok(_) => ToolOutput::ok(format!(
                        "语音已生成: {} ({} 字节, {mime})。提示：本工具仅保存到本地，尚未发送给用户；当前会话请直接输出 <voice instruct=\"...\">台词</voice>，跨会话或投递此文件请调用 send_message(audio_path=\"{}\")，切勿输出 <span audio=...> 或 <audio> 原始标签。",
                        file.display(),
                        bytes.len(),
                        file.display()
                    )),
                    Err(e) => ToolOutput::err(format!("保存音频失败: {e}")),
                }
            }
            Err(e) => ToolOutput::err(format!("Breeze TTS 合成失败: {e}")),
        }
    }
}

struct ComfyGenerateTool {
    config: Arc<ConfigStore>,
    http: Client,
    telemetry: Arc<TelemetryHub>,
    compute_guard: Arc<ComputeGuard>,
}

#[async_trait]
impl ToolHandler for ComfyGenerateTool {
    fn definition(&self) -> ToolDefinition {
        ToolDefinition {
            name: "comfy_generate".into(),
            description: "调用本地 ComfyUI 或自定义生图 API 生成图片（启用 ComputeGuard 时，非主人调用受算力感知动态限流调度）。".into(),
            parameters: json!({
                "type": "object",
                "properties": {
                    "prompt": { "type": "string", "description": "正向提示词" },
                    "negative_prompt": { "type": "string", "description": "反向提示词（可选）" },
                    "width": { "type": "integer" },
                    "height": { "type": "integer" }
                },
                "required": ["prompt"]
            }),
            has_side_effects: true,
        }
    }

    async fn call(&self, args: Value, ctx: &ToolCallContext) -> ToolOutput {
        let cfg = self.config.snapshot().await;
        if !ctx.is_owner {
            match self
                .compute_guard
                .check_and_consume(
                    ctx.actor_role,
                    &ctx.sender_id,
                    &self.http,
                    &self.telemetry,
                    &cfg.security.compute_guard,
                )
                .await
            {
                Ok(note) => {
                    info!(
                        sender = %ctx.sender_id,
                        role = %ctx.actor_role.as_str(),
                        quota = %note,
                        "非主人 comfy_generate 通过算力感知限流检查"
                    );
                }
                Err(reason) => return ToolOutput::err(reason),
            }
        }
        let Some(base) = cfg.multimodal.comfy_url.as_deref().filter(|s| !s.is_empty()) else {
            return ToolOutput::err("未配置 multimodal.comfy_url");
        };
        let url = format!("{}/generate", base.trim_end_matches('/'));
        match self
            .http
            .post(&url)
            .timeout(Duration::from_secs(180))
            .json(&args)
            .send()
            .await
        {
            Ok(resp) => {
                let status = resp.status();
                let body = resp.text().await.unwrap_or_default();
                if status.is_success() {
                    ToolOutput::ok(body)
                } else {
                    ToolOutput::err(format!("生图接口返回 {status}: {body}"))
                }
            }
            Err(e) => ToolOutput::err(format!("请求生图接口失败: {e}")),
        }
    }
}
