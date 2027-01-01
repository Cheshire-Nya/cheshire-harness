//! 联网搜索与三级阶梯网页抓取工具：
//! - `web_search`：主源走自建鉴权 SearXNG（聚合中英文引擎），异常或无结果时自动降级到
//!   DeepSeek 官方 Responses API 服务端真搜索（`deepseek_web_search`）。
//! - `web_fetch`：三级阶梯自动升级：
//!   1) Rust 原生 HTTP + HTML 正文提取（快速低延迟，自动剥离脚本/样式/导航）
//!   2) 遇 SPA 空白壳或反爬 403/429 时，公开页面降级 `r.jina.ai` 阅读器
//!   3) 终极兜底：按需拉起本地真实无头 Chromium 浏览器（`browser_fetch_cmd`，闲时 0 内存）

use crate::registry::ToolHandler;
use async_trait::async_trait;
use cheshire_core::{
    AgentConfig, ConfigStore, ToolCallContext, ToolDefinition, ToolOutput, frame_untrusted,
};
use reqwest::Client;
use serde_json::{Value, json};
use std::sync::Arc;
use std::time::Duration;
use tokio::process::Command;
use tracing::warn;

const CHROME_UA: &str = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/134.0.0.0 Safari/537.36";
const MAX_HTTP_BYTES: usize = 2 * 1024 * 1024;

pub fn build_web_tools(config: Arc<ConfigStore>, http: Client) -> Vec<Arc<dyn ToolHandler>> {
    vec![
        Arc::new(WebSearchTool {
            config: Arc::clone(&config),
            http: http.clone(),
        }),
        Arc::new(WebFetchTool { config, http }),
    ]
}

struct WebSearchTool {
    config: Arc<ConfigStore>,
    http: Client,
}

#[async_trait]
impl ToolHandler for WebSearchTool {
    fn definition(&self) -> ToolDefinition {
        ToolDefinition {
            name: "web_search".into(),
            description: "联网搜索实时资讯、百科常识、网络热梗、食物/饮品做法与口感、游戏/番剧/歌曲/作品、地点店铺、商品参数、天气新闻与技术文档（约 1~2 秒返回，默认自建 SearXNG 聚合，失败自动降级 DeepSeek 联网搜索）。当你对用户提到的外部事物、新词、事实细节有一点拿不准或可能过时时，请先主动静默调用本工具确认，切勿凭印象瞎猜或硬编。".into(),
            parameters: json!({
                "type": "object",
                "properties": {
                    "query": {
                        "type": "string",
                        "description": "搜索关键词或问题"
                    },
                    "count": {
                        "type": "integer",
                        "description": "返回条数（默认 6，最多 12）"
                    },
                    "categories": {
                        "type": "string",
                        "description": "可选分类：general / news / it / science（默认 general）"
                    },
                    "time_range": {
                        "type": "string",
                        "description": "可选时间范围：day / week / month / year"
                    },
                    "provider": {
                        "type": "string",
                        "description": "可选引擎选择：auto（默认，SearXNG 优先自动降级 DeepSeek）/ searxng / deepseek"
                    }
                },
                "required": ["query"]
            }),
            has_side_effects: false,
        }
    }

    async fn call(&self, args: Value, _ctx: &ToolCallContext) -> ToolOutput {
        let cfg = self.config.snapshot().await;
        if !cfg.web.enabled {
            return ToolOutput::err("web 工具已在配置中禁用");
        }
        let Some(query) = args.get("query").and_then(Value::as_str).map(str::trim).filter(|s| !s.is_empty()) else {
            return ToolOutput::err("缺少搜索词 query");
        };
        let count = args
            .get("count")
            .and_then(Value::as_u64)
            .map(|n| n.clamp(1, 12) as usize)
            .unwrap_or(6);
        let categories = args
            .get("categories")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty());
        let time_range = args
            .get("time_range")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty());
        let provider = args
            .get("provider")
            .and_then(Value::as_str)
            .unwrap_or("auto");

        let mut errs: Vec<String> = Vec::new();

        // 1. 主源：自建鉴权 SearXNG
        if provider != "deepseek"
            && let Some(base) = cfg.web.searxng_url.as_deref().filter(|s| !s.trim().is_empty())
        {
            match search_searxng(&self.http, &cfg, base, query, count, categories, time_range).await {
                Ok(out) => return ToolOutput::ok(frame_untrusted("web_search:searxng", &out, &cfg.security)),
                Err(e) => {
                    warn!(query = %query, err = %e, "SearXNG 搜索失败，准备降级 DeepSeek 联网搜索");
                    errs.push(format!("SearXNG: {e}"));
                }
            }
        }

        // 2. 兜底源：DeepSeek 官方 Responses API（deepseek_web_search）
        if provider != "searxng"
            && let Some(ds_url) = cfg
                .web
                .deepseek_search_url
                .as_deref()
                .filter(|s| !s.trim().is_empty())
        {
            match search_deepseek_responses(&self.http, &cfg, ds_url, query).await {
                Ok(out) => return ToolOutput::ok(frame_untrusted("web_search:deepseek", &out, &cfg.security)),
                Err(e) => {
                    warn!(query = %query, err = %e, "DeepSeek 联网搜索兜底亦失败");
                    errs.push(format!("DeepSeek: {e}"));
                }
            }
        }

        if errs.is_empty() {
            ToolOutput::err("未配置 web.searxng_url 或 web.deepseek_search_url")
        } else {
            ToolOutput::err(format!("联网搜索失败：{}", errs.join("；")))
        }
    }
}

async fn search_searxng(
    http: &Client,
    cfg: &AgentConfig,
    base: &str,
    query: &str,
    count: usize,
    categories: Option<&str>,
    time_range: Option<&str>,
) -> Result<String, String> {
    let url = format!("{}/search", base.trim_end_matches('/'));
    let mut params: Vec<(&str, &str)> = vec![
        ("q", query),
        ("format", "json"),
        ("language", "zh-CN"),
    ];
    if let Some(c) = categories {
        params.push(("categories", c));
    }
    if let Some(tr) = time_range {
        params.push(("time_range", tr));
    }

    let mut req = http
        .get(&url)
        .query(&params)
        .header("User-Agent", CHROME_UA)
        .timeout(Duration::from_secs(cfg.web.timeout_secs.clamp(8, 30)));
    let token = cfg.web.resolved_searxng_token();
    if !token.is_empty() {
        req = req
            .bearer_auth(&token)
            .header("X-Auth-Token", &token);
    }

    let resp = req
        .send()
        .await
        .map_err(|e| format!("请求异常 ({e})"))?;
    if !resp.status().is_success() {
        return Err(format!("HTTP {}", resp.status()));
    }
    let body: Value = resp
        .json()
        .await
        .map_err(|e| format!("JSON 解析失败 ({e})"))?;
    let Some(items) = body.get("results").and_then(Value::as_array) else {
        return Err("返回缺少 results 数组".to_string());
    };
    if items.is_empty() {
        return Err("无搜索结果".to_string());
    }

    let mut lines = vec![format!(
        "【SearXNG 联网搜索】查询：「{query}」（共 {} 条，展示前 {} 条）",
        items.len(),
        items.len().min(count)
    )];
    for (idx, it) in items.iter().take(count).enumerate() {
        let title = it.get("title").and_then(Value::as_str).unwrap_or("(无标题)").trim();
        let link = it.get("url").and_then(Value::as_str).unwrap_or("").trim();
        let snippet = it
            .get("content")
            .and_then(Value::as_str)
            .unwrap_or("")
            .replace('\n', " ");
        let snippet_trimmed: String = snippet.trim().chars().take(240).collect();
        let engine = it.get("engine").and_then(Value::as_str).unwrap_or("unknown");
        let published = it
            .get("publishedDate")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .map(|d| format!(" | 时间: {d}"))
            .unwrap_or_default();
        lines.push(format!(
            "\n[{}] {} (来源: {}{})\nURL: {}\n摘要: {}",
            idx + 1,
            title,
            engine,
            published,
            link,
            snippet_trimmed
        ));
    }
    Ok(lines.join("\n"))
}

async fn search_deepseek_responses(
    http: &Client,
    cfg: &AgentConfig,
    url: &str,
    query: &str,
) -> Result<String, String> {
    let api_key = cfg.web.resolved_deepseek_search_key();
    if api_key.is_empty() {
        return Err("未配置 deepseek_search_api_key / deepseek_search_api_key_file".to_string());
    }
    let payload = json!({
        "model": cfg.web.deepseek_search_model,
        "input": format!("请使用联网搜索查询以下内容，简明给出最新准确信息、关键数据与来源链接：\n{query}"),
        "tools": [{ "type": "deepseek_web_search" }]
    });
    let resp = http
        .post(url)
        .bearer_auth(&api_key)
        .timeout(Duration::from_secs(cfg.web.timeout_secs.max(35)))
        .json(&payload)
        .send()
        .await
        .map_err(|e| format!("请求异常 ({e})"))?;
    if !resp.status().is_success() {
        let st = resp.status();
        let err_txt = resp.text().await.unwrap_or_default();
        return Err(format!("HTTP {st}: {}", err_txt.chars().take(200).collect::<String>()));
    }
    let body: Value = resp
        .json()
        .await
        .map_err(|e| format!("响应解析失败 ({e})"))?;
    let outputs = body.get("output").and_then(Value::as_array).cloned().unwrap_or_default();
    let search_calls = outputs
        .iter()
        .filter(|it| it.get("type").and_then(Value::as_str) == Some("web_search_call"))
        .count();

    let mut text_parts = Vec::new();
    for it in &outputs {
        if it.get("type").and_then(Value::as_str) == Some("message")
            && let Some(contents) = it.get("content").and_then(Value::as_array)
        {
            for c in contents {
                if c.get("type").and_then(Value::as_str) == Some("output_text")
                    && let Some(t) = c.get("text").and_then(Value::as_str)
                {
                    text_parts.push(t.trim().to_string());
                }
            }
        }
    }
    let merged = text_parts.join("\n").trim().to_string();
    if merged.is_empty() {
        return Err("DeepSeek 未返回正文".to_string());
    }
    Ok(format!(
        "【DeepSeek 服务端联网搜索兜底】（触发 {search_calls} 轮真搜索）\n{merged}"
    ))
}

struct WebFetchTool {
    config: Arc<ConfigStore>,
    http: Client,
}

#[async_trait]
impl ToolHandler for WebFetchTool {
    fn definition(&self) -> ToolDefinition {
        ToolDefinition {
            name: "web_fetch".into(),
            description: "读取指定网页的正文内容。默认自动三级升级：先原生 HTTP 极速抓取并清洗 HTML；若遇 SPA 空页/反爬则降级云端阅读器；仍失败或指定 mode=browser 时自动拉起本地真实无头 Chromium 浏览器渲染抓取。".into(),
            parameters: json!({
                "type": "object",
                "properties": {
                    "url": {
                        "type": "string",
                        "description": "要抓取的完整 http:// 或 https:// 网址"
                    },
                    "mode": {
                        "type": "string",
                        "description": "可选模式：auto（默认，三级自动降级）/ http / reader / browser"
                    },
                    "max_chars": {
                        "type": "integer",
                        "description": "返回最大字符数（默认按配置 12000，上限 30000）"
                    }
                },
                "required": ["url"]
            }),
            has_side_effects: false,
        }
    }

    async fn call(&self, args: Value, _ctx: &ToolCallContext) -> ToolOutput {
        let cfg = self.config.snapshot().await;
        if !cfg.web.enabled {
            return ToolOutput::err("web 工具已在配置中禁用");
        }
        let Some(url) = args.get("url").and_then(Value::as_str).map(str::trim).filter(|s| !s.is_empty()) else {
            return ToolOutput::err("缺少参数 url");
        };
        if !url.starts_with("http://") && !url.starts_with("https://") {
            return ToolOutput::err("仅支持 http:// 或 https:// 网址");
        }
        let mode = args.get("mode").and_then(Value::as_str).unwrap_or("auto");
        let max_chars = args
            .get("max_chars")
            .and_then(Value::as_u64)
            .map(|n| (n as usize).clamp(500, 30_000))
            .unwrap_or(cfg.web.max_fetch_chars);

        let is_private = is_private_or_local_url(url);
        let mut errs: Vec<String> = Vec::new();
        let mut thin_fallback: Option<String> = None;

        // Tier 1: 原生 HTTP + HTML 清洗
        if mode == "auto" || mode == "http" {
            match fetch_http_native(&self.http, &cfg, url, is_private, max_chars).await {
                Ok((title, text)) => {
                    if mode == "http" || (!looks_blocked_or_js_shell(&text) && text.chars().count() >= 180) {
                        let out = format_fetch_output("原生HTTP", url, &title, &text);
                        return ToolOutput::ok(frame_untrusted("web_fetch", &out, &cfg.security));
                    }
                    thin_fallback = Some(format_fetch_output("原生HTTP(内容偏少)", url, &title, &text));
                    errs.push("HTTP抓取内容过短或疑为JS渲染页/反爬页".to_string());
                }
                Err(e) => {
                    errs.push(format!("HTTP: {e}"));
                }
            }
        }

        // Tier 2: Jina Reader 公开页面云端渲染兜底（绝不把内网/私密地址发往第三方）
        if (mode == "auto" || mode == "reader") && cfg.web.jina_reader_enabled && !is_private {
            match fetch_jina_reader(&self.http, &cfg, url, max_chars).await {
                Ok(text) if !looks_blocked_or_js_shell(&text) && text.chars().count() >= 180 => {
                    let out = format_fetch_output("Reader渲染", url, "", &text);
                    return ToolOutput::ok(frame_untrusted("web_fetch", &out, &cfg.security));
                }
                Ok(text) => {
                    if mode == "reader" {
                        let out = format_fetch_output("Reader渲染", url, "", &text);
                        return ToolOutput::ok(frame_untrusted("web_fetch", &out, &cfg.security));
                    }
                    if thin_fallback.is_none() && !text.is_empty() {
                        thin_fallback = Some(format_fetch_output("Reader渲染(内容偏少)", url, "", &text));
                    }
                    errs.push("Reader返回内容偏少或被拦截".to_string());
                }
                Err(e) => {
                    errs.push(format!("Reader: {e}"));
                }
            }
        }

        // Tier 3: 真实无头 Chromium 浏览器终极兜底
        if (mode == "auto" || mode == "browser") && !cfg.web.browser_fetch_cmd.is_empty() {
            match fetch_real_browser(&cfg, url, is_private, max_chars).await {
                Ok((final_url, title, text)) => {
                    let out = format_fetch_output("真实浏览器(Chromium)", &final_url, &title, &text);
                    return ToolOutput::ok(frame_untrusted("web_fetch", &out, &cfg.security));
                }
                Err(e) => {
                    warn!(url = %url, err = %e, "真实浏览器兜底抓取失败");
                    errs.push(format!("Browser: {e}"));
                }
            }
        }

        if let Some(best) = thin_fallback {
            let out = format!("{best}\n\n[注：已尝试升级抓取，降级信息：{}]", errs.join("；"));
            return ToolOutput::ok(frame_untrusted("web_fetch", &out, &cfg.security));
        }
        ToolOutput::err(format!("网页抓取失败（{}）", errs.join("；")))
    }
}

fn format_fetch_output(via: &str, url: &str, title: &str, text: &str) -> String {
    let mut out = format!("【网页抓取 · {via}】\nURL: {url}\n");
    if !title.trim().is_empty() {
        out.push_str(&format!("标题: {}\n", title.trim()));
    }
    out.push('\n');
    out.push_str(text.trim());
    out
}

fn build_client_for_url(base_http: &Client, cfg: &AgentConfig, url: &str, is_private: bool) -> Client {
    if is_private || is_domestic_cn_host(url) || is_no_proxy_host(url, cfg) {
        return base_http.clone();
    }
    if let Some(proxy_url) = cfg.web.proxy_url.as_deref().filter(|s| !s.trim().is_empty())
        && let Ok(proxy) = reqwest::Proxy::all(proxy_url.trim())
        && let Ok(c) = Client::builder()
            .proxy(proxy)
            .connect_timeout(Duration::from_secs(10))
            .build()
    {
        return c;
    }
    base_http.clone()
}

async fn fetch_http_native(
    base_http: &Client,
    cfg: &AgentConfig,
    url: &str,
    is_private: bool,
    max_chars: usize,
) -> Result<(String, String), String> {
    let client = build_client_for_url(base_http, cfg, url, is_private);
    let resp = client
        .get(url)
        .header("User-Agent", CHROME_UA)
        .header("Accept", "text/html,application/xhtml+xml,application/xml;q=0.9,text/plain;q=0.8,*/*;q=0.5")
        .header("Accept-Language", "zh-CN,zh;q=0.9,en;q=0.8")
        .timeout(Duration::from_secs(cfg.web.timeout_secs.clamp(8, 30)))
        .send()
        .await
        .map_err(|e| format!("连接失败 ({e})"))?;

    let status = resp.status();
    if !status.is_success() {
        return Err(format!("HTTP {status}"));
    }
    let content_type = resp
        .headers()
        .get(reqwest::header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .to_ascii_lowercase();

    let bytes = resp
        .bytes()
        .await
        .map_err(|e| format!("读取响应体失败 ({e})"))?;
    let slice = if bytes.len() > MAX_HTTP_BYTES {
        &bytes[..MAX_HTTP_BYTES]
    } else {
        &bytes[..]
    };
    let raw = String::from_utf8_lossy(slice);

    if content_type.contains("text/plain")
        || content_type.contains("application/json")
        || content_type.contains("text/markdown")
    {
        let text: String = raw.trim().chars().take(max_chars).collect();
        return Ok((String::new(), text));
    }

    let title = extract_html_title(&raw);
    let cleaned = html_to_clean_text(&raw);
    let truncated: String = cleaned.chars().take(max_chars).collect();
    Ok((title, truncated))
}

async fn fetch_jina_reader(
    base_http: &Client,
    cfg: &AgentConfig,
    url: &str,
    max_chars: usize,
) -> Result<String, String> {
    let reader_url = format!("https://r.jina.ai/{url}");
    let client = build_client_for_url(base_http, cfg, &reader_url, false);
    let resp = client
        .get(&reader_url)
        .header("User-Agent", CHROME_UA)
        .header("Accept", "text/plain")
        .header("X-Return-Format", "markdown")
        .timeout(Duration::from_secs(cfg.web.timeout_secs.clamp(12, 30)))
        .send()
        .await
        .map_err(|e| format!("连接失败 ({e})"))?;
    if !resp.status().is_success() {
        return Err(format!("HTTP {}", resp.status()));
    }
    let raw = resp.text().await.map_err(|e| format!("读取失败 ({e})"))?;
    Ok(raw.trim().chars().take(max_chars).collect())
}

async fn fetch_real_browser(
    cfg: &AgentConfig,
    url: &str,
    is_private: bool,
    max_chars: usize,
) -> Result<(String, String, String), String> {
    let (prog, base_args) = cfg
        .web
        .browser_fetch_cmd
        .split_first()
        .ok_or_else(|| "未配置 browser_fetch_cmd".to_string())?;

    let mut cmd = Command::new(prog);
    cmd.args(base_args)
        .arg(url)
        .arg("--max-chars")
        .arg(max_chars.to_string())
        .kill_on_drop(true);

    // 海外站点传递 sing-box 代理，国内与内网站点直连以保速度和防地区风控
    if !is_private
        && !is_domestic_cn_host(url)
        && let Some(proxy) = cfg.web.proxy_url.as_deref().filter(|s| !s.trim().is_empty())
    {
        cmd.arg("--proxy").arg(proxy.trim());
    }

    let timeout = Duration::from_secs(cfg.web.timeout_secs.max(30) + 10);
    let output = tokio::time::timeout(timeout, cmd.output())
        .await
        .map_err(|_| "真实浏览器渲染超时".to_string())?
        .map_err(|e| format!("启动浏览器脚本失败 ({e})"))?;

    let stdout = String::from_utf8_lossy(&output.stdout);
    let parsed: Value = serde_json::from_str(stdout.trim()).map_err(|e| {
        let stderr = String::from_utf8_lossy(&output.stderr);
        format!("解析浏览器输出失败 ({e}): {}", stderr.chars().take(200).collect::<String>())
    })?;

    if parsed.get("ok").and_then(Value::as_bool) != Some(true) {
        let err = parsed
            .get("error")
            .and_then(Value::as_str)
            .unwrap_or("未知错误");
        return Err(err.to_string());
    }
    let final_url = parsed
        .get("url")
        .and_then(Value::as_str)
        .unwrap_or(url)
        .to_string();
    let title = parsed
        .get("title")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();
    let text = parsed
        .get("text")
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim()
        .to_string();
    if text.is_empty() {
        return Err("浏览器渲染后未提取到正文".to_string());
    }
    Ok((final_url, title, text))
}

fn is_private_or_local_url(url: &str) -> bool {
    let host = extract_host(url);
    host == "localhost"
        || host.ends_with(".local")
        || host.starts_with("127.")
        || host.starts_with("192.168.")
        || host.starts_with("10.")
        || host.starts_with("172.16.")
        || host.starts_with("169.254.")
        || host == "[::1]"
}

fn is_no_proxy_host(url: &str, cfg: &AgentConfig) -> bool {
    let host = extract_host(url);
    if host.is_empty() {
        return false;
    }
    if let Some(sx) = cfg.web.searxng_url.as_deref() {
        let sx_host = extract_host(sx);
        if !sx_host.is_empty() && (host == sx_host || host.ends_with(&format!(".{sx_host}"))) {
            return true;
        }
    }
    for env_key in ["NO_PROXY", "no_proxy"] {
        if let Ok(raw) = std::env::var(env_key) {
            for pat in raw.split(',').map(str::trim).filter(|s| !s.is_empty()) {
                let p = pat.to_ascii_lowercase();
                if p == "*" {
                    return true;
                }
                let bare = p.strip_prefix("*.").or_else(|| p.strip_prefix('.')).unwrap_or(&p);
                if !bare.is_empty() && (host == bare || host.ends_with(&format!(".{bare}"))) {
                    return true;
                }
            }
        }
    }
    false
}

fn is_domestic_cn_host(url: &str) -> bool {
    let host = extract_host(url);
    host.ends_with(".cn")
        || [
            "baidu.com",
            "zhihu.com",
            "bilibili.com",
            "qq.com",
            "weixin.qq.com",
            "163.com",
            "sina.com.cn",
            "weibo.com",
            "xiaohongshu.com",
            "douban.com",
            "taobao.com",
            "jd.com",
            "csdn.net",
            "juejin.cn",
            "deepseek.com",
            "tencent.com",
            "weather.com.cn",
        ]
        .iter()
        .any(|d| host == *d || host.ends_with(&format!(".{d}")))
}

fn extract_host(url: &str) -> String {
    let rest = url
        .split_once("://")
        .map(|(_, r)| r)
        .unwrap_or(url);
    let authority = rest.split(['/', '?', '#']).next().unwrap_or("");
    let host_port = authority.rsplit('@').next().unwrap_or(authority);
    if host_port.starts_with('[') {
        host_port
            .split(']')
            .next()
            .map(|s| format!("{s}]"))
            .unwrap_or_default()
            .to_ascii_lowercase()
    } else {
        host_port
            .split(':')
            .next()
            .unwrap_or("")
            .to_ascii_lowercase()
    }
}

fn looks_blocked_or_js_shell(text: &str) -> bool {
    let lower = text.to_ascii_lowercase();
    let short = text.chars().count() < 600;
    let markers = [
        "please enable javascript",
        "enable javascript to run this app",
        "javascript is required",
        "just a moment...",
        "checking your browser",
        "cf-browser-verification",
        "access denied",
        "403 forbidden",
        "环境异常",
        "请完成安全验证",
        "开启 javascript",
    ];
    short && markers.iter().any(|m| lower.contains(m))
}

fn extract_html_title(html: &str) -> String {
    let lower = html.to_ascii_lowercase();
    let Some(s) = lower.find("<title") else {
        return String::new();
    };
    let Some(gt) = lower[s..].find('>') else {
        return String::new();
    };
    let start = s + gt + 1;
    let Some(end_rel) = lower[start..].find("</title>") else {
        return String::new();
    };
    decode_html_entities(html[start..start + end_rel].trim())
}

/// 零依赖轻量 HTML 正文提取器：去除注释/脚本/样式/SVG/导航，保留段落换行与解码实体
pub fn html_to_clean_text(html: &str) -> String {
    let mut s = strip_comments(html);
    for tag in ["script", "style", "noscript", "svg", "iframe", "head"] {
        s = strip_tag_block(&s, tag);
    }

    let mut out = String::with_capacity(s.len() / 2);
    let mut in_tag = false;
    let mut tag_buf = String::new();

    for ch in s.chars() {
        if in_tag {
            if ch == '>' {
                in_tag = false;
                let t = tag_buf
                    .trim()
                    .trim_start_matches('/')
                    .split_whitespace()
                    .next()
                    .unwrap_or("")
                    .to_ascii_lowercase();
                if matches!(
                    t.as_str(),
                    "p" | "div" | "br" | "li" | "tr" | "h1" | "h2" | "h3" | "h4" | "h5" | "h6" | "section" | "article" | "blockquote"
                ) && !out.ends_with('\n')
                {
                    out.push('\n');
                }
                tag_buf.clear();
            } else if tag_buf.len() < 32 {
                tag_buf.push(ch);
            }
        } else if ch == '<' {
            in_tag = true;
            tag_buf.clear();
        } else {
            out.push(ch);
        }
    }

    let decoded = decode_html_entities(&out);
    let mut lines = Vec::new();
    for line in decoded.lines() {
        let collapsed: String = line.split_whitespace().collect::<Vec<_>>().join(" ");
        if !collapsed.is_empty() {
            lines.push(collapsed);
        }
    }
    lines.join("\n")
}

fn strip_comments(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    let mut rest = input;
    while let Some(start) = rest.find("<!--") {
        out.push_str(&rest[..start]);
        if let Some(end) = rest[start + 4..].find("-->") {
            rest = &rest[start + 4 + end + 3..];
        } else {
            return out;
        }
    }
    out.push_str(rest);
    out
}

fn strip_tag_block(input: &str, tag: &str) -> String {
    let open_pat = format!("<{tag}");
    let close_pat = format!("</{tag}>");
    let mut out = String::with_capacity(input.len());
    let mut idx = 0usize;
    let lower = input.to_ascii_lowercase();
    let bytes = input.as_bytes();
    while idx < input.len() {
        let Some(rel_open) = lower[idx..].find(&open_pat) else {
            out.push_str(&input[idx..]);
            break;
        };
        let open_pos = idx + rel_open;
        let next_ch = bytes.get(open_pos + open_pat.len()).copied();
        let is_tag_boundary = matches!(next_ch, Some(b'>' | b' ' | b'\t' | b'\n' | b'\r' | b'/'));
        if !is_tag_boundary {
            out.push_str(&input[idx..open_pos + open_pat.len()]);
            idx = open_pos + open_pat.len();
            continue;
        }
        out.push_str(&input[idx..open_pos]);
        if let Some(rel_close) = lower[open_pos..].find(&close_pat) {
            idx = open_pos + rel_close + close_pat.len();
        } else {
            break;
        }
    }
    out
}

fn decode_html_entities(input: &str) -> String {
    let mut s = input
        .replace("&nbsp;", " ")
        .replace("&amp;", "&")
        .replace("&lt;", "<")
        .replace("&gt;", ">")
        .replace("&quot;", "\"")
        .replace("&#39;", "'")
        .replace("&apos;", "'")
        .replace("&mdash;", "—")
        .replace("&ndash;", "–")
        .replace("&hellip;", "…")
        .replace("&copy;", "©");
    // 处理常见数字实体 &#1234; / &#x1F600;
    let mut out = String::with_capacity(s.len());
    let mut rest = s.as_str();
    while let Some(pos) = rest.find("&#") {
        out.push_str(&rest[..pos]);
        let after = &rest[pos + 2..];
        if let Some(semi) = after.find(';').filter(|&i| i <= 10) {
            let code_str = &after[..semi];
            let parsed = if let Some(hex) = code_str.strip_prefix('x').or_else(|| code_str.strip_prefix('X')) {
                u32::from_str_radix(hex, 16).ok()
            } else {
                code_str.parse::<u32>().ok()
            };
            if let Some(ch) = parsed.and_then(char::from_u32) {
                out.push(ch);
                rest = &after[semi + 1..];
                continue;
            }
        }
        out.push_str("&#");
        rest = after;
    }
    out.push_str(rest);
    s = out;
    s
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn strips_scripts_styles_and_decodes_entities() {
        let html = r#"
        <html><head><title>测试 &amp; 标题</title><style>body{color:red}</style></head>
        <body>
            <script>alert("hi")</script>
            <h1>今日天气</h1>
            <p>示例市晴天&nbsp;22&#8451;。</p>
            <!-- secret comment -->
        </body></html>
        "#;
        assert_eq!(extract_html_title(html), "测试 & 标题");
        let text = html_to_clean_text(html);
        assert!(text.contains("今日天气"));
        assert!(text.contains("示例市晴天 22℃。"));
        assert!(!text.contains("alert"));
        assert!(!text.contains("secret comment"));
    }

    #[test]
    fn detects_private_and_domestic_hosts() {
        assert!(is_private_or_local_url("http://192.168.1.10:24600/console"));
        assert!(is_private_or_local_url("http://127.0.0.1:8888/search"));
        assert!(!is_private_or_local_url("https://search.example.com/search"));
        assert!(is_domestic_cn_host("https://www.bilibili.com/video/BV1xx"));
        assert!(!is_domestic_cn_host("https://tokio.rs/"));
    }
}
