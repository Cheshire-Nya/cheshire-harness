//! 控制台共用浏览器桥接模块（原生 Rust 代理 Chrome DevTools Protocol）：
//! - `GET /api/browser/status`：探测 CDP 可达性、版本与 page 标签页列表
//! - `POST /api/browser/tabs/new`：新建标签页（兼容 Chrome 111+ PUT 与 WS Target.createTarget 兜底）
//! - `POST /api/browser/tabs/{id}/activate`：激活标签页
//! - `DELETE /api/browser/tabs/{id}`：关闭标签页
//! - `GET /api/browser/tabs/{id}/screenshot`：单帧 JPEG 截图 + 当前 URL/标题（用于手动抓帧与 HTTP 降级）
//! - `POST /api/browser/tabs/{id}/action`：一次性交互命令（navigate/reload/back/forward/resize/mouse/key/insert_text）
//! - `GET /ws/browser`：双向 WebSocket 实时 Screencast + 鼠标/滚轮/键盘/中文文本交互桥接
//!
//! 安全边界：
//! - 独立 `no_proxy` HTTP 客户端直连本机/内网 CDP，避免受环境变量代理干扰
//! - `validate_cdp_url` 仅允许 http/https 且目标主机为回环或私网段，防 SSRF
//! - WebSocket 断开时自动向 Chrome 发送 `Page.stopScreencast` 与 `Emulation.clearDeviceMetricsOverride`

use crate::server::AppState;
use axum::Json;
use axum::extract::ws::{Message as AxumWsMessage, WebSocket, WebSocketUpgrade};
use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::response::IntoResponse;
use futures_util::{SinkExt, StreamExt};
use reqwest::Url;
use serde::Deserialize;
use serde_json::{Value, json};
use std::collections::HashMap;
use std::net::IpAddr;
use std::time::Duration;
use tokio_tungstenite::tungstenite::Message as CdpWsMessage;
use tokio_tungstenite::tungstenite::protocol::WebSocketConfig;
use tracing::{debug, info, warn};

const CDP_WS_MAX_BYTES: usize = 32 * 1024 * 1024;
const NAV_BACK_CMD_ID: u64 = 900_001;
const NAV_FWD_CMD_ID: u64 = 900_002;
const INIT_SHOT_CMD_ID: u64 = 900_003;
const MANUAL_SHOT_CMD_ID: u64 = 900_004;

fn build_cdp_http() -> reqwest::Client {
    reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(10))
        .build()
        .unwrap_or_else(|_| reqwest::Client::new())
}

fn cdp_ws_config() -> WebSocketConfig {
    let mut cfg = WebSocketConfig::default();
    cfg.max_message_size = Some(CDP_WS_MAX_BYTES);
    cfg.max_frame_size = Some(CDP_WS_MAX_BYTES);
    cfg
}

/// 校验 CDP 地址合法性（仅允许 http/https + 回环或 RFC1918 私网主机，防 SSRF）
pub fn validate_cdp_url(raw: &str) -> Result<String, String> {
    let trimmed = raw.trim().trim_end_matches('/');
    let url = Url::parse(trimmed).map_err(|e| format!("无效的 CDP URL: {e}"))?;
    if !matches!(url.scheme(), "http" | "https") {
        return Err("CDP URL 仅支持 http:// 或 https:// 协议".to_string());
    }
    let host = url
        .host_str()
        .ok_or_else(|| "CDP URL 缺少主机名".to_string())?
        .trim_matches(['[', ']'])
        .to_lowercase();
    let allowed = if host == "localhost" {
        true
    } else if let Ok(ip) = host.parse::<IpAddr>() {
        match ip {
            IpAddr::V4(v4) => v4.is_loopback() || v4.is_private(),
            IpAddr::V6(v6) => v6.is_loopback() || v6.is_unique_local(),
        }
    } else {
        false
    };
    if !allowed {
        return Err("出于安全考虑，CDP URL 仅允许回环地址（127.0.0.1/localhost/::1）或局域网私有 IP".to_string());
    }
    Ok(trimmed.to_string())
}

/// 规范化导航 URL：空字符串返回 about:blank，缺协议头自动补 https://
pub fn normalize_nav_url(raw: &str) -> String {
    let t = raw.trim();
    if t.is_empty() {
        return "about:blank".to_string();
    }
    let lower = t.to_ascii_lowercase();
    if lower.starts_with("http://")
        || lower.starts_with("https://")
        || lower.starts_with("about:")
        || lower.starts_with("chrome://")
        || lower.starts_with("edge://")
        || lower.starts_with("data:")
    {
        return t.to_string();
    }
    format!("https://{t}")
}

/// 当 Chrome 返回的 WS 调试地址 host:port 与配置 cdp_url 不同时，按 cdp_url 重写
pub fn rewrite_ws_url(ws_raw: &str, cdp_http_url: &str) -> Option<String> {
    let mut ws = Url::parse(ws_raw).ok()?;
    let base = Url::parse(cdp_http_url).ok()?;
    if base.scheme() == "https" {
        let _ = ws.set_scheme("wss");
    } else {
        let _ = ws.set_scheme("ws");
    }
    if let Some(host) = base.host_str() {
        let _ = ws.set_host(Some(host));
    }
    let _ = ws.set_port(base.port_or_known_default());
    Some(ws.to_string())
}

fn format_tab_json(v: &Value) -> Value {
    json!({
        "id": v.get("id").and_then(Value::as_str).unwrap_or(""),
        "title": v.get("title").and_then(Value::as_str).unwrap_or(""),
        "url": v.get("url").and_then(Value::as_str).unwrap_or(""),
    })
}

fn encode_query_component(s: &str) -> String {
    url_encode(s)
}

fn url_encode(input: &str) -> String {
    let mut out = String::with_capacity(input.len() * 2);
    for b in input.bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(b as char);
            }
            _ => {
                out.push('%');
                out.push_str(&format!("{b:02X}"));
            }
        }
    }
    out
}

async fn load_browser_cfg(
    st: &AppState,
) -> Result<(String, u8, u32, u32), (StatusCode, Value)> {
    let cfg = st.runtime.config().snapshot().await;
    if !cfg.browser.enabled {
        return Err((
            StatusCode::BAD_REQUEST,
            json!({ "ok": false, "error": "共用浏览器功能未启用（请在 [browser] 中开启 enabled = true）" }),
        ));
    }
    let cdp = validate_cdp_url(&cfg.browser.cdp_url)
        .map_err(|e| (StatusCode::BAD_REQUEST, json!({ "ok": false, "error": e })))?;
    Ok((
        cdp,
        cfg.browser.quality.clamp(30, 95),
        cfg.browser.viewport_width.clamp(320, 2560),
        cfg.browser.viewport_height.clamp(320, 1600),
    ))
}

async fn fetch_cdp_tabs(http: &reqwest::Client, cdp: &str) -> Result<Vec<Value>, String> {
    let resp = http
        .get(format!("{cdp}/json/list"))
        .send()
        .await
        .map_err(|e| format!("连接 CDP /json/list 失败: {e}"))?;
    if !resp.status().is_success() {
        return Err(format!("CDP /json/list 返回 HTTP {}", resp.status()));
    }
    let arr: Vec<Value> = resp
        .json()
        .await
        .map_err(|e| format!("解析 CDP 标签页列表失败: {e}"))?;
    Ok(arr
        .into_iter()
        .filter(|t| t.get("type").and_then(Value::as_str) == Some("page"))
        .collect())
}

async fn fetch_cdp_version(http: &reqwest::Client, cdp: &str) -> Result<Value, String> {
    let resp = http
        .get(format!("{cdp}/json/version"))
        .send()
        .await
        .map_err(|e| format!("连接 CDP /json/version 失败: {e}"))?;
    if !resp.status().is_success() {
        return Err(format!("CDP /json/version 返回 HTTP {}", resp.status()));
    }
    resp.json()
        .await
        .map_err(|e| format!("解析 CDP 版本信息失败: {e}"))
}

async fn connect_cdp_ws(
    ws_url: &str,
) -> Result<
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>,
    String,
> {
    let (stream, _) = tokio_tungstenite::connect_async_with_config(
        ws_url,
        Some(cdp_ws_config()),
        false,
    )
    .await
    .map_err(|e| format!("连接 CDP WebSocket 失败: {e}"))?;
    Ok(stream)
}

async fn cdp_call_once(
    ws: &mut tokio_tungstenite::WebSocketStream<
        tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
    >,
    id: u64,
    method: &str,
    params: Value,
) -> Result<Value, String> {
    let msg = json!({ "id": id, "method": method, "params": params });
    ws.send(CdpWsMessage::Text(msg.to_string().into()))
        .await
        .map_err(|e| format!("发送 CDP 命令 {method} 失败: {e}"))?;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(12);
    loop {
        let frame = tokio::time::timeout_at(deadline, ws.next())
            .await
            .map_err(|_| format!("等待 CDP 命令 {method} 响应超时"))?;
        let Some(Ok(m)) = frame else {
            return Err(format!("CDP WebSocket 在等待 {method} 时断开"));
        };
        let CdpWsMessage::Text(txt) = m else {
            continue;
        };
        let Ok(val) = serde_json::from_str::<Value>(&txt) else {
            continue;
        };
        if val.get("id").and_then(Value::as_u64) == Some(id) {
            if let Some(err) = val.get("error") {
                return Err(format!("CDP {method} 返回错误: {err}"));
            }
            return Ok(val.get("result").cloned().unwrap_or(Value::Null));
        }
    }
}

async fn resolve_tab_ws(
    http: &reqwest::Client,
    cdp: &str,
    tab_id: &str,
) -> Result<String, String> {
    let tabs = fetch_cdp_tabs(http, cdp).await?;
    let tab = tabs
        .into_iter()
        .find(|t| t.get("id").and_then(Value::as_str) == Some(tab_id))
        .ok_or_else(|| format!("未找到标签页 {tab_id}"))?;
    let raw_ws = tab
        .get("webSocketDebuggerUrl")
        .and_then(Value::as_str)
        .ok_or_else(|| "标签页缺少 webSocketDebuggerUrl（可能正被其他调试器独占）".to_string())?;
    rewrite_ws_url(raw_ws, cdp).ok_or_else(|| format!("无法解析 CDP WS URL: {raw_ws}"))
}

// =========================================================================
// HTTP 端点
// =========================================================================

pub async fn handle_browser_status(State(st): State<AppState>) -> impl IntoResponse {
    let cfg = st.runtime.config().snapshot().await.browser;
    if !cfg.enabled {
        return Json(json!({
            "enabled": false,
            "cdp_url": cfg.cdp_url,
            "reachable": false,
            "browser_version": null,
            "quality": cfg.quality,
            "viewport_width": cfg.viewport_width,
            "viewport_height": cfg.viewport_height,
            "tabs": []
        }));
    }
    let cdp = match validate_cdp_url(&cfg.cdp_url) {
        Ok(u) => u,
        Err(e) => {
            return Json(json!({
                "enabled": true,
                "cdp_url": cfg.cdp_url,
                "reachable": false,
                "error": e,
                "quality": cfg.quality,
                "viewport_width": cfg.viewport_width,
                "viewport_height": cfg.viewport_height,
                "tabs": []
            }));
        }
    };

    let http = build_cdp_http();
    let ver_res = fetch_cdp_version(&http, &cdp).await;
    let tabs_res = fetch_cdp_tabs(&http, &cdp).await;

    match (ver_res, tabs_res) {
        (Ok(ver), Ok(tabs)) => {
            let formatted: Vec<Value> = tabs.iter().map(format_tab_json).collect();
            Json(json!({
                "enabled": true,
                "cdp_url": cdp,
                "reachable": true,
                "browser_version": ver.get("Browser").and_then(Value::as_str),
                "quality": cfg.quality,
                "viewport_width": cfg.viewport_width,
                "viewport_height": cfg.viewport_height,
                "tabs": formatted
            }))
        }
        (ver_r, tabs_r) => {
            let err = ver_r.err().or_else(|| tabs_r.err()).unwrap_or_default();
            Json(json!({
                "enabled": true,
                "cdp_url": cdp,
                "reachable": false,
                "browser_version": null,
                "error": err,
                "quality": cfg.quality,
                "viewport_width": cfg.viewport_width,
                "viewport_height": cfg.viewport_height,
                "tabs": []
            }))
        }
    }
}

#[derive(Deserialize)]
pub struct NewTabRequest {
    #[serde(default)]
    url: String,
}

pub async fn handle_browser_new_tab(
    State(st): State<AppState>,
    Json(req): Json<NewTabRequest>,
) -> impl IntoResponse {
    let (cdp, _, _, _) = match load_browser_cfg(&st).await {
        Ok(v) => v,
        Err((code, body)) => return (code, Json(body)),
    };
    let nav_url = normalize_nav_url(&req.url);
    let http = build_cdp_http();

    // 优先使用 Chrome 111+ 推荐的 PUT /json/new?<encoded_url>
    let encoded = encode_query_component(&nav_url);
    if let Ok(resp) = http
        .put(format!("{cdp}/json/new?{encoded}"))
        .send()
        .await
        && resp.status().is_success()
        && let Ok(val) = resp.json::<Value>().await
    {
        return (
            StatusCode::OK,
            Json(json!({ "ok": true, "tab": format_tab_json(&val) })),
        );
    }

    // 兜底：通过 Browser WS 调用 Target.createTarget
    let ver = match fetch_cdp_version(&http, &cdp).await {
        Ok(v) => v,
        Err(e) => return (StatusCode::BAD_GATEWAY, Json(json!({ "ok": false, "error": e }))),
    };
    let Some(raw_ws) = ver.get("webSocketDebuggerUrl").and_then(Value::as_str) else {
        return (
            StatusCode::BAD_GATEWAY,
            Json(json!({ "ok": false, "error": "CDP /json/version 缺少 webSocketDebuggerUrl" })),
        );
    };
    let Some(ws_url) = rewrite_ws_url(raw_ws, &cdp) else {
        return (
            StatusCode::BAD_GATEWAY,
            Json(json!({ "ok": false, "error": "无法解析 Browser WS URL" })),
        );
    };
    let mut ws = match connect_cdp_ws(&ws_url).await {
        Ok(w) => w,
        Err(e) => return (StatusCode::BAD_GATEWAY, Json(json!({ "ok": false, "error": e }))),
    };
    let res = cdp_call_once(&mut ws, 1, "Target.createTarget", json!({ "url": nav_url })).await;
    let _ = ws.close(None).await;
    match res {
        Ok(r) => {
            let tid = r.get("targetId").and_then(Value::as_str).unwrap_or("");
            (
                StatusCode::OK,
                Json(json!({
                    "ok": true,
                    "tab": { "id": tid, "title": "", "url": nav_url }
                })),
            )
        }
        Err(e) => (StatusCode::BAD_GATEWAY, Json(json!({ "ok": false, "error": e }))),
    }
}

pub async fn handle_browser_activate_tab(
    State(st): State<AppState>,
    Path(id): Path<String>,
) -> impl IntoResponse {
    let (cdp, _, _, _) = match load_browser_cfg(&st).await {
        Ok(v) => v,
        Err((code, body)) => return (code, Json(body)),
    };
    let http = build_cdp_http();
    match http.get(format!("{cdp}/json/activate/{id}")).send().await {
        Ok(r) if r.status().is_success() => (StatusCode::OK, Json(json!({ "ok": true, "id": id }))),
        Ok(r) => (
            StatusCode::BAD_GATEWAY,
            Json(json!({ "ok": false, "error": format!("激活标签页返回 HTTP {}", r.status()) })),
        ),
        Err(e) => (
            StatusCode::BAD_GATEWAY,
            Json(json!({ "ok": false, "error": format!("激活标签页失败: {e}") })),
        ),
    }
}

pub async fn handle_browser_close_tab(
    State(st): State<AppState>,
    Path(id): Path<String>,
) -> impl IntoResponse {
    let (cdp, _, _, _) = match load_browser_cfg(&st).await {
        Ok(v) => v,
        Err((code, body)) => return (code, Json(body)),
    };
    let http = build_cdp_http();
    match http.get(format!("{cdp}/json/close/{id}")).send().await {
        Ok(r) if r.status().is_success() => (StatusCode::OK, Json(json!({ "ok": true, "id": id }))),
        Ok(r) => (
            StatusCode::BAD_GATEWAY,
            Json(json!({ "ok": false, "error": format!("关闭标签页返回 HTTP {}", r.status()) })),
        ),
        Err(e) => (
            StatusCode::BAD_GATEWAY,
            Json(json!({ "ok": false, "error": format!("关闭标签页失败: {e}") })),
        ),
    }
}

#[derive(Deserialize)]
pub struct ScreenshotQuery {
    quality: Option<u8>,
}

pub async fn handle_browser_screenshot(
    State(st): State<AppState>,
    Path(id): Path<String>,
    Query(q): Query<ScreenshotQuery>,
) -> impl IntoResponse {
    let (cdp, default_q, _, _) = match load_browser_cfg(&st).await {
        Ok(v) => v,
        Err((code, body)) => return (code, Json(body)),
    };
    let quality = q.quality.unwrap_or(default_q).clamp(30, 95);
    let http = build_cdp_http();
    let ws_url = match resolve_tab_ws(&http, &cdp, &id).await {
        Ok(u) => u,
        Err(e) => return (StatusCode::BAD_GATEWAY, Json(json!({ "ok": false, "error": e }))),
    };
    let mut ws = match connect_cdp_ws(&ws_url).await {
        Ok(w) => w,
        Err(e) => return (StatusCode::BAD_GATEWAY, Json(json!({ "ok": false, "error": e }))),
    };

    let shot = cdp_call_once(
        &mut ws,
        1,
        "Page.captureScreenshot",
        json!({ "format": "jpeg", "quality": quality }),
    )
    .await;
    let meta = cdp_call_once(
        &mut ws,
        2,
        "Runtime.evaluate",
        json!({
            "expression": "JSON.stringify({url:location.href,title:document.title,w:window.innerWidth,h:window.innerHeight})",
            "returnByValue": true
        }),
    )
    .await;
    let _ = ws.close(None).await;

    let data = match shot {
        Ok(v) => v.get("data").and_then(Value::as_str).unwrap_or("").to_string(),
        Err(e) => return (StatusCode::BAD_GATEWAY, Json(json!({ "ok": false, "error": e }))),
    };
    let (mut url, mut title, mut width, mut height) = (String::new(), String::new(), 0u64, 0u64);
    if let Ok(mv) = meta
        && let Some(s) = mv.pointer("/result/value").and_then(Value::as_str)
        && let Ok(parsed) = serde_json::from_str::<Value>(s)
    {
        url = parsed.get("url").and_then(Value::as_str).unwrap_or("").to_string();
        title = parsed.get("title").and_then(Value::as_str).unwrap_or("").to_string();
        width = parsed.get("w").and_then(Value::as_u64).unwrap_or(0);
        height = parsed.get("h").and_then(Value::as_u64).unwrap_or(0);
    }

    (
        StatusCode::OK,
        Json(json!({
            "ok": true,
            "data": data,
            "url": url,
            "title": title,
            "width": width,
            "height": height
        })),
    )
}

pub async fn handle_browser_action(
    State(st): State<AppState>,
    Path(id): Path<String>,
    Json(payload): Json<Value>,
) -> impl IntoResponse {
    let (cdp, _, def_w, def_h) = match load_browser_cfg(&st).await {
        Ok(v) => v,
        Err((code, body)) => return (code, Json(body)),
    };
    let http = build_cdp_http();
    let ws_url = match resolve_tab_ws(&http, &cdp, &id).await {
        Ok(u) => u,
        Err(e) => return (StatusCode::BAD_GATEWAY, Json(json!({ "ok": false, "error": e }))),
    };
    let mut ws = match connect_cdp_ws(&ws_url).await {
        Ok(w) => w,
        Err(e) => return (StatusCode::BAD_GATEWAY, Json(json!({ "ok": false, "error": e }))),
    };

    let kind = payload.get("type").and_then(Value::as_str).unwrap_or("");
    let res = match kind {
        "navigate" => {
            let url = normalize_nav_url(payload.get("url").and_then(Value::as_str).unwrap_or(""));
            cdp_call_once(&mut ws, 1, "Page.navigate", json!({ "url": url })).await
        }
        "reload" => cdp_call_once(&mut ws, 1, "Page.reload", json!({ "ignoreCache": false })).await,
        "back" | "forward" => match cdp_call_once(&mut ws, 1, "Page.getNavigationHistory", json!({})).await {
            Ok(hist) => {
                if let Some(target_id) = pick_history_entry(&hist, kind == "back") {
                    cdp_call_once(
                        &mut ws,
                        2,
                        "Page.navigateToHistoryEntry",
                        json!({ "entryId": target_id }),
                    )
                    .await
                } else {
                    Ok(json!({ "noop": true }))
                }
            }
            Err(e) => Err(e),
        },
        "resize" => {
            let w = payload.get("width").and_then(Value::as_u64).unwrap_or(def_w as u64).clamp(320, 2560);
            let h = payload.get("height").and_then(Value::as_u64).unwrap_or(def_h as u64).clamp(320, 1600);
            let mobile = payload.get("mobile").and_then(Value::as_bool).unwrap_or(false);
            cdp_call_once(
                &mut ws,
                1,
                "Emulation.setDeviceMetricsOverride",
                json!({ "width": w, "height": h, "deviceScaleFactor": 1, "mobile": mobile }),
            )
            .await
        }
        "mouse" => {
            if let Some((method, params)) = build_mouse_cdp_cmd(&payload) {
                cdp_call_once(&mut ws, 1, method, params).await
            } else {
                Err("无效的 mouse 事件参数".to_string())
            }
        }
        "key" => {
            if let Some((method, params)) = build_key_cdp_cmd(&payload) {
                cdp_call_once(&mut ws, 1, method, params).await
            } else {
                Err("无效的 key 事件参数".to_string())
            }
        }
        "insert_text" => {
            let text = payload.get("text").and_then(Value::as_str).unwrap_or("");
            if text.is_empty() {
                Ok(json!({ "noop": true }))
            } else {
                cdp_call_once(&mut ws, 1, "Input.insertText", json!({ "text": text })).await
            }
        }
        _ => Err(format!("不支持的浏览器动作类型: {kind}")),
    };
    let _ = ws.close(None).await;

    match res {
        Ok(r) => (StatusCode::OK, Json(json!({ "ok": true, "result": r }))),
        Err(e) => (StatusCode::BAD_GATEWAY, Json(json!({ "ok": false, "error": e }))),
    }
}

fn pick_history_entry(hist: &Value, is_back: bool) -> Option<i64> {
    let idx = hist.get("currentIndex").and_then(Value::as_i64)?;
    let entries = hist.get("entries").and_then(Value::as_array)?;
    let target = if is_back { idx - 1 } else { idx + 1 };
    if target < 0 || (target as usize) >= entries.len() {
        return None;
    }
    entries[target as usize].get("id").and_then(Value::as_i64)
}

fn build_mouse_cdp_cmd(p: &Value) -> Option<(&'static str, Value)> {
    let action = p.get("action").and_then(Value::as_str)?;
    let cdp_type = match action {
        "move" => "mouseMoved",
        "down" => "mousePressed",
        "up" => "mouseReleased",
        "wheel" => "mouseWheel",
        _ => return None,
    };
    let x = p.get("x").and_then(Value::as_f64).unwrap_or(0.0);
    let y = p.get("y").and_then(Value::as_f64).unwrap_or(0.0);
    let modifiers = p.get("modifiers").and_then(Value::as_u64).unwrap_or(0);
    let mut params = json!({
        "type": cdp_type,
        "x": x,
        "y": y,
        "modifiers": modifiers,
    });
    if action == "wheel" {
        params["deltaX"] = json!(p.get("deltaX").and_then(Value::as_f64).unwrap_or(0.0));
        params["deltaY"] = json!(p.get("deltaY").and_then(Value::as_f64).unwrap_or(0.0));
    } else {
        let btn = p.get("button").and_then(Value::as_str).unwrap_or("left");
        let button_name = match btn {
            "right" => "right",
            "middle" => "middle",
            "none" => "none",
            _ => "left",
        };
        params["button"] = json!(button_name);
        params["buttons"] = json!(p.get("buttons").and_then(Value::as_u64).unwrap_or(0));
        params["clickCount"] = json!(p.get("clickCount").and_then(Value::as_u64).unwrap_or(1));
    }
    Some(("Input.dispatchMouseEvent", params))
}

fn build_key_cdp_cmd(p: &Value) -> Option<(&'static str, Value)> {
    let action = p.get("action").and_then(Value::as_str)?;
    let cdp_type = match action {
        "down" => "keyDown",
        "up" => "keyUp",
        _ => return None,
    };
    let key = p.get("key").and_then(Value::as_str).unwrap_or("");
    let code = p.get("code").and_then(Value::as_str).unwrap_or("");
    let vk = p
        .get("windowsVirtualKeyCode")
        .and_then(Value::as_u64)
        .unwrap_or(0);
    let modifiers = p.get("modifiers").and_then(Value::as_u64).unwrap_or(0);
    let mut params = json!({
        "type": cdp_type,
        "key": key,
        "code": code,
        "windowsVirtualKeyCode": vk,
        "nativeVirtualKeyCode": vk,
        "modifiers": modifiers,
    });
    if action == "down"
        && let Some(text) = p.get("text").and_then(Value::as_str)
        && !text.is_empty()
    {
        params["text"] = json!(text);
        params["unmodifiedText"] = json!(
            p.get("unmodifiedText")
                .and_then(Value::as_str)
                .unwrap_or(text)
        );
    }
    Some(("Input.dispatchKeyEvent", params))
}

// =========================================================================
// WebSocket 实时 Screencast + 交互桥接
// =========================================================================

#[derive(Deserialize)]
pub struct BrowserWsQuery {
    tab_id: String,
    width: Option<u32>,
    height: Option<u32>,
    quality: Option<u8>,
    mobile: Option<bool>,
}

pub async fn handle_browser_ws(
    State(st): State<AppState>,
    ws: WebSocketUpgrade,
    Query(q): Query<BrowserWsQuery>,
) -> impl IntoResponse {
    ws.on_upgrade(move |socket| run_browser_ws_bridge(st, socket, q))
}

async fn send_client_json(socket: &mut WebSocket, val: &Value) -> bool {
    socket
        .send(AxumWsMessage::Text(val.to_string().into()))
        .await
        .is_ok()
}

async fn run_browser_ws_bridge(st: AppState, mut client: WebSocket, q: BrowserWsQuery) {
    let (cdp, def_q, def_w, def_h) = match load_browser_cfg(&st).await {
        Ok(v) => v,
        Err((_, body)) => {
            let _ = send_client_json(
                &mut client,
                &json!({ "type": "error", "error": body.get("error").and_then(Value::as_str).unwrap_or("浏览器未启用") }),
            )
            .await;
            return;
        }
    };

    let mut cur_w = q.width.unwrap_or(def_w).clamp(320, 2560);
    let mut cur_h = q.height.unwrap_or(def_h).clamp(320, 1600);
    let cur_q = q.quality.unwrap_or(def_q).clamp(30, 95);
    let cur_mobile = q.mobile.unwrap_or(false);

    let http = build_cdp_http();
    let ws_url = match resolve_tab_ws(&http, &cdp, &q.tab_id).await {
        Ok(u) => u,
        Err(e) => {
            let _ = send_client_json(&mut client, &json!({ "type": "error", "error": e })).await;
            return;
        }
    };
    let mut cdp_ws = match connect_cdp_ws(&ws_url).await {
        Ok(w) => w,
        Err(e) => {
            let _ = send_client_json(&mut client, &json!({ "type": "error", "error": e })).await;
            return;
        }
    };

    info!(tab_id = %q.tab_id, width = cur_w, height = cur_h, quality = cur_q, "共用浏览器 WS 实时流已连接");

    let mut next_id = 1u64;
    macro_rules! cdp_send {
        ($method:expr, $params:expr) => {{
            let id = next_id;
            next_id += 1;
            let payload = json!({ "id": id, "method": $method, "params": $params });
            let _ = cdp_ws.send(CdpWsMessage::Text(payload.to_string().into())).await;
        }};
    }

    // 启用页面事件 + 设定视口 + 启动 Screencast + 立即抓一帧保证静止页秒开
    cdp_send!("Page.enable", json!({}));
    cdp_send!(
        "Emulation.setDeviceMetricsOverride",
        json!({
            "width": cur_w,
            "height": cur_h,
            "deviceScaleFactor": 1,
            "mobile": cur_mobile
        })
    );
    cdp_send!(
        "Page.startScreencast",
        json!({
            "format": "jpeg",
            "quality": cur_q,
            "maxWidth": cur_w,
            "maxHeight": cur_h,
            "everyNthFrame": 1
        })
    );
    let init_shot = json!({
        "id": INIT_SHOT_CMD_ID,
        "method": "Page.captureScreenshot",
        "params": { "format": "jpeg", "quality": cur_q }
    });
    let _ = cdp_ws.send(CdpWsMessage::Text(init_shot.to_string().into())).await;

    let _ = send_client_json(
        &mut client,
        &json!({
            "type": "ready",
            "tab_id": q.tab_id,
            "width": cur_w,
            "height": cur_h,
            "quality": cur_q,
            "mobile": cur_mobile
        }),
    )
    .await;

    let mut pending_nav: HashMap<u64, bool> = HashMap::new();

    loop {
        tokio::select! {
            biased;
            c_msg = client.recv() => {
                let Some(Ok(frame)) = c_msg else {
                    break;
                };
                match frame {
                    AxumWsMessage::Text(txt) => {
                        let Ok(cmd) = serde_json::from_str::<Value>(&txt) else { continue };
                        let kind = cmd.get("type").and_then(Value::as_str).unwrap_or("");
                        match kind {
                            "mouse" => {
                                if let Some((m, p)) = build_mouse_cdp_cmd(&cmd) {
                                    cdp_send!(m, p);
                                }
                            }
                            "key" => {
                                if let Some((m, p)) = build_key_cdp_cmd(&cmd) {
                                    cdp_send!(m, p);
                                }
                            }
                            "insert_text" => {
                                let text = cmd.get("text").and_then(Value::as_str).unwrap_or("");
                                if !text.is_empty() {
                                    cdp_send!("Input.insertText", json!({ "text": text }));
                                }
                            }
                            "navigate" => {
                                let url = normalize_nav_url(cmd.get("url").and_then(Value::as_str).unwrap_or(""));
                                cdp_send!("Page.navigate", json!({ "url": url }));
                            }
                            "reload" => {
                                cdp_send!("Page.reload", json!({ "ignoreCache": false }));
                            }
                            "back" => {
                                pending_nav.insert(NAV_BACK_CMD_ID, true);
                                let req = json!({ "id": NAV_BACK_CMD_ID, "method": "Page.getNavigationHistory", "params": {} });
                                let _ = cdp_ws.send(CdpWsMessage::Text(req.to_string().into())).await;
                            }
                            "forward" => {
                                pending_nav.insert(NAV_FWD_CMD_ID, false);
                                let req = json!({ "id": NAV_FWD_CMD_ID, "method": "Page.getNavigationHistory", "params": {} });
                                let _ = cdp_ws.send(CdpWsMessage::Text(req.to_string().into())).await;
                            }
                            "resize" => {
                                cur_w = cmd.get("width").and_then(Value::as_u64).unwrap_or(cur_w as u64).clamp(320, 2560) as u32;
                                cur_h = cmd.get("height").and_then(Value::as_u64).unwrap_or(cur_h as u64).clamp(320, 1600) as u32;
                                let mobile = cmd.get("mobile").and_then(Value::as_bool).unwrap_or(false);
                                cdp_send!("Page.stopScreencast", json!({}));
                                cdp_send!(
                                    "Emulation.setDeviceMetricsOverride",
                                    json!({ "width": cur_w, "height": cur_h, "deviceScaleFactor": 1, "mobile": mobile })
                                );
                                cdp_send!(
                                    "Page.startScreencast",
                                    json!({ "format": "jpeg", "quality": cur_q, "maxWidth": cur_w, "maxHeight": cur_h, "everyNthFrame": 1 })
                                );
                                let req = json!({
                                    "id": MANUAL_SHOT_CMD_ID,
                                    "method": "Page.captureScreenshot",
                                    "params": { "format": "jpeg", "quality": cur_q }
                                });
                                let _ = cdp_ws.send(CdpWsMessage::Text(req.to_string().into())).await;
                            }
                            "snapshot" => {
                                let req = json!({
                                    "id": MANUAL_SHOT_CMD_ID,
                                    "method": "Page.captureScreenshot",
                                    "params": { "format": "jpeg", "quality": cur_q }
                                });
                                let _ = cdp_ws.send(CdpWsMessage::Text(req.to_string().into())).await;
                            }
                            "ping" => {
                                if !send_client_json(&mut client, &json!({ "type": "pong" })).await {
                                    break;
                                }
                            }
                            _ => {}
                        }
                    }
                    AxumWsMessage::Close(_) => break,
                    AxumWsMessage::Ping(p) => {
                        let _ = client.send(AxumWsMessage::Pong(p)).await;
                    }
                    _ => {}
                }
            }
            d_msg = cdp_ws.next() => {
                let Some(Ok(frame)) = d_msg else {
                    warn!(tab_id = %q.tab_id, "Chrome CDP 连接已断开");
                    let _ = send_client_json(&mut client, &json!({ "type": "error", "error": "Chrome CDP 连接已断开" })).await;
                    break;
                };
                let CdpWsMessage::Text(txt) = frame else {
                    if matches!(frame, CdpWsMessage::Close(_)) {
                        break;
                    }
                    continue;
                };
                let Ok(val) = serde_json::from_str::<Value>(&txt) else { continue };

                // 处理特定响应（首帧截图 / 手动抓帧 / 前进后退历史）
                if let Some(resp_id) = val.get("id").and_then(Value::as_u64) {
                    if resp_id == INIT_SHOT_CMD_ID || resp_id == MANUAL_SHOT_CMD_ID {
                        if let Some(data) = val.pointer("/result/data").and_then(Value::as_str)
                            && !data.is_empty()
                        {
                            let ok = send_client_json(
                                &mut client,
                                &json!({
                                    "type": "frame",
                                    "data": data,
                                    "width": cur_w,
                                    "height": cur_h
                                }),
                            )
                            .await;
                            if !ok {
                                break;
                            }
                        }
                        continue;
                    }
                    if let Some(is_back) = pending_nav.remove(&resp_id)
                        && let Some(hist) = val.get("result")
                        && let Some(entry_id) = pick_history_entry(hist, is_back)
                    {
                        cdp_send!("Page.navigateToHistoryEntry", json!({ "entryId": entry_id }));
                    }
                    continue;
                }

                // 处理 CDP 异步事件
                let method = val.get("method").and_then(Value::as_str).unwrap_or("");
                match method {
                    "Page.screencastFrame" => {
                        let params = val.get("params").unwrap_or(&Value::Null);
                        if let Some(sid) = params.get("sessionId").and_then(Value::as_u64) {
                            cdp_send!("Page.screencastFrameAck", json!({ "sessionId": sid }));
                        }
                        if let Some(data) = params.get("data").and_then(Value::as_str) {
                            let mw = params
                                .pointer("/metadata/deviceWidth")
                                .and_then(Value::as_u64)
                                .unwrap_or(cur_w as u64);
                            let mh = params
                                .pointer("/metadata/deviceHeight")
                                .and_then(Value::as_u64)
                                .unwrap_or(cur_h as u64);
                            let ok = send_client_json(
                                &mut client,
                                &json!({
                                    "type": "frame",
                                    "data": data,
                                    "width": mw,
                                    "height": mh
                                }),
                            )
                            .await;
                            if !ok {
                                break;
                            }
                        }
                    }
                    "Page.frameNavigated" => {
                        let is_top = val.pointer("/params/frame/parentId").is_none();
                        if is_top
                            && let Some(u) = val.pointer("/params/frame/url").and_then(Value::as_str)
                        {
                            let _ = send_client_json(&mut client, &json!({ "type": "nav", "url": u })).await;
                        }
                    }
                    _ => {}
                }
            }
        }
    }

    // 断开清理：停止推流并恢复默认视口，不污染 Agent 自动化脚本
    let _ = cdp_ws
        .send(CdpWsMessage::Text(
            json!({ "id": 999_991, "method": "Page.stopScreencast", "params": {} })
                .to_string()
                .into(),
        ))
        .await;
    let _ = cdp_ws
        .send(CdpWsMessage::Text(
            json!({ "id": 999_992, "method": "Emulation.clearDeviceMetricsOverride", "params": {} })
                .to_string()
                .into(),
        ))
        .await;
    let _ = cdp_ws.close(None).await;
    debug!(tab_id = %q.tab_id, "共用浏览器 WS 已断开并清理 Screencast 与视口覆写");
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validate_cdp_url_allows_local_and_private_only() {
        assert!(validate_cdp_url("http://127.0.0.1:9222").is_ok());
        assert!(validate_cdp_url("http://localhost:9222/").is_ok());
        assert!(validate_cdp_url("http://192.168.1.50:9222").is_ok());
        assert!(validate_cdp_url("http://10.0.0.5:9222").is_ok());
        assert!(validate_cdp_url("http://[::1]:9222").is_ok());

        assert!(validate_cdp_url("http://example.com:9222").is_err());
        assert!(validate_cdp_url("http://8.8.8.8:9222").is_err());
        assert!(validate_cdp_url("ftp://127.0.0.1:9222").is_err());
        assert!(validate_cdp_url("not-a-url").is_err());
    }

    #[test]
    fn normalize_nav_url_handles_schemes_and_blank() {
        assert_eq!(normalize_nav_url(""), "about:blank");
        assert_eq!(normalize_nav_url("  "), "about:blank");
        assert_eq!(normalize_nav_url("example.com"), "https://example.com");
        assert_eq!(normalize_nav_url("http://localhost:8080"), "http://localhost:8080");
        assert_eq!(normalize_nav_url("chrome://version"), "chrome://version");
        assert_eq!(normalize_nav_url("about:blank"), "about:blank");
    }

    #[test]
    fn rewrite_ws_url_replaces_host_and_port() {
        let out = rewrite_ws_url(
            "ws://127.0.0.1:9333/devtools/page/ABC123",
            "http://192.168.1.10:9222",
        )
        .unwrap();
        assert_eq!(out, "ws://192.168.1.10:9222/devtools/page/ABC123");

        let out_tls = rewrite_ws_url(
            "ws://localhost:9222/devtools/browser/XYZ",
            "https://127.0.0.1:9443",
        )
        .unwrap();
        assert_eq!(out_tls, "wss://127.0.0.1:9443/devtools/browser/XYZ");
    }
}
