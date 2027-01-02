//! 原生 Tencent QQ 官方 Bot API v2 通道（Rust tokio-tungstenite）：
//! - OAuth AppAccessToken 自动提前刷新
//! - 严格心跳 ACK 看门狗（连续 2 次丢 ACK 立刻主动断开并指数退避重连，彻底淘汰外部 qq-ws-watchdog.timer）
//! - 支持 RESUME 序列号续传、C2C 与群 @ 消息接收、图片直通主模型原生视觉输入、语音条走 ASR、以及防重复 msg_seq 气泡发送。

use anyhow::{Context, Result, anyhow};
use async_trait::async_trait;
use base64::Engine;
use base64::engine::general_purpose::STANDARD as B64;
use cheshire_companion::{CompanionRuntime, OutboundSink};
use cheshire_core::config::QqBotChannelConfig;
use cheshire_core::kv_prompt::parse_timezone_offset_secs;
use cheshire_core::{
    ConfigStore, InboundAttachment, InboundMessage, KnownUserRecord, MessageRefRecord,
    MessageRefStore, QuotedMessage, Role,
};
use chrono::{FixedOffset, Utc};
use futures_util::{SinkExt, StreamExt};
use reqwest::Client;
use serde_json::{Value, json};
use std::collections::{HashMap, HashSet};
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};
use tokio::sync::Mutex;
use tokio_tungstenite::tungstenite::Message as WsMessage;
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn};
use uuid::Uuid;

const TOKEN_URL: &str = "https://bots.qq.com/app/getAppAccessToken";
const PROD_API_BASE: &str = "https://api.sgroup.qq.com";
const SANDBOX_API_BASE: &str = "https://sandbox.api.sgroup.qq.com";

const DEDUP_WINDOW: Duration = Duration::from_secs(15);
const DEDUP_MAX_SIZE: usize = 1024;

#[derive(Clone)]
pub struct QqBotHandle {
    config: Arc<ConfigStore>,
    http: Client,
    ref_store: Arc<dyn MessageRefStore>,
    token_cache: Arc<Mutex<Option<(String, Instant)>>>,
    msg_seqs: Arc<Mutex<HashMap<String, u32>>>,
    /// 缓存机器人自身标识集合（来自 READY.user 与 mentions[].is_you == true）
    self_ids: Arc<Mutex<HashSet<String>>>,
    /// 入站 msg_id 短窗口去重缓存（防 GROUP_AT 与 GROUP_MESSAGE 双推）
    seen_msg_ids: Arc<Mutex<HashMap<String, Instant>>>,
}

impl QqBotHandle {
    pub fn new(
        config: Arc<ConfigStore>,
        http: Client,
        ref_store: Arc<dyn MessageRefStore>,
    ) -> Self {
        Self {
            config,
            http,
            ref_store,
            token_cache: Arc::new(Mutex::new(None)),
            msg_seqs: Arc::new(Mutex::new(HashMap::new())),
            self_ids: Arc::new(Mutex::new(HashSet::new())),
            seen_msg_ids: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    pub async fn learn_self_id(&self, id: &str) {
        let t = id.trim();
        if t.is_empty() {
            return;
        }
        let mut set = self.self_ids.lock().await;
        if set.insert(t.to_string()) {
            debug!(self_id = %t, "已学习 QQBot 自身标识");
        }
    }

    pub async fn learn_self_ids_from_mentions(&self, d: &Value) {
        let Some(arr) = d.get("mentions").and_then(Value::as_array) else {
            return;
        };
        let mut set = self.self_ids.lock().await;
        for m in arr {
            if m.get("is_you").and_then(Value::as_bool) != Some(true) {
                continue;
            }
            for key in ["member_openid", "user_openid", "id"] {
                if let Some(uid) = m.get(key).and_then(Value::as_str).map(str::trim)
                    && !uid.is_empty()
                {
                    set.insert(uid.to_string());
                }
            }
        }
    }

    pub async fn self_ids_snapshot(&self) -> HashSet<String> {
        self.self_ids.lock().await.clone()
    }

    pub async fn is_duplicate_msg(&self, msg_id: &str) -> bool {
        let mid = msg_id.trim();
        if mid.is_empty() {
            return false;
        }
        let now = Instant::now();
        let mut map = self.seen_msg_ids.lock().await;
        if let Some(prev) = map.get(mid)
            && now.duration_since(*prev) < DEDUP_WINDOW
        {
            return true;
        }
        if map.len() >= DEDUP_MAX_SIZE {
            map.retain(|_, ts| now.duration_since(*ts) < DEDUP_WINDOW);
            if map.len() >= DEDUP_MAX_SIZE {
                map.clear();
            }
        }
        map.insert(mid.to_string(), now);
        false
    }

    async fn record_outbound_ref(
        &self,
        session_id: &str,
        content: &str,
        attachments_summary: &str,
        resp_body: &str,
    ) {
        let Ok(val) = serde_json::from_str::<Value>(resp_body) else {
            return;
        };
        let ref_idx = val
            .pointer("/ext_info/ref_idx")
            .or_else(|| val.pointer("/message/ext_info/ref_idx"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty());
        let message_id = val
            .get("id")
            .or_else(|| val.pointer("/message/id"))
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim();
        let Some(key) = ref_idx.or(if message_id.is_empty() {
            None
        } else {
            Some(message_id)
        }) else {
            return;
        };
        let cfg = self.config.snapshot().await;
        let clipped: String = content.trim().chars().take(1500).collect();
        let rec = MessageRefRecord {
            ref_idx: key.to_string(),
            message_id: message_id.to_string(),
            session_id: session_id.to_string(),
            sender_id: cfg.channels.qqbot.app_id.clone(),
            sender_name: Some(cfg.agent.name.clone()),
            is_bot: true,
            content: clipped,
            attachments_summary: attachments_summary.to_string(),
            created_at: Utc::now(),
        };
        if let Err(err) = self.ref_store.upsert_message_ref(&rec).await {
            debug!(error = %err, "记录出站 QQ 引用索引失败");
        }
    }

    async fn api_base(&self) -> &'static str {
        if self.config.snapshot().await.channels.qqbot.sandbox {
            SANDBOX_API_BASE
        } else {
            PROD_API_BASE
        }
    }

    /// 获取或刷新 QQBot AccessToken（有效期前 120s 自动续期）
    pub async fn access_token(&self) -> Result<String> {
        {
            let guard = self.token_cache.lock().await;
            if let Some((tok, exp)) = guard.as_ref()
                && Instant::now() < *exp
            {
                return Ok(tok.clone());
            }
        }
        let cfg = self.config.snapshot().await.channels.qqbot;
        if cfg.app_id.trim().is_empty() || cfg.client_secret.trim().is_empty() {
            return Err(anyhow!("qqbot 缺少 app_id 或 client_secret"));
        }
        let resp = self
            .http
            .post(TOKEN_URL)
            .timeout(Duration::from_secs(15))
            .json(&json!({
                "appId": cfg.app_id,
                "clientSecret": cfg.client_secret
            }))
            .send()
            .await
            .context("请求 QQBot AccessToken 失败")?;
        let status = resp.status();
        let body: Value = resp.json().await.context("解析 QQBot Token 响应失败")?;
        if !status.is_success() {
            return Err(anyhow!("QQBot Token 接口返回 {status}: {body}"));
        }
        let token = body
            .get("access_token")
            .and_then(Value::as_str)
            .ok_or_else(|| anyhow!("Token 响应缺少 access_token: {body}"))?
            .to_string();
        let expires_in = body
            .get("expires_in")
            .and_then(|v| v.as_u64().or_else(|| v.as_str().and_then(|s| s.parse().ok())))
            .unwrap_or(7200);
        let refresh_after = expires_in.saturating_sub(120).max(60);
        let mut guard = self.token_cache.lock().await;
        *guard = Some((token.clone(), Instant::now() + Duration::from_secs(refresh_after)));
        Ok(token)
    }

    async fn next_msg_seq(&self, msg_id: &str) -> u32 {
        let mut map = self.msg_seqs.lock().await;
        if map.len() > 2000 {
            map.clear();
        }
        let entry = map.entry(msg_id.to_string()).or_insert(0);
        *entry = entry.saturating_add(1);
        *entry
    }

    async fn fetch_gateway_url(&self) -> Result<String> {
        let tok = self.access_token().await?;
        let base = self.api_base().await;
        let resp = self
            .http
            .get(format!("{base}/gateway"))
            .header("Authorization", format!("QQBot {tok}"))
            .timeout(Duration::from_secs(15))
            .send()
            .await?;
        let status = resp.status();
        let val: Value = resp.json().await?;
        if !status.is_success() {
            return Err(anyhow!("获取 QQBot Gateway 失败 ({status}): {val}"));
        }
        val.get("url")
            .and_then(Value::as_str)
            .map(ToString::to_string)
            .ok_or_else(|| anyhow!("Gateway 响应缺少 url: {val}"))
    }
}

#[async_trait]
impl OutboundSink for QqBotHandle {
    async fn send_text(&self, session_id: &str, text: &str, reply_meta: &Value) -> Result<()> {
        let tok = self.access_token().await?;
        let base = self.api_base().await;
        let (endpoint, msg_id) = resolve_qq_target(base, session_id, reply_meta)?;

        let mut payload = json!({
            "content": text,
            "msg_type": 0,
        });
        if let Some(mid) = msg_id {
            let seq = self.next_msg_seq(&mid).await;
            payload["msg_id"] = Value::String(mid);
            payload["msg_seq"] = Value::Number(seq.into());
        }

        let resp = self
            .http
            .post(&endpoint)
            .header("Authorization", format!("QQBot {tok}"))
            .timeout(Duration::from_secs(20))
            .json(&payload)
            .send()
            .await?;
        let status = resp.status();
        let body = resp.text().await.unwrap_or_default();
        if !status.is_success() {
            return Err(anyhow!("QQBot 发送文本失败 ({status}): {body}"));
        }
        self.record_outbound_ref(session_id, text, "", &body).await;
        Ok(())
    }

    async fn send_voice(
        &self,
        session_id: &str,
        audio_bytes: Vec<u8>,
        _mime: &str,
        caption: &str,
        reply_meta: &Value,
    ) -> Result<()> {
        let tok = self.access_token().await?;
        let base = self.api_base().await;
        let (msg_endpoint, msg_id) = resolve_qq_target(base, session_id, reply_meta)?;
        let files_endpoint = msg_endpoint.replacen("/messages", "/files", 1);

        // QQ 官方语音要求 SILK/AMR/OGG；若系统装有 ffmpeg 则自动转为低码率 OGG，否则直传
        let upload_bytes = match convert_wav_to_ogg_if_possible(&audio_bytes).await {
            Some(ogg) => ogg,
            None => {
                warn!(
                    bytes = audio_bytes.len(),
                    "QQBot 语音转码 OGG 未成功或超时，回退直传原音频"
                );
                audio_bytes
            }
        };

        let upload_resp = self
            .http
            .post(&files_endpoint)
            .header("Authorization", format!("QQBot {tok}"))
            .timeout(Duration::from_secs(30))
            .json(&json!({
                "file_type": 3,
                "file_data": B64.encode(&upload_bytes),
                "srv_send_msg": false
            }))
            .send()
            .await?;
        let status = upload_resp.status();
        let upload_val: Value = upload_resp.json().await.unwrap_or(Value::Null);
        if !status.is_success() {
            return Err(anyhow!("QQBot 上传语音文件失败 ({status}): {upload_val}"));
        }
        let file_info = upload_val
            .get("file_info")
            .and_then(Value::as_str)
            .ok_or_else(|| anyhow!("QQBot 上传语音响应缺少 file_info: {upload_val}"))?;

        let mut payload = json!({
            "msg_type": 7,
            "media": { "file_info": file_info }
        });
        if let Some(mid) = msg_id {
            let seq = self.next_msg_seq(&mid).await;
            payload["msg_id"] = Value::String(mid);
            payload["msg_seq"] = Value::Number(seq.into());
        }

        let resp = self
            .http
            .post(&msg_endpoint)
            .header("Authorization", format!("QQBot {tok}"))
            .timeout(Duration::from_secs(20))
            .json(&payload)
            .send()
            .await?;
        let status = resp.status();
        let body = resp.text().await.unwrap_or_default();
        if !status.is_success() {
            return Err(anyhow!("QQBot 发送富媒体语音失败: {body}"));
        }
        let ref_text = if caption.trim().is_empty() {
            "[语音消息]".to_string()
        } else {
            format!("[语音消息] {}", caption.trim())
        };
        self.record_outbound_ref(session_id, &ref_text, "[voice]", &body)
            .await;
        Ok(())
    }

    async fn send_image(
        &self,
        session_id: &str,
        image_bytes: Vec<u8>,
        _mime: &str,
        caption: Option<&str>,
        reply_meta: &Value,
    ) -> Result<()> {
        let tok = self.access_token().await?;
        let base = self.api_base().await;
        let (msg_endpoint, msg_id) = resolve_qq_target(base, session_id, reply_meta)?;
        let files_endpoint = msg_endpoint.replacen("/messages", "/files", 1);

        // QQ 官方富媒体图片上传：file_type = 1
        let upload_resp = self
            .http
            .post(&files_endpoint)
            .header("Authorization", format!("QQBot {tok}"))
            .timeout(Duration::from_secs(30))
            .json(&json!({
                "file_type": 1,
                "file_data": B64.encode(&image_bytes),
                "srv_send_msg": false
            }))
            .send()
            .await?;
        let status = upload_resp.status();
        let upload_val: Value = upload_resp.json().await.unwrap_or(Value::Null);
        if !status.is_success() {
            return Err(anyhow!("QQBot 上传图片失败 ({status}): {upload_val}"));
        }
        let file_info = upload_val
            .get("file_info")
            .and_then(Value::as_str)
            .ok_or_else(|| anyhow!("QQBot 上传图片响应缺少 file_info: {upload_val}"))?;

        let mut payload = json!({
            "msg_type": 7,
            "media": { "file_info": file_info }
        });
        if let Some(cap) = caption
            && !cap.trim().is_empty()
        {
            payload["content"] = Value::String(cap.trim().to_string());
        }
        if let Some(mid) = msg_id {
            let seq = self.next_msg_seq(&mid).await;
            payload["msg_id"] = Value::String(mid);
            payload["msg_seq"] = Value::Number(seq.into());
        }

        let resp = self
            .http
            .post(&msg_endpoint)
            .header("Authorization", format!("QQBot {tok}"))
            .timeout(Duration::from_secs(20))
            .json(&payload)
            .send()
            .await?;
        let status = resp.status();
        let body = resp.text().await.unwrap_or_default();
        if !status.is_success() {
            return Err(anyhow!("QQBot 发送富媒体图片失败: {body}"));
        }
        let ref_text = match caption {
            Some(c) if !c.trim().is_empty() => format!("[图片] {}", c.trim()),
            _ => "[图片]".to_string(),
        };
        self.record_outbound_ref(session_id, &ref_text, "[image]", &body)
            .await;
        Ok(())
    }
}

fn resolve_qq_target(base: &str, session_id: &str, reply_meta: &Value) -> Result<(String, Option<String>)> {
    let msg_id = reply_meta
        .get("msg_id")
        .and_then(Value::as_str)
        .map(ToString::to_string);

    if let Some(group_openid) = reply_meta
        .get("group_openid")
        .and_then(Value::as_str)
        .or_else(|| session_id.strip_prefix("qqbot:group:"))
    {
        return Ok((format!("{base}/v2/groups/{group_openid}/messages"), msg_id));
    }
    if let Some(openid) = reply_meta
        .get("openid")
        .and_then(Value::as_str)
        .or_else(|| session_id.strip_prefix("qqbot:c2c:"))
    {
        return Ok((format!("{base}/v2/users/{openid}/messages"), msg_id));
    }
    Err(anyhow!("无法从 session_id={session_id} 解析 QQBot 目标"))
}

async fn convert_wav_to_ogg_if_possible(wav: &[u8]) -> Option<Vec<u8>> {
    use tokio::io::AsyncWriteExt;
    if wav.starts_with(b"OggS")
        || wav.starts_with(b"\x02#!SILK")
        || wav.starts_with(b"#!SILK")
        || wav.starts_with(b"#!AMR")
    {
        return Some(wav.to_vec());
    }
    let mut child = tokio::process::Command::new("ffmpeg")
        .args([
            "-hide_banner",
            "-loglevel",
            "error",
            "-i",
            "pipe:0",
            "-c:a",
            "libopus",
            "-b:a",
            "24k",
            "-f",
            "ogg",
            "pipe:1",
        ])
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .ok()?;
    let stdin = child.stdin.take();
    let input = wav.to_vec();
    // 并发写 stdin 并抽干 stdout，避免长音频撑满 64KB 管道缓冲区造成死锁
    let out = tokio::time::timeout(Duration::from_secs(20), async move {
        let write_fut = async move {
            if let Some(mut s) = stdin {
                let _ = s.write_all(&input).await;
                let _ = s.shutdown().await;
                drop(s);
            }
        };
        let (_, wait_res) = tokio::join!(write_fut, child.wait_with_output());
        wait_res
    })
    .await
    .ok()?
    .ok()?;
    if out.status.success() && !out.stdout.is_empty() {
        Some(out.stdout)
    } else {
        None
    }
}

/// 启动原生 QQBot Gateway 后台长连接任务（含心跳 ACK 看门狗与自动 RESUME 重连）
pub async fn spawn_qqbot(
    runtime: Arc<CompanionRuntime>,
    ref_store: Arc<dyn MessageRefStore>,
    shutdown: CancellationToken,
) -> Option<QqBotHandle> {
    let cfg = runtime.config().snapshot().await;
    if !cfg.channels.qqbot.enabled {
        return None;
    }
    let handle = QqBotHandle::new(
        Arc::clone(runtime.config()),
        runtime.engine().llm().http().clone(),
        ref_store,
    );
    runtime
        .register_sink("qqbot", Arc::new(handle.clone()))
        .await;

    let run_handle = handle.clone();
    tokio::spawn(async move {
        qqbot_gateway_supervisor(run_handle, runtime, shutdown).await;
    });
    Some(handle)
}

async fn qqbot_gateway_supervisor(
    bot: QqBotHandle,
    runtime: Arc<CompanionRuntime>,
    shutdown: CancellationToken,
) {
    let mut session_id: Option<String> = None;
    let last_seq = Arc::new(AtomicU64::new(0));
    let mut backoff_secs = 2u64;
    let mut first_connect = true;

    loop {
        if shutdown.is_cancelled() {
            break;
        }
        let cfg = runtime.config().snapshot().await.channels.qqbot;
        if !cfg.enabled {
            tokio::select! {
                _ = shutdown.cancelled() => break,
                _ = tokio::time::sleep(Duration::from_secs(10)) => continue,
            }
        }

        let res = run_qqbot_session(
            &bot,
            &runtime,
            &cfg,
            &mut session_id,
            Arc::clone(&last_seq),
            shutdown.clone(),
            !first_connect,
        )
        .await;
        first_connect = false;

        runtime
            .engine()
            .telemetry()
            .set_qqbot_status(false, true, format!("断开重连中: {res:?}"))
            .await;

        match res {
            Ok(ResetAction::ReconnectResume) => {
                backoff_secs = 2;
            }
            Ok(ResetAction::ResetSession) => {
                session_id = None;
                last_seq.store(0, Ordering::SeqCst);
                backoff_secs = 3;
            }
            Err(err) => {
                warn!("QQBot WS 会话异常结束（将在 {backoff_secs}s 后重连）: {err:#}");
                backoff_secs = (backoff_secs * 2).min(30);
            }
        }

        tokio::select! {
            _ = shutdown.cancelled() => break,
            _ = tokio::time::sleep(Duration::from_secs(backoff_secs)) => {}
        }
    }
}

#[derive(Debug)]
enum ResetAction {
    ReconnectResume,
    ResetSession,
}

async fn run_qqbot_session(
    bot: &QqBotHandle,
    runtime: &Arc<CompanionRuntime>,
    cfg: &QqBotChannelConfig,
    session_id: &mut Option<String>,
    last_seq: Arc<AtomicU64>,
    shutdown: CancellationToken,
    is_reconnect: bool,
) -> Result<ResetAction> {
    let gw_url = bot.fetch_gateway_url().await?;
    let token = bot.access_token().await?;
    info!(url = %gw_url, resume = session_id.is_some(), "正在连接 QQBot WebSocket Gateway");

    let (ws, _) = tokio_tungstenite::connect_async(&gw_url)
        .await
        .context("连接 QQBot WS 失败")?;
    let (mut write, mut read) = ws.split();

    let ack_received = Arc::new(AtomicBool::new(true));
    let mut missed_acks = 0u32;
    let mut hb_interval_ms = 41_250u64;
    let init_dur = Duration::from_millis(hb_interval_ms);
    let mut hb_ticker = tokio::time::interval_at(tokio::time::Instant::now() + init_dur, init_dur);
    hb_ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut identified = false;

    loop {
        tokio::select! {
            biased;
            _ = shutdown.cancelled() => {
                let _ = write.close().await;
                return Ok(ResetAction::ReconnectResume);
            }
            _ = hb_ticker.tick(), if identified => {
                if !ack_received.swap(false, Ordering::SeqCst) {
                    missed_acks += 1;
                    warn!(missed_acks, "QQBot Gateway 心跳未收到 ACK");
                    if missed_acks >= 2 {
                        return Err(anyhow!("连续 {missed_acks} 次心跳丢 ACK，判定连接假死，主动断线重连"));
                    }
                } else {
                    missed_acks = 0;
                }
                let seq = last_seq.load(Ordering::SeqCst);
                let d_val = if seq == 0 { Value::Null } else { Value::Number(seq.into()) };
                let hb = json!({ "op": 1, "d": d_val });
                write.send(WsMessage::Text(hb.to_string().into())).await?;
            }
            frame = read.next() => {
                let Some(frame) = frame else {
                    return Ok(ResetAction::ReconnectResume);
                };
                let msg = frame.context("读取 QQBot WS 帧失败")?;
                let text = match msg {
                    WsMessage::Text(t) => t.to_string(),
                    WsMessage::Ping(p) => {
                        let _ = write.send(WsMessage::Pong(p)).await;
                        continue;
                    }
                    WsMessage::Close(c) => {
                        warn!("QQBot WS 收到 Close 帧: {c:?}");
                        return Ok(ResetAction::ReconnectResume);
                    }
                    _ => continue,
                };

                let Ok(val) = serde_json::from_str::<Value>(&text) else { continue };
                if let Some(s) = val.get("s").and_then(Value::as_u64) {
                    last_seq.store(s, Ordering::SeqCst);
                }
                let op = val.get("op").and_then(Value::as_u64).unwrap_or(99);
                match op {
                    10 => {
                        // Hello（首次心跳须延后一个间隔，避免 t=0 立刻触发产生虚假 missed_acks=1）
                        if let Some(iv) = val.get("d").and_then(|d| d.get("heartbeat_interval")).and_then(Value::as_u64) {
                            hb_interval_ms = iv.clamp(5_000, 90_000);
                        }
                        let iv_dur = Duration::from_millis(hb_interval_ms);
                        hb_ticker = tokio::time::interval_at(tokio::time::Instant::now() + iv_dur, iv_dur);
                        hb_ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
                        let auth_frame = if let Some(sid) = session_id.as_ref() {
                            json!({
                                "op": 6,
                                "d": {
                                    "token": format!("QQBot {token}"),
                                    "session_id": sid,
                                    "seq": last_seq.load(Ordering::SeqCst)
                                }
                            })
                        } else {
                            json!({
                                "op": 2,
                                "d": {
                                    "token": format!("QQBot {token}"),
                                    "intents": cfg.intents,
                                    "shard": [0, 1],
                                    "properties": {
                                        "$os": "linux",
                                        "$browser": "cheshire-harness",
                                        "$device": "cheshire-harness"
                                    }
                                }
                            })
                        };
                        write.send(WsMessage::Text(auth_frame.to_string().into())).await?;
                        identified = true;
                        ack_received.store(true, Ordering::SeqCst);
                    }
                    11 => {
                        // Heartbeat ACK
                        ack_received.store(true, Ordering::SeqCst);
                        missed_acks = 0;
                        debug!("收到 QQBot 心跳 ACK");
                    }
                    7 => {
                        info!("QQBot 要求 Reconnect，准备 RESUME 重连");
                        return Ok(ResetAction::ReconnectResume);
                    }
                    9 => {
                        warn!("QQBot 返回 Invalid Session，清空 session_id 重新 Identify");
                        return Ok(ResetAction::ResetSession);
                    }
                    0 => {
                        let t = val.get("t").and_then(Value::as_str).unwrap_or("");
                        let d = val.get("d").cloned().unwrap_or(Value::Null);
                        match t {
                            "READY" => {
                                if let Some(sid) = d.get("session_id").and_then(Value::as_str) {
                                    *session_id = Some(sid.to_string());
                                }
                                for ptr in ["/user/id", "/user/member_openid", "/user/user_openid"] {
                                    if let Some(uid) = d.pointer(ptr).and_then(Value::as_str) {
                                        bot.learn_self_id(uid).await;
                                    }
                                }
                                info!("QQBot Gateway READY（心跳间隔 {hb_interval_ms}ms）");
                                runtime
                                    .engine()
                                    .telemetry()
                                    .set_qqbot_status(true, is_reconnect, "READY".into())
                                    .await;
                            }
                            "RESUMED" => {
                                info!("QQBot Gateway RESUMED 成功");
                                runtime
                                    .engine()
                                    .telemetry()
                                    .set_qqbot_status(true, is_reconnect, "RESUMED".into())
                                    .await;
                            }
                            "C2C_MESSAGE_CREATE" => {
                                dispatch_qq_c2c(bot, runtime, cfg, &d).await;
                            }
                            "GROUP_AT_MESSAGE_CREATE" => {
                                dispatch_qq_group(bot, runtime, cfg, &d, true).await;
                            }
                            "GROUP_MESSAGE_CREATE" => {
                                dispatch_qq_group(bot, runtime, cfg, &d, false).await;
                            }
                            other => {
                                debug!(event = %other, "忽略未订阅 QQBot 事件");
                            }
                        }
                    }
                    _ => {}
                }
            }
        }
    }
}

async fn dispatch_qq_c2c(
    bot: &QqBotHandle,
    runtime: &Arc<CompanionRuntime>,
    cfg: &QqBotChannelConfig,
    d: &Value,
) {
    let openid = d["author"]["user_openid"]
        .as_str()
        .or_else(|| d["author"]["id"].as_str())
        .unwrap_or("")
        .to_string();
    if openid.is_empty() {
        return;
    }
    if cfg.dm_policy == "allowlist"
        && !cfg.allow_from.is_empty()
        && !cfg.allow_from.iter().any(|a| a == &openid || a == "*")
    {
        debug!(openid = %openid, "拦截非白名单私聊消息");
        return;
    }
    let msg_id = d["id"].as_str().unwrap_or("").to_string();
    if bot.is_duplicate_msg(&msg_id).await {
        debug!(msg_id = %msg_id, "跳过重复入站 QQ 私聊消息");
        return;
    }
    let content = decode_qq_face_tags(d["content"].as_str().unwrap_or("").trim());
    let session_id = format!("qqbot:c2c:{openid}");
    let full_cfg = runtime.config().snapshot().await;
    let (msg_idx, ref_msg_idx) = parse_qq_ref_indices(d);
    let self_att_summary = summarize_raw_qq_attachments(d.get("attachments"));

    record_inbound_ref(
        &bot.ref_store,
        msg_idx.as_deref(),
        &msg_id,
        &session_id,
        &openid,
        None,
        &content,
        &self_att_summary,
    )
    .await;

    record_qq_user(runtime, &openid, None, None, &content).await;
    let (quote, mut quoted_attachments) = resolve_qq_quote(
        bot,
        cfg,
        &session_id,
        d,
        ref_msg_idx.as_deref(),
    )
    .await;
    let mut attachments = extract_qq_attachments(
        &bot.http,
        cfg,
        &full_cfg.agent.workspace,
        &full_cfg.agent.timezone,
        d,
    )
    .await;
    if !quoted_attachments.is_empty() {
        quoted_attachments.extend(attachments);
        attachments = quoted_attachments;
    }

    let mut reply_meta = json!({ "kind": "c2c", "openid": openid, "msg_id": msg_id });
    if let Some(ref rk) = ref_msg_idx {
        reply_meta["ref_msg_idx"] = Value::String(rk.clone());
    }

    let inbound = InboundMessage {
        id: if msg_id.is_empty() { Uuid::new_v4().to_string() } else { msg_id.clone() },
        channel: "qqbot".into(),
        session_id,
        sender_id: openid.clone(),
        sender_name: None,
        text: content,
        attachments,
        reply_meta,
        quote,
        bypass_debounce: false,
        timestamp: Utc::now(),
    };
    let _ = runtime.submit(inbound).await;
}

async fn dispatch_qq_group(
    bot: &QqBotHandle,
    runtime: &Arc<CompanionRuntime>,
    cfg: &QqBotChannelConfig,
    d: &Value,
    is_at_event: bool,
) {
    let group_openid = d["group_openid"].as_str().unwrap_or("").to_string();
    let member_openid = d["author"]["member_openid"].as_str().unwrap_or("unknown").to_string();
    if group_openid.is_empty() {
        return;
    }
    let session_id = format!("qqbot:group:{group_openid}");
    let msg_id = d["id"].as_str().unwrap_or("").to_string();
    if bot.is_duplicate_msg(&msg_id).await {
        debug!(group = %group_openid, msg_id = %msg_id, "跳过重复入站 QQ 群消息");
        return;
    }
    bot.learn_self_ids_from_mentions(d).await;
    let self_ids = bot.self_ids_snapshot().await;
    // 拦截自身回声（不拦截 author.bot == true，以保留同群其他同伴 Bot 的正常互动）
    let is_self_echo = d
        .pointer("/author/is_you")
        .and_then(Value::as_bool)
        .unwrap_or(false)
        || (!cfg.app_id.trim().is_empty() && member_openid == cfg.app_id.trim())
        || self_ids.contains(&member_openid);
    if is_self_echo {
        debug!(group = %group_openid, sender = %member_openid, "跳过 QQ 群自身回声消息");
        return;
    }

    let full_cfg = runtime.config().snapshot().await;
    let raw_content = decode_qq_face_tags(d["content"].as_str().unwrap_or("").trim());
    let (msg_idx, ref_msg_idx) = parse_qq_ref_indices(d);
    let self_att_summary = summarize_raw_qq_attachments(d.get("attachments"));
    let sender_nick = d
        .pointer("/author/username")
        .or_else(|| d.pointer("/author/nick"))
        .and_then(Value::as_str);

    let has_raw_atts = d
        .get("attachments")
        .and_then(Value::as_array)
        .is_some_and(|a| !a.is_empty());
    let has_extra_context = ref_msg_idx.is_some()
        || d.get("message_type").and_then(Value::as_u64) == Some(103)
        || d.get("msg_elements")
            .and_then(Value::as_array)
            .is_some_and(|a| !a.is_empty())
        || has_raw_atts;

    let (cleaned_content, humanized_for_ref) = normalize_qq_group_content(
        &raw_content,
        d,
        &cfg.app_id,
        &full_cfg.agent.name,
        &self_ids,
        has_extra_context,
    );

    // 即使该群消息未 @ 触发回复，也提前写入引用索引，以便后续有人引用它再 @ 机器人时能精准定位
    record_inbound_ref(
        &bot.ref_store,
        msg_idx.as_deref(),
        &msg_id,
        &session_id,
        &member_openid,
        sender_nick,
        &humanized_for_ref,
        &self_att_summary,
    )
    .await;

    if cfg.group_requires_mention(&group_openid)
        && !is_bot_mentioned(
            d,
            &raw_content,
            is_at_event,
            &cfg.app_id,
            &full_cfg.agent.name,
            &self_ids,
        )
    {
        debug!(group = %group_openid, "群消息未 @ 本机器人且该群开启 require_mention，跳过");
        return;
    }

    if !runtime
        .coordinator()
        .allow_group_message(&group_openid, &member_openid, &full_cfg.companion)
        .await
    {
        debug!(group = %group_openid, sender = %member_openid, "同伴 Bot 冷却窗口内跳过群回复以防抢话");
        return;
    }
    let (mentioned_ids, mentioned_names) =
        extract_qq_mentions(d, &raw_content, &cfg.app_id, &self_ids);
    record_qq_user(
        runtime,
        &member_openid,
        Some(&group_openid),
        sender_nick,
        &humanized_for_ref,
    )
    .await;
    for (uid, uname) in &mentioned_names {
        record_qq_user(runtime, uid, Some(&group_openid), uname.as_deref(), "").await;
    }

    let (quote, mut quoted_attachments) = resolve_qq_quote(
        bot,
        cfg,
        &session_id,
        d,
        ref_msg_idx.as_deref(),
    )
    .await;
    let mut attachments = extract_qq_attachments(
        &bot.http,
        cfg,
        &full_cfg.agent.workspace,
        &full_cfg.agent.timezone,
        d,
    )
    .await;
    if !quoted_attachments.is_empty() {
        quoted_attachments.extend(attachments);
        attachments = quoted_attachments;
    }

    let mut reply_meta = json!({
        "kind": "group",
        "group_openid": group_openid,
        "msg_id": msg_id,
        "mentioned_user_ids": mentioned_ids
    });
    if let Some(ref rk) = ref_msg_idx {
        reply_meta["ref_msg_idx"] = Value::String(rk.clone());
    }

    let inbound = InboundMessage {
        id: if msg_id.is_empty() { Uuid::new_v4().to_string() } else { msg_id.clone() },
        channel: "qqbot".into(),
        session_id,
        sender_id: member_openid,
        sender_name: sender_nick.map(ToString::to_string),
        text: cleaned_content,
        attachments,
        reply_meta,
        quote,
        bypass_debounce: false,
        timestamp: Utc::now(),
    };
    let _ = runtime.submit(inbound).await;
}

/// 从 QQ 官方 Bot v2 事件中解析 `msg_idx` 与 `ref_msg_idx`（对齐 @tencent-connect/qqbot-nodejs SDK）
fn parse_qq_ref_indices(d: &Value) -> (Option<String>, Option<String>) {
    let mut msg_idx: Option<String> = None;
    let mut ref_msg_idx: Option<String> = None;

    if let Some(ext) = d.pointer("/message_scene/ext").and_then(Value::as_array) {
        for item in ext {
            let Some(s) = item.as_str() else { continue };
            if let Some(v) = s.strip_prefix("msg_idx=").or_else(|| s.strip_prefix("msgIdx:")) {
                let t = v.trim();
                if !t.is_empty() {
                    msg_idx = Some(t.to_string());
                }
            } else if let Some(v) = s
                .strip_prefix("ref_msg_idx=")
                .or_else(|| s.strip_prefix("refMsgIdx:"))
            {
                let t = v.trim();
                if !t.is_empty() {
                    ref_msg_idx = Some(t.to_string());
                }
            }
        }
    }

    let msg_type = d.get("message_type").and_then(Value::as_u64);
    if msg_type == Some(103)
        && let Some(arr) = d.get("msg_elements").and_then(Value::as_array)
    {
        for el in arr {
            if let Some(v) = el.get("msg_idx").and_then(Value::as_str).map(str::trim)
                && !v.is_empty()
            {
                ref_msg_idx = Some(v.to_string());
                break;
            }
        }
    }

    if ref_msg_idx.is_none()
        && let Some(v) = d
            .pointer("/msg_elements/0/msg_idx")
            .and_then(Value::as_str)
            .map(str::trim)
        && !v.is_empty()
    {
        ref_msg_idx = Some(v.to_string());
    }

    if ref_msg_idx.is_none()
        && let Some(v) = d
            .pointer("/message_reference/message_id")
            .and_then(Value::as_str)
            .map(str::trim)
        && !v.is_empty()
    {
        ref_msg_idx = Some(v.to_string());
    }

    (msg_idx, ref_msg_idx)
}

fn summarize_raw_qq_attachments(atts: Option<&Value>) -> String {
    let Some(arr) = atts.and_then(Value::as_array) else {
        return String::new();
    };
    let mut parts = Vec::new();
    for a in arr {
        let ct = a
            .get("content_type")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim()
            .to_lowercase();
        let fname = a
            .get("filename")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty());
        let asr = a
            .get("asr_refer_text")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty());
        if ct.starts_with("audio/") || ct.contains("silk") || ct.contains("amr") {
            match asr {
                Some(t) => parts.push(format!("[语音: {t}]")),
                None => parts.push("[语音]".to_string()),
            }
        } else if ct.starts_with("image/") {
            match fname {
                Some(f) => parts.push(format!("[图片: {f}]")),
                None => parts.push("[图片]".to_string()),
            }
        } else if ct.starts_with("video/") {
            match fname {
                Some(f) => parts.push(format!("[视频: {f}]")),
                None => parts.push("[视频]".to_string()),
            }
        } else {
            parts.push(format!("[文件: {}]", fname.unwrap_or("attachment")));
        }
    }
    parts.join(" ")
}

#[allow(clippy::too_many_arguments)]
async fn record_inbound_ref(
    ref_store: &Arc<dyn MessageRefStore>,
    msg_idx: Option<&str>,
    msg_id: &str,
    session_id: &str,
    sender_id: &str,
    sender_name: Option<&str>,
    content: &str,
    attachments_summary: &str,
) {
    let key = msg_idx
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .or_else(|| {
            let m = msg_id.trim();
            if m.is_empty() { None } else { Some(m) }
        });
    let Some(key) = key else { return };
    let clipped: String = content.trim().chars().take(1500).collect();
    let rec = MessageRefRecord {
        ref_idx: key.to_string(),
        message_id: msg_id.trim().to_string(),
        session_id: session_id.to_string(),
        sender_id: sender_id.to_string(),
        sender_name: sender_name
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToString::to_string),
        is_bot: false,
        content: clipped,
        attachments_summary: attachments_summary.to_string(),
        created_at: Utc::now(),
    };
    if let Err(err) = ref_store.upsert_message_ref(&rec).await {
        debug!(error = %err, "记录入站 QQ 引用索引失败");
    }
}

async fn resolve_qq_quote(
    bot: &QqBotHandle,
    cfg: &QqBotChannelConfig,
    session_id: &str,
    d: &Value,
    ref_msg_idx: Option<&str>,
) -> (Option<QuotedMessage>, Vec<InboundAttachment>) {
    let msg_type = d.get("message_type").and_then(Value::as_u64);
    let el0 = d.pointer("/msg_elements/0");
    let has_elements = d
        .get("msg_elements")
        .and_then(Value::as_array)
        .is_some_and(|a| !a.is_empty());

    if ref_msg_idx.is_none() && msg_type != Some(103) && !has_elements {
        return (None, Vec::new());
    }

    let store_hit = match ref_msg_idx {
        Some(rk) => bot.ref_store.get_message_ref(rk).await.ok().flatten(),
        None => None,
    };

    let el_content = el0
        .and_then(|e| e.get("content"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(decode_qq_face_tags);
    let el_sender_name = el0
        .and_then(|e| e.get("author"))
        .and_then(|a| a.get("username").or_else(|| a.get("nick")))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToString::to_string);
    let el_sender_id = el0
        .and_then(|e| e.get("author"))
        .and_then(|a| {
            a.get("member_openid")
                .or_else(|| a.get("user_openid"))
                .or_else(|| a.get("id"))
        })
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToString::to_string);
    let el_att_summary = summarize_raw_qq_attachments(el0.and_then(|e| e.get("attachments")));

    let mut quoted_images = Vec::new();
    let mut quoted_image_note = false;
    if let Some(arr) = el0
        .and_then(|e| e.get("attachments"))
        .and_then(Value::as_array)
    {
        let max_bytes = cfg.max_attachment_bytes.max(1024 * 1024).min(10 * 1024 * 1024);
        for att in arr {
            if quoted_images.len() >= 2 {
                break;
            }
            let ct = att
                .get("content_type")
                .and_then(Value::as_str)
                .unwrap_or("")
                .trim()
                .to_lowercase();
            let fname = att
                .get("filename")
                .and_then(Value::as_str)
                .unwrap_or("quoted_image")
                .trim();
            let lower = fname.to_ascii_lowercase();
            let is_img = ct.starts_with("image/")
                || lower.ends_with(".png")
                || lower.ends_with(".jpg")
                || lower.ends_with(".jpeg")
                || lower.ends_with(".webp")
                || lower.ends_with(".gif");
            if !is_img {
                continue;
            }
            let Some(mut url) = att.get("url").and_then(Value::as_str).map(ToString::to_string)
            else {
                continue;
            };
            if url.starts_with("//") {
                url = format!("https:{url}");
            } else if !url.starts_with("http://") && !url.starts_with("https://") {
                url = format!("https://{url}");
            }
            if let Ok((bytes, resp_ct)) = download_bytes_capped(&bot.http, &url, max_bytes).await {
                let mime = if !ct.is_empty() {
                    ct
                } else if !resp_ct.is_empty() {
                    resp_ct
                } else {
                    "image/jpeg".to_string()
                };
                quoted_images.push(InboundAttachment::ImageBytes {
                    data: bytes,
                    mime,
                    filename: Some(sanitize_attachment_filename(fname, "image/jpeg")),
                });
                quoted_image_note = true;
            }
        }
    }

    let hist_hit = if store_hit.is_none()
        && let Some(ref c) = el_content
        && c.chars().count() >= 4
    {
        bot.ref_store
            .find_history_by_snippet(session_id, c)
            .await
            .ok()
            .flatten()
    } else {
        None
    };

    let (source, sender_id, sender_name, is_bot, timestamp, merged_content, store_att) =
        if let Some(hit) = store_hit {
            let best_content = match (&el_content, hit.content.trim()) {
                (Some(ec), sc) if !sc.is_empty() => {
                    if ec.chars().count() > sc.chars().count() {
                        Some(ec.clone())
                    } else {
                        Some(sc.to_string())
                    }
                }
                (Some(ec), _) => Some(ec.clone()),
                (None, sc) if !sc.is_empty() => Some(sc.to_string()),
                _ => None,
            };
            let src = if el_content.is_some() || !el_att_summary.is_empty() {
                "store+elements"
            } else {
                "store"
            };
            (
                src.to_string(),
                Some(hit.sender_id),
                hit.sender_name.or(el_sender_name),
                Some(hit.is_bot),
                Some(hit.created_at),
                best_content,
                hit.attachments_summary,
            )
        } else if el_content.is_some() || !el_att_summary.is_empty() {
            let (is_bot_opt, ts_opt, src) = if let Some(h) = hist_hit {
                (Some(h.role == Role::Assistant), Some(h.created_at), "elements+history")
            } else {
                (None, None, "elements")
            };
            (
                src.to_string(),
                el_sender_id,
                el_sender_name,
                is_bot_opt,
                ts_opt,
                el_content,
                String::new(),
            )
        } else {
            (
                "unresolved".to_string(),
                el_sender_id,
                el_sender_name,
                None,
                None,
                None,
                String::new(),
            )
        };

    let mut att_parts = Vec::new();
    if !store_att.trim().is_empty() {
        att_parts.push(store_att.trim().to_string());
    }
    if !el_att_summary.is_empty() && !att_parts.iter().any(|p| p == &el_att_summary) {
        att_parts.push(el_att_summary);
    }
    let mut attachments_summary = if att_parts.is_empty() {
        None
    } else {
        Some(att_parts.join(" "))
    };
    if quoted_image_note {
        let note = "（已附带被引用消息中的图片，仅作历史引用上下文参考）";
        attachments_summary = Some(match attachments_summary {
            Some(s) => format!("{s} {note}"),
            None => note.to_string(),
        });
    }

    let quote = QuotedMessage {
        ref_idx: ref_msg_idx.map(ToString::to_string),
        sender_id,
        sender_name,
        is_bot,
        content: merged_content,
        attachments_summary,
        timestamp,
        source,
    };

    info!(
        session_id = %session_id,
        ref_msg_idx = ?quote.ref_idx,
        msg_type = ?msg_type,
        source = %quote.source,
        is_bot = ?quote.is_bot,
        has_content = quote.content.is_some(),
        "已解析 QQ 引用消息上下文"
    );

    (Some(quote), quoted_images)
}

async fn record_qq_user(
    runtime: &Arc<CompanionRuntime>,
    user_id: &str,
    group_id: Option<&str>,
    observed_name: Option<&str>,
    snippet: &str,
) {
    let uid = user_id.trim();
    if uid.is_empty() || uid == "unknown" {
        return;
    }
    let Some(sec_store) = runtime.engine().security_store() else {
        return;
    };
    let clean_snip: String = snippet.trim().chars().take(80).collect();
    let rec = KnownUserRecord {
        user_id: uid.to_string(),
        channel: "qqbot".into(),
        last_group_id: group_id.map(ToString::to_string),
        observed_name: observed_name
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToString::to_string),
        alias: None,
        last_snippet: if clean_snip.is_empty() {
            None
        } else {
            Some(clean_snip)
        },
        last_seen_at: Utc::now(),
    };
    let _ = sec_store.upsert_known_user(&rec).await;
}

fn is_self_id(uid: &str, bot_app_id: &str, self_ids: &HashSet<String>) -> bool {
    let t = uid.trim();
    if t.is_empty() {
        return false;
    }
    (!bot_app_id.trim().is_empty() && t == bot_app_id.trim()) || self_ids.contains(t)
}

fn contains_inline_mention_of(content: &str, target_id: &str) -> bool {
    let id = target_id.trim();
    if id.is_empty() {
        return false;
    }
    content.contains(&format!("<@{id}>")) || content.contains(&format!("<@!{id}>"))
}

fn replace_inline_mention_tag(text: &str, target_id: &str, replacement: &str) -> String {
    let id = target_id.trim();
    if id.is_empty() {
        return text.to_string();
    }
    text.replace(&format!("<@!{id}>"), replacement)
        .replace(&format!("<@{id}>"), replacement)
}

/// 精准判定 QQ 群消息是否真正 @ 了本机器人（对齐官方 SDK mentionGate）
fn is_bot_mentioned(
    d: &Value,
    content: &str,
    is_at_event: bool,
    app_id: &str,
    agent_name: &str,
    self_ids: &HashSet<String>,
) -> bool {
    if is_at_event {
        return true;
    }
    if let Some(arr) = d.get("mentions").and_then(Value::as_array) {
        for m in arr {
            if m.get("is_you").and_then(Value::as_bool) == Some(true) {
                return true;
            }
            for key in ["member_openid", "user_openid", "id"] {
                if let Some(uid) = m.get(key).and_then(Value::as_str)
                    && is_self_id(uid, app_id, self_ids)
                {
                    return true;
                }
            }
        }
    }
    let trimmed_app = app_id.trim();
    if !trimmed_app.is_empty() && contains_inline_mention_of(content, trimmed_app) {
        return true;
    }
    if self_ids
        .iter()
        .any(|sid| contains_inline_mention_of(content, sid))
    {
        return true;
    }
    let trimmed_name = agent_name.trim();
    if !trimmed_name.is_empty() && content.contains(&format!("@{trimmed_name}")) {
        return true;
    }
    false
}

/// 清理并规范化群消息中的 @ 标签：
/// - 返回 `(cleaned_for_llm, humanized_for_ref)`
/// - 本机器人自身标签：LLM 文本中剥离，引用索引文本中转为 `@agent_name`
/// - 其他群成员标签：若 mentions 含昵称则在两份文本中均转为 `@昵称`

/// 解码入站 QQ 表情标签（如 `<faceType=3,faceId="484",ext="eyJ0ZXh0Ijoi5q+U54ix5b+DIn0=">` -> `[表情:比爱心]`），
/// 无 `ext` 或解码失败时回退为 `[QQ表情#<faceId>]`，畸形未闭合标签原样保留。
fn decode_qq_face_tags(input: &str) -> String {
    if !input.contains("<faceType=") {
        return input.to_string();
    }
    let mut out = String::with_capacity(input.len());
    let mut rest = input;
    while let Some(start) = rest.find("<faceType=") {
        out.push_str(&rest[..start]);
        let after_start = &rest[start..];
        let Some(end_rel) = after_start.find('>') else {
            out.push_str(after_start);
            return out;
        };
        if end_rel > 1024 {
            out.push_str("<faceType=");
            rest = &after_start["<faceType=".len()..];
            continue;
        }
        let tag = &after_start[..=end_rel];
        let inner = &after_start[1..end_rel];
        if let Some(decoded) = parse_qq_face_tag_label(inner) {
            out.push_str(&decoded);
        } else {
            out.push_str(tag);
        }
        rest = &after_start[end_rel + 1..];
    }
    out.push_str(rest);
    out
}

fn extract_quoted_attr<'a>(tag_inner: &'a str, attr: &str) -> Option<&'a str> {
    let needle = format!("{attr}=\"");
    let pos = tag_inner.find(&needle)?;
    let val_start = &tag_inner[pos + needle.len()..];
    let val_end = val_start.find('"')?;
    Some(&val_start[..val_end])
}

fn decode_base64_flex(raw: &str) -> Option<Vec<u8>> {
    let mut normalized: String = raw
        .chars()
        .filter(|c| !c.is_whitespace())
        .map(|c| match c {
            '-' => '+',
            '_' => '/',
            other => other,
        })
        .collect();
    if normalized.is_empty() {
        return None;
    }
    let rem = normalized.len() % 4;
    if rem == 1 {
        return None;
    } else if rem > 0 {
        for _ in 0..(4 - rem) {
            normalized.push('=');
        }
    }
    B64.decode(normalized.as_bytes()).ok()
}

fn parse_qq_face_tag_label(inner: &str) -> Option<String> {
    if let Some(ext_b64) = extract_quoted_attr(inner, "ext")
        && let Some(bytes) = decode_base64_flex(ext_b64)
        && let Ok(text) = std::str::from_utf8(&bytes)
        && let Ok(val) = serde_json::from_str::<Value>(text)
        && let Some(label) = val.get("text").and_then(Value::as_str)
    {
        let clean = label.trim().trim_start_matches('/').trim();
        if !clean.is_empty() {
            return Some(format!("[表情:{clean}]"));
        }
    }
    if let Some(fid) = extract_quoted_attr(inner, "faceId") {
        let fid = fid.trim();
        if !fid.is_empty()
            && fid
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
        {
            return Some(format!("[QQ表情#{fid}]"));
        }
    }
    None
}

fn normalize_qq_group_content(
    content: &str,
    d: &Value,
    bot_app_id: &str,
    agent_name: &str,
    self_ids: &HashSet<String>,
    has_extra_context: bool,
) -> (String, String) {
    let mut for_llm = content.to_string();
    let mut for_ref = content.to_string();
    let bot_at = if agent_name.trim().is_empty() {
        "@bot".to_string()
    } else {
        format!("@{}", agent_name.trim())
    };

    if let Some(arr) = d.get("mentions").and_then(Value::as_array) {
        for m in arr {
            let is_you = m.get("is_you").and_then(Value::as_bool) == Some(true);
            let display_name = m
                .get("nickname")
                .or_else(|| m.get("username"))
                .or_else(|| m.get("nick"))
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty());

            let mut entry_ids: Vec<String> = Vec::new();
            for key in ["member_openid", "user_openid", "id"] {
                if let Some(uid) = m.get(key).and_then(Value::as_str).map(str::trim)
                    && !uid.is_empty()
                    && !entry_ids.iter().any(|x| x == uid)
                {
                    entry_ids.push(uid.to_string());
                }
            }
            let is_self_entry = is_you
                || entry_ids
                    .iter()
                    .any(|uid| is_self_id(uid, bot_app_id, self_ids));

            for uid in &entry_ids {
                if is_self_entry {
                    for_llm = replace_inline_mention_tag(&for_llm, uid, "");
                    for_ref = replace_inline_mention_tag(&for_ref, uid, &bot_at);
                } else if let Some(dn) = display_name {
                    let repl = format!("@{dn}");
                    for_llm = replace_inline_mention_tag(&for_llm, uid, &repl);
                    for_ref = replace_inline_mention_tag(&for_ref, uid, &repl);
                }
            }
        }
    }

    if !bot_app_id.trim().is_empty() {
        for_llm = replace_inline_mention_tag(&for_llm, bot_app_id, "");
        for_ref = replace_inline_mention_tag(&for_ref, bot_app_id, &bot_at);
    }
    for sid in self_ids {
        for_llm = replace_inline_mention_tag(&for_llm, sid, "");
        for_ref = replace_inline_mention_tag(&for_ref, sid, &bot_at);
    }

    let mut clean_llm = for_llm.split_whitespace().collect::<Vec<_>>().join(" ");
    let clean_ref = for_ref.split_whitespace().collect::<Vec<_>>().join(" ");
    if clean_llm.is_empty() && !has_extra_context && !agent_name.trim().is_empty() {
        clean_llm = bot_at;
    }
    (clean_llm, clean_ref)
}

/// 从 QQ 群消息的 `mentions` 数组与正文中 `<@OPENID>` / `<@!OPENID>` 标签提取被 @ 提及的用户 ID（仅排除 Bot 自身）
fn extract_qq_mentions(
    d: &Value,
    content: &str,
    bot_app_id: &str,
    self_ids: &HashSet<String>,
) -> (Vec<String>, Vec<(String, Option<String>)>) {
    let mut ids = Vec::new();
    let mut details = Vec::new();
    let mut push_uid = |uid: String, uname: Option<String>| {
        let u = uid.trim().to_string();
        if u.is_empty() || is_self_id(&u, bot_app_id, self_ids) {
            return;
        }
        if !ids.iter().any(|x| x == &u) {
            ids.push(u.clone());
            details.push((u, uname));
        }
    };

    if let Some(arr) = d.get("mentions").and_then(Value::as_array) {
        for m in arr {
            if m.get("is_you").and_then(Value::as_bool) == Some(true) {
                continue;
            }
            if let Some(uid) = m
                .get("member_openid")
                .or_else(|| m.get("user_openid"))
                .or_else(|| m.get("id"))
                .and_then(Value::as_str)
            {
                let uname = m
                    .get("nickname")
                    .or_else(|| m.get("username"))
                    .or_else(|| m.get("nick"))
                    .and_then(Value::as_str)
                    .map(ToString::to_string);
                push_uid(uid.to_string(), uname);
            }
        }
    }

    // 兼容 QQ 群 `<@OPENID>`（无 !）与频道 `<@!OPENID>`（带 !）内联提及，过滤表情标签
    let mut rest = content;
    while let Some(start) = rest.find("<@") {
        let after = &rest[start + 2..];
        let Some(end) = after.find('>') else {
            break;
        };
        let raw_token = after[..end].trim();
        let token = raw_token.strip_prefix('!').unwrap_or(raw_token).trim();
        if !token.is_empty()
            && token.len() <= 64
            && !token.chars().any(|c| c.is_whitespace() || c == '<' || c == '=')
        {
            push_uid(token.to_string(), None);
        }
        rest = &after[end + 1..];
    }

    (ids, details)
}

/// 通用 QQ 附件解析与落盘：
/// - 支持任意文件类型（图片/语音/文档/压缩包/视频/APK/二进制，受 max_attachment_bytes 上限保护）统一落盘至 `<workspace>/inbox/YYYY-MM-DD/<HHMMSS>-<rand4>-<safe_filename>`
/// - 图片同时直通主模型原生视觉输入（复用已下载字节避免重复拉取）；语音条同时送 ASR 转写。
async fn extract_qq_attachments(
    http: &Client,
    cfg: &QqBotChannelConfig,
    workspace: &Path,
    timezone: &str,
    d: &Value,
) -> Vec<InboundAttachment> {
    let mut out = Vec::new();
    let Some(arr) = d.get("attachments").and_then(Value::as_array) else {
        return out;
    };

    let max_bytes = cfg.max_attachment_bytes.max(1024 * 1024);
    let tz_secs = parse_timezone_offset_secs(timezone);
    let offset = FixedOffset::east_opt(tz_secs)
        .unwrap_or_else(|| FixedOffset::east_opt(8 * 3600).expect("valid +08:00"));
    let local_now = Utc::now().with_timezone(&offset);
    let date_dir = local_now.format("%Y-%m-%d").to_string();
    let time_prefix = local_now.format("%H%M%S").to_string();

    for att in arr {
        let Some(mut url) = att.get("url").and_then(Value::as_str).map(ToString::to_string) else {
            continue;
        };
        if url.starts_with("//") {
            url = format!("https:{url}");
        } else if !url.starts_with("http://") && !url.starts_with("https://") {
            url = format!("https://{url}");
        }
        let ct = att
            .get("content_type")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim()
            .to_lowercase();
        let raw_filename = att
            .get("filename")
            .and_then(Value::as_str)
            .unwrap_or("attachment")
            .trim();
        let safe_name = sanitize_attachment_filename(raw_filename, &ct);
        let lower_name = safe_name.to_ascii_lowercase();

        let is_image = ct.starts_with("image/")
            || lower_name.ends_with(".png")
            || lower_name.ends_with(".jpg")
            || lower_name.ends_with(".jpeg")
            || lower_name.ends_with(".webp")
            || lower_name.ends_with(".gif")
            || lower_name.ends_with(".bmp");
        let is_audio = ct.starts_with("audio/")
            || ct.contains("silk")
            || ct.contains("amr")
            || lower_name.ends_with(".silk")
            || lower_name.ends_with(".amr")
            || lower_name.ends_with(".ogg")
            || lower_name.ends_with(".opus")
            || lower_name.ends_with(".wav")
            || lower_name.ends_with(".mp3")
            || lower_name.ends_with(".m4a");

        match download_bytes_capped(http, &url, max_bytes).await {
            Ok((bytes, resp_ct)) => {
                let effective_mime = if !ct.is_empty() {
                    ct.clone()
                } else if !resp_ct.is_empty() {
                    resp_ct
                } else if is_image {
                    "image/jpeg".to_string()
                } else if is_audio {
                    "audio/ogg".to_string()
                } else {
                    "application/octet-stream".to_string()
                };

                let rand4 = &Uuid::new_v4().simple().to_string()[..4];
                let inbox_dir = workspace.join("inbox").join(&date_dir);
                let saved_file = inbox_dir.join(format!("{time_prefix}-{rand4}-{safe_name}"));
                let size_bytes = bytes.len();

                if tokio::fs::create_dir_all(&inbox_dir).await.is_ok()
                    && tokio::fs::write(&saved_file, &bytes).await.is_ok()
                {
                    info!(
                        path = %saved_file.display(),
                        mime = %effective_mime,
                        size_bytes,
                        "已落盘 QQ 入站附件"
                    );
                    out.push(InboundAttachment::FileSaved {
                        path: saved_file.display().to_string(),
                        filename: safe_name.clone(),
                        mime: effective_mime.clone(),
                        size_bytes,
                    });
                } else {
                    warn!(path = %saved_file.display(), "保存 QQ 入站附件到 inbox 失败");
                }

                if is_image {
                    out.push(InboundAttachment::ImageBytes {
                        data: bytes,
                        mime: effective_mime,
                        filename: Some(safe_name),
                    });
                } else if is_audio {
                    out.push(InboundAttachment::AudioBytes {
                        data: bytes,
                        mime: effective_mime,
                        filename: safe_name,
                    });
                }
            }
            Err(err) => {
                warn!(filename = %safe_name, error = %err, "下载 QQ 入站附件失败");
                if is_image {
                    // 图片下载受限或失败时仍尝试透传 URL 给视觉塔
                    out.push(InboundAttachment::ImageUrl { url });
                }
            }
        }
    }
    out
}

async fn download_bytes_capped(
    http: &Client,
    url: &str,
    max_bytes: usize,
) -> Result<(Vec<u8>, String)> {
    let mut resp = http
        .get(url)
        .timeout(Duration::from_secs(45))
        .send()
        .await
        .context("请求附件 URL 失败")?;
    if !resp.status().is_success() {
        return Err(anyhow!("下载附件返回 HTTP {}", resp.status()));
    }
    let resp_ct = resp
        .headers()
        .get(reqwest::header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .map(|s| s.split(';').next().unwrap_or("").trim().to_lowercase())
        .unwrap_or_default();

    if let Some(len) = resp.content_length()
        && len as usize > max_bytes
    {
        return Err(anyhow!("附件体积 {len} 字节超过上限 {max_bytes} 字节"));
    }

    let mut buf = Vec::new();
    while let Some(chunk) = resp.chunk().await.context("读取附件响应流失败")? {
        if buf.len().saturating_add(chunk.len()) > max_bytes {
            return Err(anyhow!("附件流超过上限 {max_bytes} 字节，已中止下载"));
        }
        buf.extend_from_slice(&chunk);
    }
    Ok((buf, resp_ct))
}

fn sanitize_attachment_filename(raw: &str, content_type: &str) -> String {
    let base = raw
        .rsplit(['/', '\\'])
        .next()
        .unwrap_or("attachment")
        .trim();
    let mut cleaned: String = base
        .chars()
        .filter(|c| !c.is_control() && !matches!(c, '/' | '\\' | ':' | '*' | '?' | '"' | '<' | '>' | '|'))
        .collect();
    while cleaned.contains("..") {
        cleaned = cleaned.replace("..", "_");
    }
    cleaned = cleaned.trim_matches(['.', ' ']).to_string();
    if cleaned.is_empty() {
        cleaned = "attachment".to_string();
    }
    // 控制单文件名长度，避免文件系统路径过长
    if cleaned.chars().count() > 96 {
        let ext = cleaned
            .rsplit_once('.')
            .map(|(_, e)| e.to_string())
            .filter(|e| !e.is_empty() && e.len() <= 10);
        let prefix: String = cleaned.chars().take(80).collect();
        cleaned = match ext {
            Some(e) => format!("{prefix}.{e}"),
            None => prefix,
        };
    }
    if !cleaned.contains('.') {
        let ext = match content_type {
            "image/png" => Some("png"),
            "image/jpeg" | "image/jpg" => Some("jpg"),
            "image/webp" => Some("webp"),
            "image/gif" => Some("gif"),
            "audio/ogg" | "audio/opus" => Some("ogg"),
            "audio/amr" => Some("amr"),
            "audio/wav" | "audio/x-wav" => Some("wav"),
            "audio/mpeg" => Some("mp3"),
            "application/pdf" => Some("pdf"),
            "application/zip" => Some("zip"),
            "text/plain" => Some("txt"),
            "text/markdown" => Some("md"),
            "application/json" => Some("json"),
            _ if content_type.contains("silk") => Some("silk"),
            _ => None,
        };
        if let Some(e) = ext {
            cleaned.push('.');
            cleaned.push_str(e);
        }
    }
    cleaned
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_qq_ref_indices_ext_and_type103() {
        let ev1 = json!({
            "message_scene": {
                "ext": ["msg_idx=REFIDX_self", "ref_msg_idx=REFIDX_target"]
            }
        });
        assert_eq!(
            parse_qq_ref_indices(&ev1),
            (Some("REFIDX_self".into()), Some("REFIDX_target".into()))
        );

        // message_type=103 时 msg_elements[0].msg_idx 优先级高于 ext
        let ev2 = json!({
            "message_type": 103,
            "message_scene": {
                "ext": ["msg_idx=REFIDX_cur", "ref_msg_idx=REFIDX_old"]
            },
            "msg_elements": [{ "msg_idx": "REFIDX_authoritative", "content": "原句" }]
        });
        assert_eq!(
            parse_qq_ref_indices(&ev2),
            (Some("REFIDX_cur".into()), Some("REFIDX_authoritative".into()))
        );

        // message_reference.message_id 兜底
        let ev3 = json!({
            "message_reference": { "message_id": "ROBOT1.0_fallback" }
        });
        assert_eq!(
            parse_qq_ref_indices(&ev3),
            (None, Some("ROBOT1.0_fallback".into()))
        );
    }

    #[test]
    fn group_mention_gate_only_triggers_on_self() {
        let self_ids: HashSet<String> = ["SELF_OPENID"].into_iter().map(String::from).collect();

        // 1. @ 其他人类群友（is_you: false）不应触发
        let ev_other_human = json!({
            "content": "<@USER_B> hello",
            "mentions": [{
                "member_openid": "USER_B",
                "nickname": "Alice",
                "is_you": false
            }]
        });
        assert!(!is_bot_mentioned(
            &ev_other_human,
            "<@USER_B> hello",
            false,
            "100000001",
            "AgentAlpha",
            &self_ids
        ));

        // 2. @ 同群另一位 Bot（bot: true, is_you: false）不应触发
        let ev_other_bot = json!({
            "content": "<@BOT_BETA> ping",
            "mentions": [{
                "member_openid": "BOT_BETA",
                "nickname": "BotBeta",
                "bot": true,
                "is_you": false
            }]
        });
        assert!(!is_bot_mentioned(
            &ev_other_bot,
            "<@BOT_BETA> ping",
            false,
            "100000001",
            "AgentAlpha",
            &self_ids
        ));

        // 3. 同时 @ 群友、另一位 Bot 与本机器人（is_you: true）应触发，且正确提取与规范化
        let ev_with_self = json!({
            "content": "<@SELF_OPENID> <@USER_B> <@BOT_BETA> <faceType=6,faceId=\"0\"> check",
            "mentions": [
                {
                    "member_openid": "SELF_OPENID",
                    "nickname": "AgentAlpha",
                    "bot": true,
                    "is_you": true
                },
                {
                    "member_openid": "USER_B",
                    "nickname": "Alice",
                    "is_you": false
                },
                {
                    "member_openid": "BOT_BETA",
                    "nickname": "BotBeta",
                    "bot": true,
                    "is_you": false
                }
            ]
        });
        let raw_with_self = "<@SELF_OPENID> <@USER_B> <@BOT_BETA> <faceType=6,faceId=\"0\"> check";
        assert!(is_bot_mentioned(
            &ev_with_self,
            raw_with_self,
            false,
            "100000001",
            "AgentAlpha",
            &self_ids
        ));
        let (ids, details) =
            extract_qq_mentions(&ev_with_self, raw_with_self, "100000001", &self_ids);
        assert_eq!(ids, vec!["USER_B", "BOT_BETA"]);
        assert_eq!(
            details,
            vec![
                ("USER_B".to_string(), Some("Alice".to_string())),
                ("BOT_BETA".to_string(), Some("BotBeta".to_string())),
            ]
        );
        let (for_llm, for_ref) = normalize_qq_group_content(
            raw_with_self,
            &ev_with_self,
            "100000001",
            "AgentAlpha",
            &self_ids,
            false,
        );
        assert_eq!(for_llm, "@Alice @BotBeta <faceType=6,faceId=\"0\"> check");
        assert_eq!(
            for_ref,
            "@AgentAlpha @Alice @BotBeta <faceType=6,faceId=\"0\"> check"
        );

        // 4. 空消息仅 @ 自己且无附件/引用时，保留 @AgentAlpha 提示
        let ev_bare_self = json!({
            "content": "<@SELF_OPENID>",
            "mentions": [{
                "member_openid": "SELF_OPENID",
                "is_you": true
            }]
        });
        let (bare_llm, bare_ref) = normalize_qq_group_content(
            "<@SELF_OPENID>",
            &ev_bare_self,
            "100000001",
            "AgentAlpha",
            &self_ids,
            false,
        );
        assert_eq!(bare_llm, "@AgentAlpha");
        assert_eq!(bare_ref, "@AgentAlpha");

        // 5. 同时兼容 <@OPENID> 与 <@!OPENID> 格式提取
        let (both_ids, _) = extract_qq_mentions(
            &json!({}),
            "<@USER_1> hi <@!USER_2> <@SELF_OPENID> <faceType=1,ext=\"x\">",
            "100000001",
            &self_ids,
        );
        assert_eq!(both_ids, vec!["USER_1", "USER_2"]);

        // 6. GROUP_AT_MESSAGE_CREATE 权威事件始终判定为命中
        assert!(is_bot_mentioned(
            &json!({}),
            "hello",
            true,
            "100000001",
            "AgentAlpha",
            &self_ids
        ));
    }

    fn build_synthetic_pcm_wav(sample_rate: u32, duration_secs: u32) -> Vec<u8> {
        let num_samples = sample_rate * duration_secs;
        let data_len = num_samples * 2;
        let mut wav = Vec::with_capacity(44 + data_len as usize);
        wav.extend_from_slice(b"RIFF");
        wav.extend_from_slice(&(36 + data_len).to_le_bytes());
        wav.extend_from_slice(b"WAVE");
        wav.extend_from_slice(b"fmt ");
        wav.extend_from_slice(&16u32.to_le_bytes());
        wav.extend_from_slice(&1u16.to_le_bytes()); // PCM
        wav.extend_from_slice(&1u16.to_le_bytes()); // mono
        wav.extend_from_slice(&sample_rate.to_le_bytes());
        wav.extend_from_slice(&(sample_rate * 2).to_le_bytes());
        wav.extend_from_slice(&2u16.to_le_bytes());
        wav.extend_from_slice(&16u16.to_le_bytes());
        wav.extend_from_slice(b"data");
        wav.extend_from_slice(&data_len.to_le_bytes());
        // 使用 LCG 伪随机 + 扫频波形确保 24kbps Opus 输出稳定超过 64 KB
        let mut lcg: u32 = 0x1234_5678;
        for i in 0..num_samples {
            lcg = lcg.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
            let noise = ((lcg >> 16) as i32 - 32_768) / 2;
            let tone = (((i as f64 * (220.0 + (i as f64 / sample_rate as f64) * 30.0))
                * std::f64::consts::TAU
                / sample_rate as f64)
                .sin()
                * 12_000.0) as i32;
            let sample = (noise + tone).clamp(-32_767, 32_767) as i16;
            wav.extend_from_slice(&sample.to_le_bytes());
        }
        wav
    }

    #[tokio::test]
    async fn convert_wav_to_ogg_handles_large_audio_without_pipe_deadlock() {
        let has_ffmpeg = std::process::Command::new("ffmpeg")
            .arg("-version")
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .status()
            .is_ok_and(|s| s.success());
        if !has_ffmpeg {
            return;
        }
        let wav = build_synthetic_pcm_wav(24_000, 30);
        assert_eq!(wav.len(), 1_440_044);
        let ogg = tokio::time::timeout(
            Duration::from_secs(10),
            convert_wav_to_ogg_if_possible(&wav),
        )
        .await
        .expect("转码 30s WAV 不得触发管道死锁或超时")
        .expect("ffmpeg 应成功输出 OGG");
        assert!(ogg.starts_with(b"OggS"));
        assert!(
            ogg.len() > 65_536,
            "30s 非静音 Opus OGG 输出应超过 64KB 管道缓冲区，实际 {} 字节",
            ogg.len()
        );
    }

    #[test]
    fn decode_qq_face_tags_handles_base64_and_fallback() {
        let sample = "排第一\n<faceType=3,faceId=\"484\",ext=\"eyJ0ZXh0Ijoi5q+U54ix5b+DIn0=\">";
        assert_eq!(decode_qq_face_tags(sample), "排第一\n[表情:比爱心]");

        let slash_b64 = B64.encode(r#"{"text":"/微笑"}"#);
        let slash_no_pad = slash_b64.trim_end_matches('=');
        let msg = format!(
            "<@!12345> 你好<faceType=1,faceId=\"14\",ext=\"{slash_no_pad}\"> <faceType=1,faceId=\"178\">"
        );
        assert_eq!(
            decode_qq_face_tags(&msg),
            "<@!12345> 你好[表情:微笑] [QQ表情#178]"
        );

        let broken = "前文<faceType=3,broken";
        assert_eq!(decode_qq_face_tags(broken), broken);
    }
}
