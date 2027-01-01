//! 媒体预处理与本地语音服务集成：
//! - 图片：轻量控分辨率后编码为标准 data URI，直通主模型原生视觉输入
//! - 语音入站：调用 tiny-voice-asr (SenseVoice) 转文字
//! - 语音出站：调用 Breeze TTS 适配器（支持情绪 instruct 多音色自动路由）

use crate::config::{LlmSection, MultimodalSection};
use anyhow::{Context, Result, anyhow};
use base64::Engine;
use base64::engine::general_purpose::STANDARD as B64;
use image::ImageReader;
use image::codecs::jpeg::JpegEncoder;
use image::imageops::FilterType;
use reqwest::Client;
use std::io::Cursor;
use std::time::Duration;
use tracing::warn;

/// 将原始图片按最大边长等比缩放并编码为 `data:image/jpeg;base64,...`（供主模型原生视觉输入直看）
pub fn prepare_image_for_vision(
    bytes: &[u8],
    mime_hint: &str,
    max_edge: u32,
    jpeg_quality: u8,
) -> String {
    match try_resize_encode_jpeg(bytes, max_edge, jpeg_quality) {
        Ok(jpeg) => format!("data:image/jpeg;base64,{}", B64.encode(jpeg)),
        Err(err) => {
            warn!("图片缩放解码失败，回退透传原图给视觉塔: {err}");
            let mime = if mime_hint.starts_with("image/") {
                mime_hint
            } else {
                "image/png"
            };
            format!("data:{mime};base64,{}", B64.encode(bytes))
        }
    }
}

fn try_resize_encode_jpeg(bytes: &[u8], max_edge: u32, quality: u8) -> Result<Vec<u8>> {
    let reader = ImageReader::new(Cursor::new(bytes))
        .with_guessed_format()
        .context("无法识别图片格式")?;
    let img = reader.decode().context("解码图片失败")?;
    let (w, h) = (img.width(), img.height());
    let resized = if w.max(h) > max_edge && max_edge > 0 {
        img.resize(max_edge, max_edge, FilterType::Triangle)
    } else {
        img
    };
    let rgb = resized.to_rgb8();
    let mut out = Vec::new();
    let mut enc = JpegEncoder::new_with_quality(&mut out, quality.clamp(50, 95));
    enc.encode_image(&rgb).context("JPEG 编码失败")?;
    Ok(out)
}

/// 从远程 URL 下载图片并按视觉塔规范整备为 data URI（方便本地离线模型直接读取 QQ 临时图片）
pub async fn fetch_and_prepare_image_url(
    client: &Client,
    url: &str,
    llm_cfg: &LlmSection,
) -> Result<String> {
    if url.starts_with("data:image/") {
        return Ok(url.to_string());
    }
    let resp = client
        .get(url)
        .timeout(Duration::from_secs(20))
        .send()
        .await
        .with_context(|| format!("下载图片失败: {url}"))?;
    if !resp.status().is_success() {
        return Err(anyhow!("下载图片返回状态 {}", resp.status()));
    }
    let mime = resp
        .headers()
        .get(reqwest::header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("image/jpeg")
        .split(';')
        .next()
        .unwrap_or("image/jpeg")
        .to_string();
    let bytes = resp.bytes().await.context("读取图片字节失败")?;
    let max_edge = llm_cfg.vision_max_edge;
    let quality = llm_cfg.vision_jpeg_quality;
    let data = bytes.to_vec();
    let uri = tokio::task::spawn_blocking(move || {
        prepare_image_for_vision(&data, &mime, max_edge, quality)
    })
    .await
    .context("图片缩放线程失败")?;
    Ok(uri)
}

/// 调用 OpenAI 兼容 ASR（支持 asr-merge :8099 与 SenseVoice :8092）将语音条转为文字；
/// 若入站为 QQ 常见的 `.silk` / `.amr` 语音，自动尝试转为 16kHz 单声道 WAV 后再送 ASR。
pub async fn transcribe_audio(
    client: &Client,
    cfg: &MultimodalSection,
    audio_bytes: Vec<u8>,
    filename: &str,
) -> Result<String> {
    let url = cfg
        .asr_url
        .as_deref()
        .filter(|s| !s.trim().is_empty())
        .ok_or_else(|| anyhow!("未配置 multimodal.asr_url"))?;

    let (upload_bytes, upload_name) = prepare_audio_for_asr(audio_bytes, filename).await;

    let part = reqwest::multipart::Part::bytes(upload_bytes).file_name(upload_name);
    let form = reqwest::multipart::Form::new()
        .part("file", part)
        .text("model", cfg.asr_model.clone());

    let mut req = client
        .post(url)
        .timeout(Duration::from_secs(90))
        .multipart(form);
    let asr_key = cfg.resolved_asr_api_key();
    if !asr_key.is_empty() {
        req = req.bearer_auth(asr_key);
    }

    let resp = req.send().await.context("请求 ASR 服务失败")?;
    let status = resp.status();
    let body = resp.text().await.unwrap_or_default();
    if !status.is_success() {
        return Err(anyhow!("ASR 返回 {status}: {body}"));
    }
    if let Ok(json) = serde_json::from_str::<serde_json::Value>(&body)
        && let Some(text) = json.get("text").and_then(|v| v.as_str())
    {
        return Ok(text.trim().to_string());
    }
    Ok(body.trim().to_string())
}

/// 识别腾讯 SILK v3 / AMR / OGG 语音并按需转为 16kHz 单声道 WAV 提升 ASR 兼容率
async fn prepare_audio_for_asr(bytes: Vec<u8>, filename: &str) -> (Vec<u8>, String) {
    let lower = filename.to_ascii_lowercase();
    let is_silk_magic = bytes.starts_with(b"#!SILK_V3")
        || (bytes.len() > 10 && &bytes[1..10] == b"#!SILK_V3");
    let is_silk = is_silk_magic || lower.ends_with(".silk");

    if is_silk
        // 优先用 python pilk 解码 SILK v3 -> PCM -> ffmpeg WAV（若系统已安装 pilk）
        && let Some(wav) = try_decode_silk_via_pilk(&bytes).await
    {
        return (wav, "voice.wav".to_string());
    }

    if (is_silk || lower.ends_with(".amr") || lower.ends_with(".ogg") || lower.ends_with(".opus"))
        && let Some(wav) = try_ffmpeg_to_wav(&bytes).await
    {
        return (wav, "voice.wav".to_string());
    }

    (bytes, filename.to_string())
}

async fn try_decode_silk_via_pilk(silk: &[u8]) -> Option<Vec<u8>> {
    use tokio::io::AsyncWriteExt;
    let py_script = r#"
import io, os, subprocess, sys, tempfile, pilk
data = sys.stdin.buffer.read()
with tempfile.TemporaryDirectory() as td:
    sp = os.path.join(td, "in.silk")
    pp = os.path.join(td, "out.pcm")
    open(sp, "wb").write(data)
    pilk.decode(sp, pp)
    p = subprocess.run(
        ["ffmpeg", "-hide_banner", "-loglevel", "error", "-f", "s16le", "-ar", "24000", "-ac", "1", "-i", pp, "-ar", "16000", "-ac", "1", "-f", "wav", "pipe:1"],
        stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, timeout=15
    )
    if p.returncode == 0 and p.stdout:
        sys.stdout.buffer.write(p.stdout)
"#;
    let mut child = tokio::process::Command::new("python3")
        .args(["-c", py_script])
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .ok()?;
    let stdin = child.stdin.take();
    let input = silk.to_vec();
    // 并发写 stdin 并抽干 stdout，避免长语音撑满管道缓冲区造成死锁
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
    if out.status.success() && out.stdout.len() > 44 {
        Some(out.stdout)
    } else {
        None
    }
}

async fn try_ffmpeg_to_wav(raw: &[u8]) -> Option<Vec<u8>> {
    use tokio::io::AsyncWriteExt;
    let mut child = tokio::process::Command::new("ffmpeg")
        .args([
            "-hide_banner",
            "-loglevel",
            "error",
            "-i",
            "pipe:0",
            "-ar",
            "16000",
            "-ac",
            "1",
            "-f",
            "wav",
            "pipe:1",
        ])
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .ok()?;
    let stdin = child.stdin.take();
    let input = raw.to_vec();
    // 并发写 stdin 并抽干 stdout，避免长音频撑满管道缓冲区造成死锁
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
    if out.status.success() && out.stdout.len() > 44 {
        Some(out.stdout)
    } else {
        None
    }
}

/// 调用 Breeze TTS（:8091/v1/audio/speech），透传情绪 instruct 支持多音色自动路由
pub async fn synthesize_breeze_tts(
    client: &Client,
    cfg: &MultimodalSection,
    text: &str,
    instruct: Option<&str>,
    voice_override: Option<&str>,
) -> Result<(Vec<u8>, String)> {
    let url = cfg
        .breeze_url
        .as_deref()
        .filter(|s| !s.trim().is_empty())
        .ok_or_else(|| anyhow!("未配置 multimodal.breeze_url"))?;

    let voice = voice_override.unwrap_or(&cfg.breeze_voice);
    let mut payload = serde_json::json!({
        "model": cfg.breeze_model,
        "voice": voice,
        "input": text,
        "response_format": cfg.breeze_format,
    });
    if let Some(inst) = instruct
        && !inst.trim().is_empty()
    {
        payload["instruct"] = serde_json::Value::String(inst.trim().to_string());
    }

    let mut req = client
        .post(url)
        .timeout(Duration::from_secs(60))
        .json(&payload);
    if !cfg.breeze_api_key.trim().is_empty() {
        req = req.bearer_auth(&cfg.breeze_api_key);
    }

    let resp = req.send().await.context("请求 Breeze TTS 失败")?;
    let status = resp.status();
    let mime = resp
        .headers()
        .get(reqwest::header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("audio/wav")
        .to_string();
    if !status.is_success() {
        let body = resp.text().await.unwrap_or_default();
        return Err(anyhow!("Breeze TTS 返回 {status}: {body}"));
    }
    let bytes = resp.bytes().await.context("读取语音字节失败")?.to_vec();
    Ok((bytes, mime))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn build_synthetic_pcm_wav(sample_rate: u32, duration_secs: u32) -> Vec<u8> {
        let num_samples = sample_rate * duration_secs;
        let data_len = num_samples * 2;
        let mut wav = Vec::with_capacity(44 + data_len as usize);
        wav.extend_from_slice(b"RIFF");
        wav.extend_from_slice(&(36 + data_len).to_le_bytes());
        wav.extend_from_slice(b"WAVE");
        wav.extend_from_slice(b"fmt ");
        wav.extend_from_slice(&16u32.to_le_bytes());
        wav.extend_from_slice(&1u16.to_le_bytes());
        wav.extend_from_slice(&1u16.to_le_bytes());
        wav.extend_from_slice(&sample_rate.to_le_bytes());
        wav.extend_from_slice(&(sample_rate * 2).to_le_bytes());
        wav.extend_from_slice(&2u16.to_le_bytes());
        wav.extend_from_slice(&16u16.to_le_bytes());
        wav.extend_from_slice(b"data");
        wav.extend_from_slice(&data_len.to_le_bytes());
        for i in 0..num_samples {
            let sample = ((i as f64 * 440.0 * std::f64::consts::TAU / sample_rate as f64).sin()
                * 10_000.0) as i16;
            wav.extend_from_slice(&sample.to_le_bytes());
        }
        wav
    }

    #[tokio::test]
    async fn try_ffmpeg_to_wav_handles_large_audio_without_pipe_deadlock() {
        let has_ffmpeg = std::process::Command::new("ffmpeg")
            .arg("-version")
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .status()
            .is_ok_and(|s| s.success());
        if !has_ffmpeg {
            return;
        }
        let wav = build_synthetic_pcm_wav(24_000, 5);
        assert!(wav.len() > 200_000);
        let out = tokio::time::timeout(Duration::from_secs(10), try_ffmpeg_to_wav(&wav))
            .await
            .expect("ffmpeg 转 WAV 不得触发管道死锁或超时")
            .expect("ffmpeg 应成功输出 16kHz WAV");
        assert!(out.starts_with(b"RIFF"));
        assert!(
            out.len() > 150_000,
            "5s 16kHz PCM WAV 应大于 150KB，实际 {} 字节",
            out.len()
        );
    }
}
