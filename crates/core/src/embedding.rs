//! OpenAI 兼容文本向量嵌入（Embedding）客户端与纯 Rust 余弦相似度计算，
//! 供三段式满血记忆检索（FTS5 + 向量嵌入 RRF 融合 -> bge-reranker-v2-m3 重排）使用。

use crate::config::AgentConfig;
use crate::types::RecallHit;
use anyhow::{Context, Result, anyhow};
use reqwest::Client;
use serde_json::{Value, json};
use std::collections::HashMap;
use std::time::Duration;

/// 批量请求 OpenAI 兼容 `/embeddings` 接口获取浮点向量
pub async fn embed_texts(
    http: &Client,
    cfg: &AgentConfig,
    inputs: &[String],
) -> Result<Vec<Vec<f32>>> {
    if inputs.is_empty() {
        return Ok(Vec::new());
    }
    let url = cfg
        .memory
        .embedding_url
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| anyhow!("未配置 memory.embedding_url"))?;

    let api_key = if !cfg.memory.embedding_api_key.trim().is_empty() {
        cfg.memory.embedding_api_key.trim().to_string()
    } else {
        cfg.llm.resolved_api_key()
    };

    let payload = json!({
        "model": cfg.memory.embedding_model,
        "input": inputs,
    });

    let mut req = http
        .post(url)
        .timeout(Duration::from_secs(cfg.memory.embedding_timeout_secs.max(2)))
        .json(&payload);
    if !api_key.trim().is_empty() {
        req = req.bearer_auth(api_key.trim());
    }

    let resp = req.send().await.context("请求 Embedding 服务失败")?;
    let status = resp.status();
    let body: Value = resp.json().await.context("解析 Embedding 响应失败")?;
    if !status.is_success() {
        return Err(anyhow!("Embedding 接口返回 {status}: {body}"));
    }

    let data = body
        .get("data")
        .and_then(Value::as_array)
        .ok_or_else(|| anyhow!("Embedding 响应缺少 data 数组"))?;

    let mut indexed: Vec<(usize, Vec<f32>)> = Vec::with_capacity(data.len());
    for (fallback_idx, item) in data.iter().enumerate() {
        let idx = item
            .get("index")
            .and_then(Value::as_u64)
            .map(|v| v as usize)
            .unwrap_or(fallback_idx);
        let Some(arr) = item.get("embedding").and_then(Value::as_array) else {
            continue;
        };
        let vec: Vec<f32> = arr
            .iter()
            .filter_map(|v| v.as_f64().map(|f| f as f32))
            .collect();
        if !vec.is_empty() {
            indexed.push((idx, vec));
        }
    }
    indexed.sort_by_key(|(i, _)| *i);
    Ok(indexed.into_iter().map(|(_, v)| v).collect())
}

/// 纯 Rust 高速余弦相似度
pub fn cosine_similarity(a: &[f32], b: &[f32]) -> f32 {
    if a.len() != b.len() || a.is_empty() {
        return 0.0;
    }
    let mut dot = 0.0f32;
    let mut na = 0.0f32;
    let mut nb = 0.0f32;
    for (&x, &y) in a.iter().zip(b.iter()) {
        dot += x * y;
        na += x * x;
        nb += y * y;
    }
    let denom = na.sqrt() * nb.sqrt();
    if denom <= 1e-12 { 0.0 } else { dot / denom }
}

/// 将 `Vec<f32>` 紧凑序列化为小端字节数组（存 SQLite BLOB）
pub fn f32_slice_to_bytes(v: &[f32]) -> Vec<u8> {
    let mut out = Vec::with_capacity(v.len() * 4);
    for &x in v {
        out.extend_from_slice(&x.to_le_bytes());
    }
    out
}

pub fn bytes_to_f32_vec(bytes: &[u8]) -> Vec<f32> {
    bytes
        .as_chunks::<4>()
        .0
        .iter()
        .map(|&c| f32::from_le_bytes(c))
        .collect()
}

/// Reciprocal Rank Fusion (RRF) 融合关键词/短语召回与向量召回，去重输出给 Rerank 精排
pub fn rrf_merge(
    lexical_hits: Vec<RecallHit>,
    vector_hits: Vec<RecallHit>,
    max_candidates: usize,
) -> Vec<RecallHit> {
    const K: f64 = 60.0;
    let mut scores: HashMap<String, (f64, RecallHit)> = HashMap::new();

    for (rank, hit) in lexical_hits.into_iter().enumerate() {
        let key = format!("{}::{}", hit.source, hit.snippet);
        let rrf = 1.0 / (K + rank as f64 + 1.0);
        scores
            .entry(key)
            .and_modify(|(s, _)| *s += rrf)
            .or_insert((rrf, hit));
    }
    for (rank, hit) in vector_hits.into_iter().enumerate() {
        let key = format!("{}::{}", hit.source, hit.snippet);
        let rrf = 1.15 / (K + rank as f64 + 1.0); // 语义向量略微加权以补足字面不重合场景
        scores
            .entry(key)
            .and_modify(|(s, _)| *s += rrf)
            .or_insert((rrf, hit));
    }

    let mut merged: Vec<(f64, RecallHit)> = scores.into_values().collect();
    merged.sort_by(|a, b| b.0.total_cmp(&a.0));
    merged
        .into_iter()
        .take(max_candidates)
        .map(|(score, mut hit)| {
            hit.score = score;
            hit
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cosine_and_rrf_work_cleanly() {
        let a = vec![1.0f32, 0.0, 0.0];
        let b = vec![0.8f32, 0.6, 0.0];
        assert!((cosine_similarity(&a, &b) - 0.8).abs() < 1e-5);
        let bytes = f32_slice_to_bytes(&b);
        assert_eq!(bytes_to_f32_vec(&bytes), b);

        let lex = vec![RecallHit { source: "m1".into(), snippet: "A".into(), score: 1.0 }];
        let vec_h = vec![
            RecallHit { source: "m2".into(), snippet: "B".into(), score: 0.9 },
            RecallHit { source: "m1".into(), snippet: "A".into(), score: 0.8 },
        ];
        let merged = rrf_merge(lex, vec_h, 5);
        assert_eq!(merged.len(), 2);
        assert_eq!(merged[0].source, "m1"); // 双路均命中排第一
    }
}
