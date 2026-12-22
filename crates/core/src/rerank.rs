//! 二段式记忆召回重排客户端（对接模型路由网关 /v1/rerank -> bge-reranker-v2-m3）：
//! 宽召回候选 -> 交叉编码器精排 -> 分数阈值过滤 -> 超时/故障自动降级不阻塞聊天。

use crate::config::AgentConfig;
use crate::types::RecallHit;
use reqwest::Client;
use serde_json::{Value, json};
use std::time::{Duration, Instant};
use tracing::warn;

#[derive(Debug, Clone)]
pub struct RerankOutcome {
    pub hits: Vec<RecallHit>,
    pub used_rerank: bool,
    pub duration_ms: u64,
    pub candidate_count: usize,
}

/// 对宽召回得到的候选记忆调用路由网关 `/v1/rerank` 精排并按阈值过滤。
pub async fn rerank_hits(
    http: &Client,
    cfg: &AgentConfig,
    query: &str,
    candidates: Vec<RecallHit>,
    top_k: usize,
) -> RerankOutcome {
    let candidate_count = candidates.len();
    if candidates.is_empty() || top_k == 0 {
        return RerankOutcome {
            hits: Vec::new(),
            used_rerank: false,
            duration_ms: 0,
            candidate_count,
        };
    }

    let Some(url) = cfg
        .memory
        .rerank_url
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    else {
        return RerankOutcome {
            hits: candidates.into_iter().take(top_k).collect(),
            used_rerank: false,
            duration_ms: 0,
            candidate_count,
        };
    };

    let start = Instant::now();
    let docs: Vec<String> = candidates
        .iter()
        .map(|h| format!("[{}] {}", h.source, h.snippet))
        .collect();

    let payload = json!({
        "model": cfg.memory.rerank_model,
        "query": query,
        "documents": docs,
        "top_n": top_k.min(candidates.len()),
    });

    let api_key = if !cfg.memory.rerank_api_key.trim().is_empty() {
        cfg.memory.rerank_api_key.trim().to_string()
    } else {
        cfg.llm.resolved_api_key()
    };

    let mut req = http
        .post(url)
        .timeout(Duration::from_secs(cfg.memory.rerank_timeout_secs.max(1)))
        .json(&payload);
    if !api_key.trim().is_empty() {
        req = req.bearer_auth(api_key.trim());
    }

    let resp = match req.send().await {
        Ok(r) => r,
        Err(err) => {
            warn!("Rerank 请求失败，降级使用粗排顺序: {err}");
            return RerankOutcome {
                hits: candidates.into_iter().take(top_k).collect(),
                used_rerank: false,
                duration_ms: start.elapsed().as_millis() as u64,
                candidate_count,
            };
        }
    };

    let status = resp.status();
    let body: Value = match resp.json().await {
        Ok(v) if status.is_success() => v,
        Ok(v) => {
            warn!("Rerank 返回 {status}: {v}，降级使用粗排顺序");
            return RerankOutcome {
                hits: candidates.into_iter().take(top_k).collect(),
                used_rerank: false,
                duration_ms: start.elapsed().as_millis() as u64,
                candidate_count,
            };
        }
        Err(err) => {
            warn!("解析 Rerank 响应失败: {err}，降级使用粗排顺序");
            return RerankOutcome {
                hits: candidates.into_iter().take(top_k).collect(),
                used_rerank: false,
                duration_ms: start.elapsed().as_millis() as u64,
                candidate_count,
            };
        }
    };

    let ranked = apply_rerank_response(&candidates, &body, cfg.memory.rerank_min_score, top_k);
    RerankOutcome {
        hits: ranked,
        used_rerank: true,
        duration_ms: start.elapsed().as_millis() as u64,
        candidate_count,
    }
}

/// 兼容 `/v1/rerank` (`{"results":[{"index":i,"relevance_score":s}]}`)
/// 与 `/rerank` (`{"scores":[s0,s1,...]}`) 两种响应格式，并按最低分数阈值过滤噪音。
pub fn apply_rerank_response(
    candidates: &[RecallHit],
    body: &Value,
    min_score: f64,
    top_k: usize,
) -> Vec<RecallHit> {
    let mut scored: Vec<(usize, f64)> = Vec::new();

    if let Some(arr) = body.get("results").and_then(Value::as_array) {
        for item in arr {
            if let (Some(idx), Some(score)) = (
                item.get("index").and_then(Value::as_u64).map(|v| v as usize),
                item.get("relevance_score").and_then(Value::as_f64),
            ) && idx < candidates.len()
            {
                scored.push((idx, score));
            }
        }
    } else if let Some(arr) = body.get("scores").and_then(Value::as_array) {
        for (idx, val) in arr.iter().enumerate() {
            if idx < candidates.len()
                && let Some(score) = val.as_f64()
            {
                scored.push((idx, score));
            }
        }
    }

    if scored.is_empty() {
        return candidates.iter().take(top_k).cloned().collect();
    }

    scored.sort_by(|a, b| b.1.total_cmp(&a.1));
    scored
        .into_iter()
        .filter(|(_, score)| *score >= min_score)
        .take(top_k)
        .map(|(idx, score)| {
            let mut hit = candidates[idx].clone();
            hit.score = score;
            hit
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rerank_sorts_by_logit_and_filters_irrelevant_noise() {
        let cands = vec![
            RecallHit { source: "a".into(), snippet: "中午吃番茄炒蛋".into(), score: 1.0 },
            RecallHit { source: "b".into(), snippet: "本地语音合成情绪音色配置".into(), score: 1.0 },
            RecallHit { source: "c".into(), snippet: "双卡推理引擎配置".into(), score: 1.0 },
        ];
        let body = json!({
            "results": [
                { "index": 1, "relevance_score": 5.96875 },
                { "index": 2, "relevance_score": -9.609375 },
                { "index": 0, "relevance_score": -11.0390625 }
            ]
        });
        let out = apply_rerank_response(&cands, &body, -1.0, 3);
        assert_eq!(out.len(), 1);
        assert_eq!(out[0].source, "b");
        assert!((out[0].score - 5.96875).abs() < 1e-4);
    }
}
