//! 低优先级后台记忆向量索引器：
//! 启动后分小批把 `memories` 表中尚未向量化的片段静默写入 `memory_embeddings`，不阻塞启动与聊天。

use crate::store::SqliteMemoryStore;
use cheshire_core::{ConfigStore, embed_texts};
use reqwest::Client;
use std::sync::Arc;
use std::time::Duration;
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn};

pub fn spawn_embedding_indexer(
    config: Arc<ConfigStore>,
    store: Arc<SqliteMemoryStore>,
    http: Client,
    shutdown: CancellationToken,
) {
    tokio::spawn(async move {
        // 延迟 4 秒再开工，把冷启动 CPU/网络全部让给主服务与 QQBot 握手
        tokio::select! {
            _ = shutdown.cancelled() => return,
            _ = tokio::time::sleep(Duration::from_secs(4)) => {}
        }

        let mut total_indexed = 0usize;
        loop {
            if shutdown.is_cancelled() {
                break;
            }
            let cfg = config.snapshot().await;
            let has_url = cfg
                .memory
                .embedding_url
                .as_deref()
                .map(str::trim)
                .is_some_and(|s| !s.is_empty());
            if !cfg.memory.embedding_bg_enabled || !has_url {
                tokio::select! {
                    _ = shutdown.cancelled() => break,
                    _ = tokio::time::sleep(Duration::from_secs(60)) => continue,
                }
            }

            let model = cfg.memory.embedding_model.clone();
            let batch_size = cfg.memory.embedding_bg_batch_size.clamp(1, 32);
            let pending = match store.list_unembedded_chunks(&model, batch_size) {
                Ok(v) => v,
                Err(err) => {
                    warn!("查询待向量化记忆失败: {err:#}");
                    Vec::new()
                }
            };

            if pending.is_empty() {
                if total_indexed > 0 {
                    info!(total_indexed, model = %model, "后台记忆向量索引已全部补齐");
                    total_indexed = 0;
                }
                tokio::select! {
                    _ = shutdown.cancelled() => break,
                    _ = tokio::time::sleep(Duration::from_secs(60)) => continue,
                }
            }

            let texts: Vec<String> = pending
                .iter()
                .map(|(_, content)| content.chars().take(1200).collect())
                .collect();

            match embed_texts(&http, &cfg, &texts).await {
                Ok(vecs) if vecs.len() == pending.len() => {
                    let pairs: Vec<(i64, Vec<f32>)> = pending
                        .into_iter()
                        .zip(vecs)
                        .map(|((id, _), v)| (id, v))
                        .collect();
                    match store.save_embeddings(&model, &pairs) {
                        Ok(n) => {
                            total_indexed += n;
                            debug!(batch = n, total_indexed, "已写入一批记忆向量");
                        }
                        Err(err) => warn!("保存记忆向量失败: {err:#}"),
                    }
                    // 温和限速避免打满远端 API 速率
                    tokio::select! {
                        _ = shutdown.cancelled() => break,
                        _ = tokio::time::sleep(Duration::from_millis(1200)) => {}
                    }
                }
                Ok(vecs) => {
                    warn!(
                        expected = pending.len(),
                        got = vecs.len(),
                        "Embedding 返回向量数不匹配，稍后重试"
                    );
                    tokio::select! {
                        _ = shutdown.cancelled() => break,
                        _ = tokio::time::sleep(Duration::from_secs(15)) => {}
                    }
                }
                Err(err) => {
                    warn!("后台 Embedding 批次失败，30s 后重试: {err:#}");
                    tokio::select! {
                        _ = shutdown.cancelled() => break,
                        _ = tokio::time::sleep(Duration::from_secs(30)) => {}
                    }
                }
            }
        }
    });
}
