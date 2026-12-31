//! 嵌入式 SQLite（bundled + FTS5 + 中文友好回退匹配）会话持久化与长期记忆检索引擎。

use anyhow::{Context, Result};
use async_trait::async_trait;
use cheshire_core::{
    ChatMessage, HistorySnippetHit, KnownUserRecord, MessageRefRecord, MessageRefStore, RecallHit,
    ReminderRecord, ReminderStore, Role, SecurityAuditRecord, SecurityStore, SessionStore,
    SessionSummary, bytes_to_f32_vec, cosine_similarity, f32_slice_to_bytes,
};
use chrono::{DateTime, Datelike, Duration as ChronoDuration, FixedOffset, NaiveTime, TimeZone, Utc};
use rusqlite::{Connection, params};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::HashSet;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use tracing::{info, warn};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MigrateReport {
    pub imported: usize,
    pub skipped_duplicates: usize,
    pub sources: Vec<String>,
}

pub struct SqliteMemoryStore {
    conn: Arc<Mutex<Connection>>,
    db_path: PathBuf,
}

impl SqliteMemoryStore {
    pub fn open(db_path: PathBuf) -> Result<Arc<Self>> {
        if let Some(parent) = db_path.parent() {
            fs::create_dir_all(parent)
                .with_context(|| format!("创建数据库目录失败: {}", parent.display()))?;
        }
        let conn = Connection::open(&db_path)
            .with_context(|| format!("打开 SQLite 数据库失败: {}", db_path.display()))?;
        conn.pragma_update(None, "journal_mode", "WAL")?;
        conn.pragma_update(None, "synchronous", "NORMAL")?;
        conn.pragma_update(None, "temp_store", "MEMORY")?;
        conn.busy_timeout(std::time::Duration::from_secs(5))?;

        conn.execute_batch(
            r#"
            CREATE TABLE IF NOT EXISTS messages (
                seq INTEGER PRIMARY KEY AUTOINCREMENT,
                id TEXT UNIQUE NOT NULL,
                session_id TEXT NOT NULL,
                role TEXT NOT NULL,
                payload_json TEXT NOT NULL,
                plain_text TEXT NOT NULL,
                created_at TEXT NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_messages_session_seq
                ON messages(session_id, seq);

            CREATE TABLE IF NOT EXISTS memories (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                source TEXT NOT NULL,
                content TEXT NOT NULL,
                hash TEXT UNIQUE NOT NULL,
                created_at TEXT NOT NULL
            );

            CREATE VIRTUAL TABLE IF NOT EXISTS memories_fts USING fts5(
                source,
                content,
                content='memories',
                content_rowid='id',
                tokenize='unicode61'
            );

            CREATE TRIGGER IF NOT EXISTS memories_ai AFTER INSERT ON memories BEGIN
                INSERT INTO memories_fts(rowid, source, content)
                VALUES (new.id, new.source, new.content);
            END;
            CREATE TRIGGER IF NOT EXISTS memories_ad AFTER DELETE ON memories BEGIN
                INSERT INTO memories_fts(memories_fts, rowid, source, content)
                VALUES ('delete', old.id, old.source, old.content);
            END;

            CREATE TABLE IF NOT EXISTS memory_embeddings (
                memory_id INTEGER PRIMARY KEY,
                model TEXT NOT NULL,
                dim INTEGER NOT NULL,
                vector BLOB NOT NULL,
                updated_at TEXT NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_memory_embeddings_model
                ON memory_embeddings(model);

            CREATE TABLE IF NOT EXISTS reminders (
                id TEXT PRIMARY KEY,
                session_id TEXT NOT NULL,
                channel TEXT NOT NULL,
                title TEXT NOT NULL,
                message TEXT NOT NULL,
                fire_at TEXT NOT NULL,
                repeat_spec TEXT,
                status TEXT NOT NULL DEFAULT 'pending',
                created_at TEXT NOT NULL,
                last_fired_at TEXT
            );
            CREATE INDEX IF NOT EXISTS idx_reminders_status_fire
                ON reminders(status, fire_at);

            CREATE TABLE IF NOT EXISTS known_users (
                user_id TEXT PRIMARY KEY,
                channel TEXT NOT NULL,
                last_group_id TEXT,
                observed_name TEXT,
                alias TEXT,
                last_snippet TEXT,
                last_seen_at TEXT NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_known_users_seen
                ON known_users(last_seen_at DESC);

            CREATE TABLE IF NOT EXISTS security_audit (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                timestamp TEXT NOT NULL,
                session_id TEXT NOT NULL,
                channel TEXT NOT NULL,
                sender_id TEXT NOT NULL,
                actor_role TEXT NOT NULL,
                tool_name TEXT NOT NULL,
                risk_tier TEXT NOT NULL,
                tainted INTEGER NOT NULL DEFAULT 0,
                decision TEXT NOT NULL,
                reason TEXT NOT NULL,
                args_preview TEXT NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_security_audit_ts
                ON security_audit(id DESC);

            CREATE TABLE IF NOT EXISTS qq_ref_index (
                ref_idx TEXT PRIMARY KEY,
                message_id TEXT NOT NULL DEFAULT '',
                session_id TEXT NOT NULL,
                sender_id TEXT NOT NULL,
                sender_name TEXT,
                is_bot INTEGER NOT NULL DEFAULT 0,
                content TEXT NOT NULL,
                attachments_summary TEXT NOT NULL DEFAULT '',
                created_at TEXT NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_qq_ref_msg_id
                ON qq_ref_index(message_id);
            CREATE INDEX IF NOT EXISTS idx_qq_ref_session_time
                ON qq_ref_index(session_id, created_at DESC);
            "#,
        )
        .context("初始化 SQLite 表结构失败")?;

        Ok(Arc::new(Self {
            conn: Arc::new(Mutex::new(conn)),
            db_path,
        }))
    }

    pub fn db_path(&self) -> &Path {
        &self.db_path
    }

    /// 检查某会话是否仍在数据库中存有消息（用于防止空闲提炼对已删除测试会话补写日记）
    pub fn session_message_count(&self, session_id: &str) -> Result<usize> {
        let conn = self.conn.lock().map_err(|_| anyhow::anyhow!("DB 锁污染"))?;
        let cnt: i64 = conn.query_row(
            "SELECT COUNT(1) FROM messages WHERE session_id = ?1",
            params![session_id],
            |row| row.get(0),
        )?;
        Ok(cnt.max(0) as usize)
    }

    /// 列出或按关键字检索 SQLite 记忆分片（供调试后台浏览与精准清理）
    pub fn browse_memories(&self, query: Option<&str>, limit: usize) -> Result<Vec<(i64, String, String, String)>> {
        let conn = self.conn.lock().map_err(|_| anyhow::anyhow!("DB 锁污染"))?;
        let lim = limit.clamp(1, 200) as i64;
        let q = query.map(str::trim).filter(|s| !s.is_empty());
        let mut out = Vec::new();
        if let Some(needle) = q {
            let pat = format!("%{}%", needle.to_ascii_lowercase());
            let mut stmt = conn.prepare(
                "SELECT id, source, content, created_at FROM memories
                 WHERE lower(content) LIKE ?1 OR lower(source) LIKE ?1
                 ORDER BY id DESC LIMIT ?2",
            )?;
            let rows = stmt.query_map(params![pat, lim], |row| {
                Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?))
            })?;
            for r in rows {
                out.push(r?);
            }
        } else {
            let mut stmt = conn.prepare(
                "SELECT id, source, content, created_at FROM memories
                 ORDER BY id DESC LIMIT ?1",
            )?;
            let rows = stmt.query_map(params![lim], |row| {
                Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?))
            })?;
            for r in rows {
                out.push(r?);
            }
        }
        Ok(out)
    }

    /// 按主键删除单条记忆分片（同步清理向量表，触发器自动维护 FTS5）
    pub fn delete_memory_by_id(&self, id: i64) -> Result<bool> {
        let conn = self.conn.lock().map_err(|_| anyhow::anyhow!("DB 锁污染"))?;
        conn.execute("DELETE FROM memory_embeddings WHERE memory_id = ?1", params![id])?;
        let affected = conn.execute("DELETE FROM memories WHERE id = ?1", params![id])?;
        Ok(affected > 0)
    }

    /// 将 workspace 下的 MEMORY.md、DREAMS.md 与 memory/*.md 按段落切分同步进记忆检索表（去重幂等）
    pub fn sync_workspace_markdown(&self, workspace: &Path) -> Result<usize> {
        let mut files: Vec<(String, PathBuf)> = Vec::new();
        for name in ["MEMORY.md", "DREAMS.md"] {
            let p = workspace.join(name);
            if p.is_file() {
                files.push((name.to_string(), p));
            }
        }
        let mem_dir = workspace.join("memory");
        if let Ok(entries) = fs::read_dir(&mem_dir) {
            for e in entries.flatten() {
                let p = e.path();
                if p.extension().and_then(|s| s.to_str()) == Some("md") {
                    let label = format!("memory/{}", e.file_name().to_string_lossy());
                    files.push((label, p));
                }
            }
        }

        let mut inserted = 0usize;
        for (source, path) in files {
            let Ok(raw) = fs::read_to_string(&path) else {
                continue;
            };
            for chunk in split_markdown_chunks(&raw, 450) {
                if self.insert_memory_chunk(&source, &chunk)? {
                    inserted += 1;
                }
            }
        }
        if inserted > 0 {
            info!(inserted, "已同步 workspace Markdown 段落至 SQLite 记忆索引");
        }
        Ok(inserted)
    }

    pub fn insert_memory_chunk(&self, source: &str, content: &str) -> Result<bool> {
        let cleaned = content.trim();
        if cleaned.chars().count() < 6 {
            return Ok(false);
        }
        let mut hasher = Sha256::new();
        hasher.update(source.as_bytes());
        hasher.update(b"::");
        hasher.update(cleaned.as_bytes());
        let hash = hex::encode(hasher.finalize());
        let now = Utc::now().to_rfc3339();

        let conn = self.conn.lock().expect("sqlite mutex poisoned");
        let changed = conn.execute(
            "INSERT OR IGNORE INTO memories (source, content, hash, created_at) VALUES (?1, ?2, ?3, ?4)",
            params![source, cleaned, hash, now],
        )?;
        Ok(changed > 0)
    }

    /// 只读迁移历史 `memory-tdai/` 目录中的文本记忆（persona.md、records/、conversations/、vectors.db 文本列）
    pub fn migrate_tdai_dir(&self, tdai_dir: &Path) -> Result<MigrateReport> {
        if !tdai_dir.exists() {
            anyhow::bail!("目录不存在: {}", tdai_dir.display());
        }
        let mut imported = 0usize;
        let mut skipped = 0usize;
        let mut sources = Vec::new();

        // 1. 扫描 Markdown / JSONL / JSON 文本文件
        let persona = tdai_dir.join("persona.md");
        if persona.is_file()
            && let Ok(text) = fs::read_to_string(&persona)
        {
            sources.push("tdai:persona.md".into());
            for chunk in split_markdown_chunks(&text, 450) {
                if self.insert_memory_chunk("tdai:persona.md", &chunk)? {
                    imported += 1;
                } else {
                    skipped += 1;
                }
            }
        }

        for sub in ["records", "conversations", "scene_blocks"] {
            let dir = tdai_dir.join(sub);
            if !dir.is_dir() {
                continue;
            }
            sources.push(format!("tdai:{sub}"));
            if let Ok(entries) = fs::read_dir(&dir) {
                for entry in entries.flatten() {
                    let p = entry.path();
                    if !p.is_file() {
                        continue;
                    }
                    let Ok(raw) = fs::read_to_string(&p) else {
                        continue;
                    };
                    let src = format!("tdai:{sub}/{}", entry.file_name().to_string_lossy());
                    for chunk in split_markdown_chunks(&raw, 450) {
                        if self.insert_memory_chunk(&src, &chunk)? {
                            imported += 1;
                        } else {
                            skipped += 1;
                        }
                    }
                }
            }
        }

        // 2. 只读探测 vectors.db 中的文本内容列
        let vec_db = tdai_dir.join("vectors.db");
        if vec_db.is_file() {
            match Connection::open_with_flags(
                &vec_db,
                rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
            ) {
                Ok(vconn) => {
                    sources.push("tdai:vectors.db".into());
                    let tables: Vec<String> = vconn
                        .prepare("SELECT name FROM sqlite_master WHERE type='table'")
                        .and_then(|mut st| {
                            let rows = st.query_map([], |r| r.get::<_, String>(0))?;
                            Ok(rows.filter_map(Result::ok).collect())
                        })
                        .unwrap_or_default();

                    for tbl in tables {
                        if tbl.starts_with("sqlite_") || tbl.contains("fts") {
                            continue;
                        }
                        let cols: Vec<String> = vconn
                            .prepare(&format!("PRAGMA table_info(\"{tbl}\")"))
                            .and_then(|mut st| {
                                let rows = st.query_map([], |r| r.get::<_, String>(1))?;
                                Ok(rows.filter_map(Result::ok).collect())
                            })
                            .unwrap_or_default();
                        for col in ["content", "text", "summary", "memory", "fact", "document"] {
                            if cols.iter().any(|c| c.eq_ignore_ascii_case(col)) {
                                let sql = format!(
                                    "SELECT \"{col}\" FROM \"{tbl}\" WHERE \"{col}\" IS NOT NULL LIMIT 20000"
                                );
                                if let Ok(mut st) = vconn.prepare(&sql)
                                    && let Ok(rows) = st.query_map([], |r| r.get::<_, String>(0))
                                {
                                    let src = format!("tdai:vectors.db/{tbl}");
                                    for text in rows.flatten() {
                                        if self.insert_memory_chunk(&src, &text)? {
                                            imported += 1;
                                        } else {
                                            skipped += 1;
                                        }
                                    }
                                }
                                break;
                            }
                        }
                    }
                }
                Err(err) => {
                    warn!("只读打开 vectors.db 失败（跳过）: {err}");
                }
            }
        }

        Ok(MigrateReport {
            imported,
            skipped_duplicates: skipped,
            sources,
        })
    }

    pub fn list_unembedded_chunks(&self, model: &str, limit: usize) -> Result<Vec<(i64, String)>> {
        let conn = self.conn.lock().expect("sqlite mutex poisoned");
        let mut stmt = conn.prepare(
            "SELECT m.id, m.content FROM memories m \
             LEFT JOIN memory_embeddings e ON e.memory_id = m.id AND e.model = ?1 \
             WHERE e.memory_id IS NULL \
             ORDER BY m.id DESC LIMIT ?2",
        )?;
        let rows = stmt.query_map(params![model, limit as i64], |r| Ok((r.get(0)?, r.get(1)?)))?;
        Ok(rows.filter_map(Result::ok).collect())
    }

    pub fn save_embeddings(&self, model: &str, items: &[(i64, Vec<f32>)]) -> Result<usize> {
        let mut conn = self.conn.lock().expect("sqlite mutex poisoned");
        let tx = conn.transaction()?;
        let now = Utc::now().to_rfc3339();
        let mut saved = 0usize;
        for (id, vec) in items {
            if vec.is_empty() {
                continue;
            }
            let blob = f32_slice_to_bytes(vec);
            tx.execute(
                "INSERT OR REPLACE INTO memory_embeddings (memory_id, model, dim, vector, updated_at) \
                 VALUES (?1, ?2, ?3, ?4, ?5)",
                params![id, model, vec.len() as i64, blob, now],
            )?;
            saved += 1;
        }
        tx.commit()?;
        Ok(saved)
    }

    pub fn embedding_counts(&self, model: &str) -> (usize, usize) {
        let conn = self.conn.lock().expect("sqlite mutex poisoned");
        let total: i64 = conn
            .query_row("SELECT COUNT(*) FROM memories", [], |r| r.get(0))
            .unwrap_or(0);
        let embedded: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM memory_embeddings WHERE model = ?1",
                params![model],
                |r| r.get(0),
            )
            .unwrap_or(0);
        (embedded.max(0) as usize, total.max(0) as usize)
    }

    fn vector_recall_sync(
        &self,
        query_vec: &[f32],
        model: &str,
        limit: usize,
    ) -> Result<Vec<RecallHit>> {
        if query_vec.is_empty() || limit == 0 {
            return Ok(Vec::new());
        }
        let conn = self.conn.lock().expect("sqlite mutex poisoned");
        let mut stmt = conn.prepare(
            "SELECT m.source, m.content, e.vector \
             FROM memory_embeddings e JOIN memories m ON m.id = e.memory_id \
             WHERE e.model = ?1 AND e.dim = ?2",
        )?;
        let rows = stmt.query_map(params![model, query_vec.len() as i64], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, Vec<u8>>(2)?,
            ))
        })?;

        let mut scored: Vec<(f32, String, String)> = Vec::new();
        for row in rows.flatten() {
            let (source, content, blob) = row;
            let vec = bytes_to_f32_vec(&blob);
            let sim = cosine_similarity(query_vec, &vec);
            if sim > 0.2 {
                scored.push((sim, source, content));
            }
        }
        scored.sort_by(|a, b| b.0.total_cmp(&a.0));
        Ok(scored
            .into_iter()
            .take(limit)
            .map(|(sim, source, content)| RecallHit {
                source,
                snippet: truncate_snippet(&content, 260),
                score: sim as f64,
            })
            .collect())
    }

    fn recall_sync(&self, query: &str, limit: usize) -> Result<Vec<RecallHit>> {
        let conn = self.conn.lock().expect("sqlite mutex poisoned");
        let mut hits: Vec<RecallHit> = Vec::new();
        let mut seen: HashSet<String> = HashSet::new();

        // 策略 1：FTS5 关键词匹配（英文/空格分词极快）
        let fts_terms = extract_search_tokens(query);
        if !fts_terms.is_empty() {
            let fts_expr = fts_terms
                .iter()
                .take(6)
                .map(|t| format!("\"{}\"", t.replace('"', "")))
                .collect::<Vec<_>>()
                .join(" OR ");
            if let Ok(mut stmt) = conn.prepare(
                "SELECT m.source, m.content, bm25(memories_fts) AS rank \
                 FROM memories_fts JOIN memories m ON m.id = memories_fts.rowid \
                 WHERE memories_fts MATCH ?1 \
                 ORDER BY rank ASC LIMIT ?2",
            ) && let Ok(rows) = stmt.query_map(params![fts_expr, limit as i64], |r| {
                Ok(RecallHit {
                    source: r.get(0)?,
                    snippet: truncate_snippet(&r.get::<_, String>(1)?, 260),
                    score: -r.get::<_, f64>(2).unwrap_or(0.0),
                })
            }) {
                for hit in rows.flatten() {
                    if seen.insert(hit.snippet.clone()) {
                        hits.push(hit);
                    }
                }
            }
        }

        // 策略 2：中文连续短语 LIKE 补招（解决 unicode61 对无空格中文分词不切词的问题）
        if hits.len() < limit {
            let cjk_grams = extract_cjk_phrases(query);
            for phrase in cjk_grams.into_iter().take(4) {
                if hits.len() >= limit {
                    break;
                }
                let pattern = format!("%{phrase}%");
                let remain = (limit - hits.len()) as i64;
                if let Ok(mut stmt) = conn.prepare(
                    "SELECT source, content FROM memories \
                     WHERE content LIKE ?1 ORDER BY id DESC LIMIT ?2",
                ) && let Ok(rows) = stmt.query_map(params![pattern, remain], |r| {
                    Ok(RecallHit {
                        source: r.get(0)?,
                        snippet: truncate_snippet(&r.get::<_, String>(1)?, 260),
                        score: 1.0,
                    })
                }) {
                    for hit in rows.flatten() {
                        if seen.insert(hit.snippet.clone()) {
                            hits.push(hit);
                        }
                    }
                }
            }
        }

        Ok(hits)
    }
}

#[async_trait]
impl SessionStore for SqliteMemoryStore {
    async fn load_messages(&self, session_id: &str, limit: usize) -> Result<Vec<ChatMessage>> {
        let conn = Arc::clone(&self.conn);
        let sid = session_id.to_string();
        tokio::task::spawn_blocking(move || {
            let conn = conn.lock().expect("sqlite mutex poisoned");
            let mut stmt = conn.prepare(
                "SELECT payload_json FROM (\
                    SELECT seq, payload_json FROM messages WHERE session_id = ?1 \
                    ORDER BY seq DESC LIMIT ?2\
                 ) ORDER BY seq ASC",
            )?;
            let rows = stmt.query_map(params![sid, limit as i64], |r| r.get::<_, String>(0))?;
            let mut msgs = Vec::new();
            for raw in rows.flatten() {
                if let Ok(msg) = serde_json::from_str::<ChatMessage>(&raw) {
                    msgs.push(msg);
                }
            }
            Ok(msgs)
        })
        .await?
    }

    async fn append_message(&self, session_id: &str, msg: &ChatMessage) -> Result<()> {
        let conn = Arc::clone(&self.conn);
        let sid = session_id.to_string();
        let id = msg.id.clone();
        let role = format!("{:?}", msg.role).to_lowercase();
        let payload_json = serde_json::to_string(msg)?;
        let plain_text = msg.plain_text();
        let created_at = msg.created_at.to_rfc3339();
        tokio::task::spawn_blocking(move || {
            let conn = conn.lock().expect("sqlite mutex poisoned");
            conn.execute(
                "INSERT OR REPLACE INTO messages (id, session_id, role, payload_json, plain_text, created_at) \
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                params![id, sid, role, payload_json, plain_text, created_at],
            )?;
            Ok(())
        })
        .await?
    }

    async fn replace_messages(&self, session_id: &str, messages: &[ChatMessage]) -> Result<()> {
        let conn = Arc::clone(&self.conn);
        let sid = session_id.to_string();
        let items: Vec<(String, String, String, String, String)> = messages
            .iter()
            .map(|m| {
                Ok((
                    m.id.clone(),
                    format!("{:?}", m.role).to_lowercase(),
                    serde_json::to_string(m)?,
                    m.plain_text(),
                    m.created_at.to_rfc3339(),
                ))
            })
            .collect::<Result<_>>()?;
        tokio::task::spawn_blocking(move || {
            let mut conn = conn.lock().expect("sqlite mutex poisoned");
            let tx = conn.transaction()?;
            tx.execute("DELETE FROM messages WHERE session_id = ?1", params![sid])?;
            for (id, role, payload, plain, ts) in items {
                tx.execute(
                    "INSERT INTO messages (id, session_id, role, payload_json, plain_text, created_at) \
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                    params![id, sid, role, payload, plain, ts],
                )?;
            }
            tx.commit()?;
            Ok(())
        })
        .await?
    }

    async fn clear_session(&self, session_id: &str) -> Result<()> {
        let conn = Arc::clone(&self.conn);
        let sid = session_id.to_string();
        tokio::task::spawn_blocking(move || {
            let conn = conn.lock().expect("sqlite mutex poisoned");
            conn.execute("DELETE FROM messages WHERE session_id = ?1", params![sid])?;
            Ok(())
        })
        .await?
    }

    async fn delete_messages_by_ids(&self, session_id: &str, ids: &[String]) -> Result<usize> {
        if ids.is_empty() {
            return Ok(0);
        }
        let conn = Arc::clone(&self.conn);
        let sid = session_id.to_string();
        let id_list = ids.to_vec();
        tokio::task::spawn_blocking(move || {
            let mut conn = conn.lock().expect("sqlite mutex poisoned");
            let tx = conn.transaction()?;
            let mut deleted = 0usize;
            for id in &id_list {
                deleted += tx.execute(
                    "DELETE FROM messages WHERE session_id = ?1 AND id = ?2",
                    params![sid, id],
                )?;
            }
            tx.commit()?;
            Ok(deleted)
        })
        .await?
    }

    async fn recall(&self, query: &str, limit: usize) -> Result<Vec<RecallHit>> {
        let q = query.to_string();
        let store_conn = Arc::clone(&self.conn);
        let db_path = self.db_path.clone();
        tokio::task::spawn_blocking(move || {
            let tmp = SqliteMemoryStore {
                conn: store_conn,
                db_path,
            };
            tmp.recall_sync(&q, limit)
        })
        .await?
    }

    async fn vector_recall(
        &self,
        query_vec: &[f32],
        model: &str,
        limit: usize,
    ) -> Result<Vec<RecallHit>> {
        let qv = query_vec.to_vec();
        let mdl = model.to_string();
        let store_conn = Arc::clone(&self.conn);
        let db_path = self.db_path.clone();
        tokio::task::spawn_blocking(move || {
            let tmp = SqliteMemoryStore {
                conn: store_conn,
                db_path,
            };
            tmp.vector_recall_sync(&qv, &mdl, limit)
        })
        .await?
    }

    async fn list_sessions(&self) -> Result<Vec<SessionSummary>> {
        let conn = Arc::clone(&self.conn);
        tokio::task::spawn_blocking(move || {
            let conn = conn.lock().expect("sqlite mutex poisoned");
            let mut stmt = conn.prepare(
                "SELECT session_id, COUNT(*), MAX(created_at) FROM messages \
                 GROUP BY session_id ORDER BY MAX(seq) DESC LIMIT 100",
            )?;
            let rows = stmt.query_map([], |r| {
                let sid: String = r.get(0)?;
                let cnt: i64 = r.get(1)?;
                let ts: String = r.get(2)?;
                let updated_at = DateTime::parse_from_rfc3339(&ts)
                    .map(|d| d.with_timezone(&Utc))
                    .unwrap_or_else(|_| Utc::now());
                Ok(SessionSummary {
                    session_id: sid,
                    message_count: cnt.max(0) as usize,
                    updated_at,
                })
            })?;
            Ok(rows.filter_map(Result::ok).collect())
        })
        .await?
    }
}

fn split_markdown_chunks(text: &str, max_chars: usize) -> Vec<String> {
    let mut chunks = Vec::new();
    let mut current = String::new();
    for para in text.split("\n\n") {
        let p = para.trim();
        if p.is_empty() {
            continue;
        }
        if !current.is_empty() && current.chars().count() + p.chars().count() > max_chars {
            chunks.push(std::mem::take(&mut current));
        }
        if p.chars().count() > max_chars {
            let chars: Vec<char> = p.chars().collect();
            for slice in chars.chunks(max_chars) {
                chunks.push(slice.iter().collect());
            }
        } else {
            if !current.is_empty() {
                current.push_str("\n\n");
            }
            current.push_str(p);
        }
    }
    if !current.is_empty() {
        chunks.push(current);
    }
    chunks
}

fn extract_search_tokens(q: &str) -> Vec<String> {
    q.split(|c: char| !c.is_alphanumeric() && c != '_' && c != '-')
        .map(str::trim)
        .filter(|s| s.chars().count() >= 2)
        .map(ToString::to_string)
        .collect()
}

/// 从中文提问中提取 2~4 字有意义的检索短语，避开纯助词
fn extract_cjk_phrases(q: &str) -> Vec<String> {
    let stop: HashSet<&str> = [
        "你好", "在吗", "什么", "怎么", "一下", "我们", "你们", "这个", "那个", "觉得", "可以",
        "不是", "就是", "还是", "有没有", "能不能", "帮我", "今天", "现在",
    ]
    .into_iter()
    .collect();

    let mut runs: Vec<String> = Vec::new();
    let mut buf = String::new();
    for ch in q.chars() {
        if ('\u{4E00}'..='\u{9FFF}').contains(&ch) {
            buf.push(ch);
        } else if !buf.is_empty() {
            runs.push(std::mem::take(&mut buf));
        }
    }
    if !buf.is_empty() {
        runs.push(buf);
    }

    let mut phrases = Vec::new();
    for run in runs {
        let chars: Vec<char> = run.chars().collect();
        if chars.len() >= 2 && chars.len() <= 4 {
            let s: String = chars.iter().collect();
            if !stop.contains(s.as_str()) {
                phrases.push(s);
            }
        } else if chars.len() > 4 {
            // 优先取 3 字和 2 字滑窗
            for win in chars.windows(3).step_by(2) {
                let s: String = win.iter().collect();
                if !stop.contains(s.as_str()) {
                    phrases.push(s);
                }
            }
            for win in chars.windows(2).step_by(2) {
                let s: String = win.iter().collect();
                if !stop.contains(s.as_str()) && !phrases.contains(&s) {
                    phrases.push(s);
                }
            }
        }
    }
    phrases
}

fn truncate_snippet(s: &str, max_chars: usize) -> String {
    let compact = s.replace('\n', " ");
    if compact.chars().count() <= max_chars {
        compact
    } else {
        compact.chars().take(max_chars).collect::<String>() + "..."
    }
}

#[async_trait]
impl ReminderStore for SqliteMemoryStore {
    async fn add_reminder(&self, rec: &ReminderRecord) -> Result<()> {
        let conn = self.conn.lock().map_err(|_| anyhow::anyhow!("DB 锁污染"))?;
        conn.execute(
            "INSERT OR REPLACE INTO reminders
             (id, session_id, channel, title, message, fire_at, repeat_spec, status, created_at, last_fired_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)",
            params![
                rec.id,
                rec.session_id,
                rec.channel,
                rec.title,
                rec.message,
                rec.fire_at.to_rfc3339(),
                rec.repeat_spec,
                rec.status,
                rec.created_at.to_rfc3339(),
                rec.last_fired_at.map(|t| t.to_rfc3339()),
            ],
        )?;
        Ok(())
    }

    async fn list_reminders(&self, include_done: bool) -> Result<Vec<ReminderRecord>> {
        let conn = self.conn.lock().map_err(|_| anyhow::anyhow!("DB 锁污染"))?;
        let sql = if include_done {
            "SELECT id, session_id, channel, title, message, fire_at, repeat_spec, status, created_at, last_fired_at
             FROM reminders ORDER BY fire_at ASC LIMIT 100"
        } else {
            "SELECT id, session_id, channel, title, message, fire_at, repeat_spec, status, created_at, last_fired_at
             FROM reminders WHERE status = 'pending' ORDER BY fire_at ASC LIMIT 100"
        };
        let mut stmt = conn.prepare(sql)?;
        let rows = stmt.query_map([], parse_reminder_row)?;
        let mut out = Vec::new();
        for r in rows {
            out.push(r?);
        }
        Ok(out)
    }

    async fn cancel_reminder(&self, id: &str) -> Result<bool> {
        let conn = self.conn.lock().map_err(|_| anyhow::anyhow!("DB 锁污染"))?;
        let affected = conn.execute(
            "UPDATE reminders SET status = 'cancelled' WHERE id = ?1 AND status = 'pending'",
            params![id],
        )?;
        Ok(affected > 0)
    }

    async fn take_due_reminders(
        &self,
        now: DateTime<Utc>,
        tz_offset_secs: i32,
    ) -> Result<Vec<ReminderRecord>> {
        let conn = self.conn.lock().map_err(|_| anyhow::anyhow!("DB 锁污染"))?;
        let now_str = now.to_rfc3339();
        let mut stmt = conn.prepare(
            "SELECT id, session_id, channel, title, message, fire_at, repeat_spec, status, created_at, last_fired_at
             FROM reminders
             WHERE status = 'pending' AND fire_at <= ?1
             ORDER BY fire_at ASC",
        )?;
        let rows = stmt.query_map(params![now_str], parse_reminder_row)?;
        let mut due = Vec::new();
        for r in rows {
            due.push(r?);
        }
        drop(stmt);

        for rec in &due {
            if let Some(spec) = rec.repeat_spec.as_deref()
                && let Some(next_fire) = compute_next_repeat_fire(now, spec, tz_offset_secs)
            {
                conn.execute(
                    "UPDATE reminders SET fire_at = ?1, last_fired_at = ?2 WHERE id = ?3",
                    params![next_fire.to_rfc3339(), now.to_rfc3339(), rec.id],
                )?;
            } else {
                conn.execute(
                    "UPDATE reminders SET status = 'done', last_fired_at = ?1 WHERE id = ?2",
                    params![now.to_rfc3339(), rec.id],
                )?;
            }
        }
        Ok(due)
    }
}

#[async_trait]
impl SecurityStore for SqliteMemoryStore {
    async fn upsert_known_user(&self, rec: &KnownUserRecord) -> Result<()> {
        let conn = self.conn.lock().map_err(|_| anyhow::anyhow!("DB 锁污染"))?;
        conn.execute(
            "INSERT INTO known_users (user_id, channel, last_group_id, observed_name, alias, last_snippet, last_seen_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
             ON CONFLICT(user_id) DO UPDATE SET
                channel = excluded.channel,
                last_group_id = COALESCE(excluded.last_group_id, known_users.last_group_id),
                observed_name = COALESCE(excluded.observed_name, known_users.observed_name),
                alias = COALESCE(excluded.alias, known_users.alias),
                last_snippet = COALESCE(excluded.last_snippet, known_users.last_snippet),
                last_seen_at = excluded.last_seen_at",
            params![
                rec.user_id,
                rec.channel,
                rec.last_group_id,
                rec.observed_name,
                rec.alias,
                rec.last_snippet,
                rec.last_seen_at.to_rfc3339()
            ],
        )?;
        Ok(())
    }

    async fn list_known_users(&self, limit: usize) -> Result<Vec<KnownUserRecord>> {
        let conn = self.conn.lock().map_err(|_| anyhow::anyhow!("DB 锁污染"))?;
        let mut stmt = conn.prepare(
            "SELECT user_id, channel, last_group_id, observed_name, alias, last_snippet, last_seen_at
             FROM known_users
             ORDER BY last_seen_at DESC
             LIMIT ?1",
        )?;
        let rows = stmt.query_map(params![limit.clamp(1, 200) as i64], parse_known_user_row)?;
        let mut out = Vec::new();
        for r in rows {
            out.push(r?);
        }
        Ok(out)
    }

    async fn find_known_users(&self, query: &str, limit: usize) -> Result<Vec<KnownUserRecord>> {
        let conn = self.conn.lock().map_err(|_| anyhow::anyhow!("DB 锁污染"))?;
        let q = format!("%{}%", query.trim().to_ascii_lowercase());
        let mut stmt = conn.prepare(
            "SELECT user_id, channel, last_group_id, observed_name, alias, last_snippet, last_seen_at
             FROM known_users
             WHERE lower(user_id) LIKE ?1
                OR lower(COALESCE(observed_name, '')) LIKE ?1
                OR lower(COALESCE(alias, '')) LIKE ?1
                OR lower(COALESCE(last_snippet, '')) LIKE ?1
             ORDER BY last_seen_at DESC
             LIMIT ?2",
        )?;
        let rows = stmt.query_map(params![q, limit.clamp(1, 50) as i64], parse_known_user_row)?;
        let mut out = Vec::new();
        for r in rows {
            out.push(r?);
        }
        Ok(out)
    }

    async fn set_known_user_alias(&self, user_id: &str, alias: &str) -> Result<()> {
        let conn = self.conn.lock().map_err(|_| anyhow::anyhow!("DB 锁污染"))?;
        let updated = conn.execute(
            "UPDATE known_users SET alias = ?1 WHERE user_id = ?2",
            params![alias.trim(), user_id.trim()],
        )?;
        if updated == 0 {
            conn.execute(
                "INSERT INTO known_users (user_id, channel, last_group_id, observed_name, alias, last_snippet, last_seen_at)
                 VALUES (?1, 'qqbot', NULL, NULL, ?2, NULL, ?3)",
                params![user_id.trim(), alias.trim(), Utc::now().to_rfc3339()],
            )?;
        }
        Ok(())
    }

    async fn record_security_audit(&self, rec: &SecurityAuditRecord) -> Result<()> {
        let conn = self.conn.lock().map_err(|_| anyhow::anyhow!("DB 锁污染"))?;
        conn.execute(
            "INSERT INTO security_audit (timestamp, session_id, channel, sender_id, actor_role, tool_name, risk_tier, tainted, decision, reason, args_preview)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)",
            params![
                rec.timestamp.to_rfc3339(),
                rec.session_id,
                rec.channel,
                rec.sender_id,
                rec.actor_role,
                rec.tool_name,
                rec.risk_tier,
                if rec.tainted { 1i64 } else { 0i64 },
                rec.decision,
                rec.reason,
                rec.args_preview
            ],
        )?;
        Ok(())
    }

    async fn list_security_audits(&self, limit: usize) -> Result<Vec<SecurityAuditRecord>> {
        let conn = self.conn.lock().map_err(|_| anyhow::anyhow!("DB 锁污染"))?;
        let mut stmt = conn.prepare(
            "SELECT id, timestamp, session_id, channel, sender_id, actor_role, tool_name, risk_tier, tainted, decision, reason, args_preview
             FROM security_audit
             ORDER BY id DESC
             LIMIT ?1",
        )?;
        let rows = stmt.query_map(params![limit.clamp(1, 500) as i64], |row| {
            let ts_raw: String = row.get(1)?;
            let timestamp = DateTime::parse_from_rfc3339(&ts_raw)
                .map(|d| d.with_timezone(&Utc))
                .unwrap_or_else(|_| Utc::now());
            let tainted_i: i64 = row.get(8)?;
            Ok(SecurityAuditRecord {
                id: row.get(0)?,
                timestamp,
                session_id: row.get(2)?,
                channel: row.get(3)?,
                sender_id: row.get(4)?,
                actor_role: row.get(5)?,
                tool_name: row.get(6)?,
                risk_tier: row.get(7)?,
                tainted: tainted_i != 0,
                decision: row.get(9)?,
                reason: row.get(10)?,
                args_preview: row.get(11)?,
            })
        })?;
        let mut out = Vec::new();
        for r in rows {
            out.push(r?);
        }
        Ok(out)
    }
}

fn parse_message_ref_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<MessageRefRecord> {
    let is_bot_i: i64 = row.get(5)?;
    let ts_raw: String = row.get(8)?;
    let created_at = DateTime::parse_from_rfc3339(&ts_raw)
        .map(|d| d.with_timezone(&Utc))
        .unwrap_or_else(|_| Utc::now());
    Ok(MessageRefRecord {
        ref_idx: row.get(0)?,
        message_id: row.get(1)?,
        session_id: row.get(2)?,
        sender_id: row.get(3)?,
        sender_name: row.get(4)?,
        is_bot: is_bot_i != 0,
        content: row.get(6)?,
        attachments_summary: row.get(7)?,
        created_at,
    })
}

fn escape_like_pattern(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    for ch in raw.chars() {
        match ch {
            '\\' | '%' | '_' => {
                out.push('\\');
                out.push(ch);
            }
            _ => out.push(ch),
        }
    }
    out
}

#[async_trait]
impl MessageRefStore for SqliteMemoryStore {
    async fn upsert_message_ref(&self, rec: &MessageRefRecord) -> Result<()> {
        let key = rec.ref_idx.trim();
        if key.is_empty() {
            return Ok(());
        }
        let conn = self.conn.lock().map_err(|_| anyhow::anyhow!("DB 锁污染"))?;
        conn.execute(
            "INSERT INTO qq_ref_index (ref_idx, message_id, session_id, sender_id, sender_name, is_bot, content, attachments_summary, created_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)
             ON CONFLICT(ref_idx) DO UPDATE SET
                 message_id = CASE WHEN excluded.message_id != '' THEN excluded.message_id ELSE qq_ref_index.message_id END,
                 content = CASE WHEN length(excluded.content) >= length(qq_ref_index.content) THEN excluded.content ELSE qq_ref_index.content END,
                 attachments_summary = CASE WHEN excluded.attachments_summary != '' THEN excluded.attachments_summary ELSE qq_ref_index.attachments_summary END,
                 sender_name = COALESCE(excluded.sender_name, qq_ref_index.sender_name),
                 created_at = excluded.created_at",
            params![
                key,
                rec.message_id.trim(),
                rec.session_id.trim(),
                rec.sender_id.trim(),
                rec.sender_name.as_deref().map(str::trim).filter(|s| !s.is_empty()),
                if rec.is_bot { 1i64 } else { 0i64 },
                rec.content,
                rec.attachments_summary,
                rec.created_at.to_rfc3339(),
            ],
        )?;
        let count: i64 = conn.query_row("SELECT COUNT(1) FROM qq_ref_index", [], |r| r.get(0))?;
        if count > 12000 {
            let excess = count - 10000;
            conn.execute(
                "DELETE FROM qq_ref_index WHERE ref_idx IN (
                     SELECT ref_idx FROM qq_ref_index ORDER BY created_at ASC LIMIT ?1
                 )",
                params![excess],
            )?;
        }
        Ok(())
    }

    async fn get_message_ref(&self, key: &str) -> Result<Option<MessageRefRecord>> {
        let k = key.trim();
        if k.is_empty() {
            return Ok(None);
        }
        let conn = self.conn.lock().map_err(|_| anyhow::anyhow!("DB 锁污染"))?;
        let mut stmt = conn.prepare(
            "SELECT ref_idx, message_id, session_id, sender_id, sender_name, is_bot, content, attachments_summary, created_at
             FROM qq_ref_index WHERE ref_idx = ?1 LIMIT 1",
        )?;
        let mut rows = stmt.query_map(params![k], parse_message_ref_row)?;
        if let Some(res) = rows.next() {
            return Ok(Some(res?));
        }
        drop(rows);
        drop(stmt);

        let mut stmt2 = conn.prepare(
            "SELECT ref_idx, message_id, session_id, sender_id, sender_name, is_bot, content, attachments_summary, created_at
             FROM qq_ref_index WHERE message_id = ?1 AND message_id != '' ORDER BY created_at DESC LIMIT 1",
        )?;
        let mut rows2 = stmt2.query_map(params![k], parse_message_ref_row)?;
        if let Some(res) = rows2.next() {
            return Ok(Some(res?));
        }
        Ok(None)
    }

    async fn list_recent_message_refs(
        &self,
        session_id: &str,
        limit: usize,
        since: Option<DateTime<Utc>>,
    ) -> Result<Vec<MessageRefRecord>> {
        let sid = session_id.trim();
        if sid.is_empty() || limit == 0 {
            return Ok(Vec::new());
        }
        let conn = self.conn.lock().map_err(|_| anyhow::anyhow!("DB 锁污染"))?;
        let mut out = Vec::new();
        if let Some(since_ts) = since {
            let since_str = since_ts.to_rfc3339();
            let mut stmt = conn.prepare(
                "SELECT ref_idx, message_id, session_id, sender_id, sender_name, is_bot, content, attachments_summary, created_at
                 FROM qq_ref_index
                 WHERE session_id = ?1 AND created_at >= ?2
                 ORDER BY created_at DESC LIMIT ?3",
            )?;
            let rows = stmt.query_map(params![sid, since_str, limit as i64], parse_message_ref_row)?;
            for row in rows {
                out.push(row?);
            }
        } else {
            let mut stmt = conn.prepare(
                "SELECT ref_idx, message_id, session_id, sender_id, sender_name, is_bot, content, attachments_summary, created_at
                 FROM qq_ref_index
                 WHERE session_id = ?1
                 ORDER BY created_at DESC LIMIT ?2",
            )?;
            let rows = stmt.query_map(params![sid, limit as i64], parse_message_ref_row)?;
            for row in rows {
                out.push(row?);
            }
        }
        out.reverse();
        Ok(out)
    }

    async fn find_history_by_snippet(
        &self,
        session_id: &str,
        snippet: &str,
    ) -> Result<Option<HistorySnippetHit>> {
        let needle: String = snippet.trim().chars().take(60).collect();
        if needle.chars().count() < 4 {
            return Ok(None);
        }
        let pat = format!("%{}%", escape_like_pattern(&needle));
        let conn = self.conn.lock().map_err(|_| anyhow::anyhow!("DB 锁污染"))?;
        let mut stmt = conn.prepare(
            "SELECT role, created_at FROM messages
             WHERE session_id = ?1
               AND role IN ('user', 'assistant')
               AND plain_text LIKE ?2 ESCAPE '\\'
             ORDER BY seq DESC
             LIMIT 1",
        )?;
        let mut rows = stmt.query_map(params![session_id.trim(), pat], |row| {
            let role_s: String = row.get(0)?;
            let ts_raw: String = row.get(1)?;
            Ok((role_s, ts_raw))
        })?;
        if let Some(res) = rows.next() {
            let (role_s, ts_raw) = res?;
            let role = if role_s.eq_ignore_ascii_case("assistant") {
                Role::Assistant
            } else {
                Role::User
            };
            let created_at = DateTime::parse_from_rfc3339(&ts_raw)
                .map(|d| d.with_timezone(&Utc))
                .unwrap_or_else(|_| Utc::now());
            return Ok(Some(HistorySnippetHit { role, created_at }));
        }
        Ok(None)
    }
}

fn parse_known_user_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<KnownUserRecord> {
    let ts_raw: String = row.get(6)?;
    let last_seen_at = DateTime::parse_from_rfc3339(&ts_raw)
        .map(|d| d.with_timezone(&Utc))
        .unwrap_or_else(|_| Utc::now());
    Ok(KnownUserRecord {
        user_id: row.get(0)?,
        channel: row.get(1)?,
        last_group_id: row.get(2)?,
        observed_name: row.get(3)?,
        alias: row.get(4)?,
        last_snippet: row.get(5)?,
        last_seen_at,
    })
}

fn parse_reminder_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<ReminderRecord> {
    let fire_raw: String = row.get(5)?;
    let created_raw: String = row.get(8)?;
    let last_raw: Option<String> = row.get(9)?;
    let fire_at = DateTime::parse_from_rfc3339(&fire_raw)
        .map(|d| d.with_timezone(&Utc))
        .unwrap_or_else(|_| Utc::now());
    let created_at = DateTime::parse_from_rfc3339(&created_raw)
        .map(|d| d.with_timezone(&Utc))
        .unwrap_or_else(|_| Utc::now());
    let last_fired_at = last_raw.and_then(|s| {
        DateTime::parse_from_rfc3339(&s)
            .ok()
            .map(|d| d.with_timezone(&Utc))
    });
    Ok(ReminderRecord {
        id: row.get(0)?,
        session_id: row.get(1)?,
        channel: row.get(2)?,
        title: row.get(3)?,
        message: row.get(4)?,
        fire_at,
        repeat_spec: row.get(6)?,
        status: row.get(7)?,
        created_at,
        last_fired_at,
    })
}

/// 解析重复规则："daily:HH:MM" / "weekday:HH:MM" / "every:<secs>[s|m|h]"
pub fn compute_next_repeat_fire(
    now: DateTime<Utc>,
    spec: &str,
    tz_offset_secs: i32,
) -> Option<DateTime<Utc>> {
    let s = spec.trim().to_ascii_lowercase();
    if let Some(rest) = s.strip_prefix("every:") {
        let secs = parse_duration_secs(rest)?;
        return Some(now + ChronoDuration::seconds(secs.max(60) as i64));
    }
    let offset = FixedOffset::east_opt(tz_offset_secs)
        .unwrap_or_else(|| FixedOffset::east_opt(8 * 3600).expect("valid +08:00"));
    let local_now = now.with_timezone(&offset);

    if let Some(hm) = s.strip_prefix("daily:") {
        let t = NaiveTime::parse_from_str(hm.trim(), "%H:%M").ok()?;
        let mut date = local_now.date_naive();
        let mut cand = offset
            .from_local_datetime(&date.and_time(t))
            .single()?
            .with_timezone(&Utc);
        if cand <= now {
            date = date.succ_opt()?;
            cand = offset
                .from_local_datetime(&date.and_time(t))
                .single()?
                .with_timezone(&Utc);
        }
        return Some(cand);
    }

    if let Some(hm) = s.strip_prefix("weekday:") {
        let t = NaiveTime::parse_from_str(hm.trim(), "%H:%M").ok()?;
        let mut date = local_now.date_naive();
        for _ in 0..8 {
            let wd = date.weekday().number_from_monday();
            if wd <= 5
                && let Some(cand_local) = offset.from_local_datetime(&date.and_time(t)).single()
            {
                let cand = cand_local.with_timezone(&Utc);
                if cand > now {
                    return Some(cand);
                }
            }
            date = date.succ_opt()?;
        }
    }
    None
}

pub fn parse_duration_secs(raw: &str) -> Option<u64> {
    let s = raw.trim().to_ascii_lowercase();
    if let Some(v) = s.strip_suffix('h') {
        v.trim().parse::<u64>().ok().map(|n| n * 3600)
    } else if let Some(v) = s.strip_suffix('m') {
        v.trim().parse::<u64>().ok().map(|n| n * 60)
    } else if let Some(v) = s.strip_suffix('s') {
        v.trim().parse::<u64>().ok()
    } else {
        s.parse::<u64>().ok()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn sqlite_chinese_recall_and_session_roundtrip() {
        let tmp = std::env::temp_dir().join(format!("cheshire_test_{}.db", uuid::Uuid::new_v4()));
        let store = SqliteMemoryStore::open(tmp.clone()).unwrap();
        store
            .insert_memory_chunk("MEMORY.md", "示例助手支持通过本地 TTS 引擎切换不同的情绪音色。")
            .unwrap();
        let hits = store.recall("情绪音色怎么切换", 3).await.unwrap();
        assert!(!hits.is_empty());
        assert!(hits[0].snippet.contains("TTS"));

        let msg = ChatMessage::user_text("测试落库");
        store.append_message("s1", &msg).await.unwrap();
        let loaded = store.load_messages("s1", 10).await.unwrap();
        assert_eq!(loaded.len(), 1);
        assert_eq!(loaded[0].plain_text(), "测试落库");

        // 校验持久化定时提醒 CRUD 与到期触发
        let now = Utc::now();
        let rec = ReminderRecord {
            id: "rem-1".into(),
            session_id: "qqbot:c2c:test".into(),
            channel: "qqbot".into(),
            title: "喝水".into(),
            message: "记得喝杯温水".into(),
            fire_at: now - ChronoDuration::seconds(5),
            repeat_spec: None,
            status: "pending".into(),
            created_at: now,
            last_fired_at: None,
        };
        store.add_reminder(&rec).await.unwrap();
        assert_eq!(store.list_reminders(false).await.unwrap().len(), 1);
        let due = store.take_due_reminders(now, 8 * 3600).await.unwrap();
        assert_eq!(due.len(), 1);
        assert_eq!(due[0].title, "喝水");
        assert!(store.list_reminders(false).await.unwrap().is_empty());

        let _ = fs::remove_file(tmp);
    }

    #[tokio::test]
    async fn qq_ref_index_and_history_snippet_roundtrip() {
        let tmp = std::env::temp_dir().join(format!("cheshire_ref_test_{}.db", uuid::Uuid::new_v4()));
        let store = SqliteMemoryStore::open(tmp.clone()).unwrap();
        let now = Utc::now();

        let rec = MessageRefRecord {
            ref_idx: "REFIDX_abc123".into(),
            message_id: "ROBOT1.0_msg999".into(),
            session_id: "qqbot:c2c:owner".into(),
            sender_id: "1000000001".into(),
            sender_name: Some("小助手".into()),
            is_bot: true,
            content: "泡完澡记得把头发吹干哦～".into(),
            attachments_summary: String::new(),
            created_at: now,
        };
        store.upsert_message_ref(&rec).await.unwrap();

        let hit_by_ref = store.get_message_ref("REFIDX_abc123").await.unwrap().unwrap();
        assert!(hit_by_ref.is_bot);
        assert_eq!(hit_by_ref.sender_name.as_deref(), Some("小助手"));
        assert!(hit_by_ref.content.contains("头发吹干"));

        let hit_by_mid = store.get_message_ref("ROBOT1.0_msg999").await.unwrap().unwrap();
        assert_eq!(hit_by_mid.ref_idx, "REFIDX_abc123");

        let bot_msg = ChatMessage::assistant("昨天那句晚安记得盖好被子哦".into(), None, Vec::new());
        store.append_message("qqbot:c2c:owner", &bot_msg).await.unwrap();
        let hist_hit = store
            .find_history_by_snippet("qqbot:c2c:owner", "记得盖好被子")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(hist_hit.role, Role::Assistant);

        let user_msg = ChatMessage::user_text("100%测试_带通配符的消息");
        store.append_message("qqbot:c2c:owner", &user_msg).await.unwrap();
        let hist_user = store
            .find_history_by_snippet("qqbot:c2c:owner", "100%测试_带通配符")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(hist_user.role, Role::User);
        assert!(
            store
                .find_history_by_snippet("qqbot:c2c:owner", "不存在的片段xyz")
                .await
                .unwrap()
                .is_none()
        );

        // 测试 list_recent_message_refs 按时间升序返回且遵守 since/limit 过滤
        let t_old = now - chrono::Duration::hours(24);
        let t_mid = now - chrono::Duration::minutes(30);
        let t_new = now - chrono::Duration::minutes(5);
        for (idx, ts, body) in [
            ("REF_G1", t_old, "昨天的旧闲聊"),
            ("REF_G2", t_mid, "半小时前讨论地点"),
            ("REF_G3", t_new, "刚刚发的位置卡片"),
        ] {
            store
                .upsert_message_ref(&MessageRefRecord {
                    ref_idx: idx.into(),
                    message_id: format!("MSG_{idx}"),
                    session_id: "qqbot:group:G_TEST".into(),
                    sender_id: "U1".into(),
                    sender_name: Some("群友甲".into()),
                    is_bot: false,
                    content: body.into(),
                    attachments_summary: String::new(),
                    created_at: ts,
                })
                .await
                .unwrap();
        }
        let recent = store
            .list_recent_message_refs(
                "qqbot:group:G_TEST",
                10,
                Some(now - chrono::Duration::hours(12)),
            )
            .await
            .unwrap();
        assert_eq!(recent.len(), 2);
        assert_eq!(recent[0].ref_idx, "REF_G2");
        assert_eq!(recent[1].ref_idx, "REF_G3");

        let capped = store
            .list_recent_message_refs("qqbot:group:G_TEST", 1, None)
            .await
            .unwrap();
        assert_eq!(capped.len(), 1);
        assert_eq!(capped[0].ref_idx, "REF_G3");

        let _ = fs::remove_file(tmp);
    }
}
