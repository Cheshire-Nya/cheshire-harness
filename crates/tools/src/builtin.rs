//! 内置核心工具：文件读写编辑、目录与内容检索、安全进程组 Shell、SKILL.md 按需加载、记忆搜索/写入、A2A 互发。

use crate::registry::ToolHandler;
use async_trait::async_trait;
use cheshire_core::embedding::{embed_texts, rrf_merge};
use cheshire_core::kv_prompt::parse_timezone_offset_secs;
use cheshire_core::rerank::rerank_hits;
use cheshire_core::{
    ConfigStore, SessionStore, ToolCallContext, ToolDefinition, ToolOutput,
    check_catastrophic_shell, check_sensitive_path, check_shell_command,
};
use cheshire_memory::{SqliteMemoryStore, WorkspaceLoader};
use reqwest::Client;
use serde_json::{Value, json};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;
use tokio::process::Command;
use uuid::Uuid;

/// 创建全部内置工具集合
pub fn build_builtin_tools(
    config: Arc<ConfigStore>,
    memory: Arc<SqliteMemoryStore>,
    http: Client,
) -> Vec<Arc<dyn ToolHandler>> {
    vec![
        Arc::new(ReadFileTool { config: Arc::clone(&config) }),
        Arc::new(WriteFileTool { config: Arc::clone(&config) }),
        Arc::new(EditFileTool { config: Arc::clone(&config) }),
        Arc::new(ListDirTool { config: Arc::clone(&config) }),
        Arc::new(SearchFilesTool { config: Arc::clone(&config) }),
        Arc::new(ExecShellTool { config: Arc::clone(&config) }),
        Arc::new(LoadSkillTool { config: Arc::clone(&config) }),
        Arc::new(MemorySearchTool {
            config: Arc::clone(&config),
            memory: Arc::clone(&memory),
            http: http.clone(),
        }),
        Arc::new(MemoryAppendTool {
            config: Arc::clone(&config),
            memory,
        }),
        Arc::new(A2aSendTool { config, http }),
    ]
}

fn resolve_path(workspace: &Path, input: &str) -> PathBuf {
    let p = Path::new(input);
    if p.is_absolute() {
        p.to_path_buf()
    } else {
        workspace.join(p)
    }
}

// ---------------- read_file ----------------

struct ReadFileTool {
    config: Arc<ConfigStore>,
}

#[async_trait]
impl ToolHandler for ReadFileTool {
    fn definition(&self) -> ToolDefinition {
        ToolDefinition {
            name: "read_file".into(),
            description: "读取文本文件内容（支持相对工作区路径或绝对路径，以及按行区间截取）。".into(),
            parameters: json!({
                "type": "object",
                "properties": {
                    "path": { "type": "string", "description": "文件路径（相对 workspace 或绝对路径）" },
                    "start_line": { "type": "integer", "description": "起始行号（从 1 开始，可选）" },
                    "end_line": { "type": "integer", "description": "结束行号（含，可选）" }
                },
                "required": ["path"]
            }),
            has_side_effects: false,
        }
    }

    async fn call(&self, args: Value, ctx: &ToolCallContext) -> ToolOutput {
        let Some(path_str) = args.get("path").and_then(Value::as_str) else {
            return ToolOutput::err("缺少参数 path");
        };
        let cfg = self.config.snapshot().await;
        let full = resolve_path(&cfg.agent.workspace, path_str);
        if !ctx.approved_sensitive_access
            && let Err(e) = check_sensitive_path(&full, &cfg.security)
        {
            return ToolOutput::err(e);
        }
        let raw = match fs::read_to_string(&full) {
            Ok(s) => s,
            Err(e) => return ToolOutput::err(format!("读取 {} 失败: {e}", full.display())),
        };
        let lines: Vec<&str> = raw.lines().collect();
        let total = lines.len();
        let start = args
            .get("start_line")
            .and_then(Value::as_u64)
            .map(|v| v.max(1) as usize)
            .unwrap_or(1);
        let end = args
            .get("end_line")
            .and_then(Value::as_u64)
            .map(|v| v as usize)
            .unwrap_or_else(|| (start + 399).min(total));
        if start > total && total > 0 {
            return ToolOutput::ok(format!("文件共 {total} 行，start_line={start} 超出范围"));
        }
        let slice_end = end.min(total);
        let mut out = format!("# {} (lines {}-{} / {})\n", full.display(), start, slice_end, total);
        for (i, line) in lines
            .iter()
            .enumerate()
            .skip(start.saturating_sub(1))
            .take(slice_end.saturating_sub(start.saturating_sub(1)))
        {
            out.push_str(&format!("{}: {line}\n", i + 1));
            if out.len() > 28_000 {
                out.push_str("\n[... 内容过长已截断，请指定更小行区间 ...]");
                break;
            }
        }
        ToolOutput::ok(out)
    }
}

// ---------------- write_file ----------------

struct WriteFileTool {
    config: Arc<ConfigStore>,
}

#[async_trait]
impl ToolHandler for WriteFileTool {
    fn definition(&self) -> ToolDefinition {
        ToolDefinition {
            name: "write_file".into(),
            description: "创建、覆盖或追加写入文件（自动创建父目录）。".into(),
            parameters: json!({
                "type": "object",
                "properties": {
                    "path": { "type": "string" },
                    "content": { "type": "string" },
                    "append": { "type": "boolean", "description": "true 为追加，默认 false 覆盖" }
                },
                "required": ["path", "content"]
            }),
            has_side_effects: true,
        }
    }

    async fn call(&self, args: Value, ctx: &ToolCallContext) -> ToolOutput {
        let Some(path_str) = args.get("path").and_then(Value::as_str) else {
            return ToolOutput::err("缺少参数 path");
        };
        let Some(content) = args.get("content").and_then(Value::as_str) else {
            return ToolOutput::err("缺少参数 content");
        };
        let append = args.get("append").and_then(Value::as_bool).unwrap_or(false);
        let cfg = self.config.snapshot().await;
        let full = resolve_path(&cfg.agent.workspace, path_str);
        if !ctx.approved_sensitive_access
            && let Err(e) = check_sensitive_path(&full, &cfg.security)
        {
            return ToolOutput::err(e);
        }
        if let Some(parent) = full.parent()
            && let Err(e) = fs::create_dir_all(parent)
        {
            return ToolOutput::err(format!("创建目录失败: {e}"));
        }
        let res = if append {
            use std::io::Write;
            fs::OpenOptions::new()
                .create(true)
                .append(true)
                .open(&full)
                .and_then(|mut f| f.write_all(content.as_bytes()))
        } else {
            fs::write(&full, content.as_bytes())
        };
        match res {
            Ok(_) => ToolOutput::ok(format!(
                "已{} {} ({} 字节)",
                if append { "追加写入" } else { "写入" },
                full.display(),
                content.len()
            )),
            Err(e) => ToolOutput::err(format!("写入失败: {e}")),
        }
    }
}

// ---------------- edit_file ----------------

struct EditFileTool {
    config: Arc<ConfigStore>,
}

#[async_trait]
impl ToolHandler for EditFileTool {
    fn definition(&self) -> ToolDefinition {
        ToolDefinition {
            name: "edit_file".into(),
            description: "对已有文件执行精确字符串替换。".into(),
            parameters: json!({
                "type": "object",
                "properties": {
                    "path": { "type": "string" },
                    "target": { "type": "string", "description": "要替换的精确原文本" },
                    "replacement": { "type": "string", "description": "替换后的新文本" }
                },
                "required": ["path", "target", "replacement"]
            }),
            has_side_effects: true,
        }
    }

    async fn call(&self, args: Value, ctx: &ToolCallContext) -> ToolOutput {
        let Some(path_str) = args.get("path").and_then(Value::as_str) else {
            return ToolOutput::err("缺少参数 path");
        };
        let Some(target) = args.get("target").and_then(Value::as_str) else {
            return ToolOutput::err("缺少参数 target");
        };
        let Some(replacement) = args.get("replacement").and_then(Value::as_str) else {
            return ToolOutput::err("缺少参数 replacement");
        };
        let cfg = self.config.snapshot().await;
        let full = resolve_path(&cfg.agent.workspace, path_str);
        if !ctx.approved_sensitive_access
            && let Err(e) = check_sensitive_path(&full, &cfg.security)
        {
            return ToolOutput::err(e);
        }
        let raw = match fs::read_to_string(&full) {
            Ok(s) => s,
            Err(e) => return ToolOutput::err(format!("读取失败: {e}")),
        };
        if !raw.contains(target) {
            return ToolOutput::err("未在文件中找到完全匹配的 target 片段");
        }
        let updated = raw.replacen(target, replacement, 1);
        match fs::write(&full, updated.as_bytes()) {
            Ok(_) => ToolOutput::ok(format!("已更新 {}", full.display())),
            Err(e) => ToolOutput::err(format!("保存失败: {e}")),
        }
    }
}

// ---------------- list_dir ----------------

struct ListDirTool {
    config: Arc<ConfigStore>,
}

#[async_trait]
impl ToolHandler for ListDirTool {
    fn definition(&self) -> ToolDefinition {
        ToolDefinition {
            name: "list_dir".into(),
            description: "列出目录中的文件与子目录。".into(),
            parameters: json!({
                "type": "object",
                "properties": {
                    "path": { "type": "string", "description": "目录路径，默认 workspace 根目录" }
                }
            }),
            has_side_effects: false,
        }
    }

    async fn call(&self, args: Value, ctx: &ToolCallContext) -> ToolOutput {
        let cfg = self.config.snapshot().await;
        let dir = args
            .get("path")
            .and_then(Value::as_str)
            .map(|p| resolve_path(&cfg.agent.workspace, p))
            .unwrap_or_else(|| cfg.agent.workspace.clone());
        if !ctx.approved_sensitive_access
            && let Err(e) = check_sensitive_path(&dir, &cfg.security)
        {
            return ToolOutput::err(e);
        }
        let entries = match fs::read_dir(&dir) {
            Ok(e) => e,
            Err(e) => return ToolOutput::err(format!("列出目录 {} 失败: {e}", dir.display())),
        };
        let mut items = Vec::new();
        for e in entries.flatten() {
            let name = e.file_name().to_string_lossy().to_string();
            let meta = e.metadata().ok();
            let is_dir = meta.as_ref().map(|m| m.is_dir()).unwrap_or(false);
            let size = meta.as_ref().map(|m| m.len()).unwrap_or(0);
            items.push(if is_dir {
                format!("[DIR]  {name}/")
            } else {
                format!("[FILE] {name} ({size} B)")
            });
        }
        items.sort();
        if items.len() > 200 {
            items.truncate(200);
            items.push("...(仅展示前 200 项)".into());
        }
        ToolOutput::ok(items.join("\n"))
    }
}

// ---------------- search_files ----------------

struct SearchFilesTool {
    config: Arc<ConfigStore>,
}

#[async_trait]
impl ToolHandler for SearchFilesTool {
    fn definition(&self) -> ToolDefinition {
        ToolDefinition {
            name: "search_files".into(),
            description: "在工作区文本文件中按关键字检索匹配行。".into(),
            parameters: json!({
                "type": "object",
                "properties": {
                    "query": { "type": "string", "description": "要查找的文本关键字（不区分大小写）" },
                    "subdir": { "type": "string", "description": "可选子目录" },
                    "max_matches": { "type": "integer", "description": "最大返回条数，默认 40" }
                },
                "required": ["query"]
            }),
            has_side_effects: false,
        }
    }

    async fn call(&self, args: Value, ctx: &ToolCallContext) -> ToolOutput {
        let Some(query) = args.get("query").and_then(Value::as_str) else {
            return ToolOutput::err("缺少参数 query");
        };
        let max_matches = args
            .get("max_matches")
            .and_then(Value::as_u64)
            .unwrap_or(40) as usize;
        let cfg = self.config.snapshot().await;
        let root = args
            .get("subdir")
            .and_then(Value::as_str)
            .map(|s| resolve_path(&cfg.agent.workspace, s))
            .unwrap_or_else(|| cfg.agent.workspace.clone());
        if !ctx.approved_sensitive_access
            && let Err(e) = check_sensitive_path(&root, &cfg.security)
        {
            return ToolOutput::err(e);
        }
        let needle = query.to_lowercase();
        let mut results = Vec::new();
        walk_search(&root, &root, &needle, max_matches, &cfg.security, &mut results);
        if results.is_empty() {
            ToolOutput::ok("未找到匹配内容")
        } else {
            ToolOutput::ok(results.join("\n"))
        }
    }
}

fn walk_search(
    base: &Path,
    dir: &Path,
    needle: &str,
    max_matches: usize,
    security: &cheshire_core::SecuritySection,
    out: &mut Vec<String>,
) {
    if out.len() >= max_matches {
        return;
    }
    let Ok(entries) = fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        if out.len() >= max_matches {
            break;
        }
        let path = entry.path();
        if check_sensitive_path(&path, security).is_err() {
            continue;
        }
        let fname = entry.file_name().to_string_lossy().to_string();
        if matches!(fname.as_str(), ".git" | "node_modules" | "target" | ".venv" | "venv") {
            continue;
        }
        if path.is_dir() {
            walk_search(base, &path, needle, max_matches, security, out);
        } else if let Ok(meta) = entry.metadata()
            && meta.len() <= 1_048_576
            && let Ok(text) = fs::read_to_string(&path)
        {
            let rel = path.strip_prefix(base).unwrap_or(&path).display().to_string();
            for (idx, line) in text.lines().enumerate() {
                if line.to_lowercase().contains(needle) {
                    let snippet: String = line.chars().take(180).collect();
                    out.push(format!("{rel}:{}: {snippet}", idx + 1));
                    if out.len() >= max_matches {
                        break;
                    }
                }
            }
        }
    }
}

// ---------------- exec_shell ----------------

struct ExecShellTool {
    config: Arc<ConfigStore>,
}

#[async_trait]
impl ToolHandler for ExecShellTool {
    fn definition(&self) -> ToolDefinition {
        ToolDefinition {
            name: "exec_shell".into(),
            description: "在工作区目录下执行 Shell 命令（自动注入统一 hooks.env 状态路径环境变量，内置进程组硬超时保护）。".into(),
            parameters: json!({
                "type": "object",
                "properties": {
                    "command": { "type": "string", "description": "要执行的 bash 命令" },
                    "timeout_secs": { "type": "integer", "description": "超时秒数（可选，默认使用配置值）" }
                },
                "required": ["command"]
            }),
            has_side_effects: true,
        }
    }

    async fn call(&self, args: Value, ctx: &ToolCallContext) -> ToolOutput {
        let Some(command) = args.get("command").and_then(Value::as_str) else {
            return ToolOutput::err("缺少参数 command");
        };
        let cfg = self.config.snapshot().await;
        // 绝对红线永不绕过（即使审批放行也不允许全盘毁灭命令）
        if cfg.security.enabled
            && cfg.security.block_dangerous_shell
            && let Err(e) = check_catastrophic_shell(command)
        {
            return ToolOutput::err(e);
        }
        if !ctx.approved_sensitive_access
            && let Err(e) = check_shell_command(command, &cfg.security)
        {
            return ToolOutput::err(e);
        }
        let timeout_secs = args
            .get("timeout_secs")
            .and_then(Value::as_u64)
            .unwrap_or(cfg.tools.shell_timeout_secs)
            .clamp(1, 300);
        let max_bytes = cfg.tools.shell_max_output_bytes;
        run_shell_command(
            command,
            &cfg.agent.workspace,
            &cfg.hooks.env,
            timeout_secs,
            max_bytes,
        )
        .await
    }
}

async fn run_shell_command(
    command: &str,
    workspace: &Path,
    envs: &std::collections::BTreeMap<String, String>,
    timeout_secs: u64,
    max_bytes: usize,
) -> ToolOutput {
    let mut cmd = Command::new("bash");
    cmd.arg("-c")
        .arg(command)
        .current_dir(workspace)
        .envs(envs)
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .kill_on_drop(true);
    // 非登录 shell 避免每次触发 /etc/profile.d/im-config 等桌面噪声，同时补齐常用可执行路径
    if !envs.contains_key("PATH") {
        let mut parts: Vec<String> = std::env::var("PATH")
            .unwrap_or_default()
            .split(':')
            .filter(|s| !s.is_empty())
            .map(ToString::to_string)
            .collect();
        if let Ok(home) = std::env::var("HOME") {
            for rel in [".local/bin", ".cargo/bin"] {
                let candidate = format!("{home}/{rel}");
                if !parts.iter().any(|p| p == &candidate) {
                    parts.push(candidate);
                }
            }
        }
        for sys in ["/usr/local/bin", "/usr/bin", "/bin"] {
            if !parts.iter().any(|p| p == sys) {
                parts.push(sys.to_string());
            }
        }
        cmd.env("PATH", parts.join(":"));
    }
    #[cfg(unix)]
    {
        // 独立进程组，超时时可干净清理整个子进程树防止孤儿进程
        cmd.process_group(0);
    }

    let mut child = match cmd.spawn() {
        Ok(c) => c,
        Err(e) => return ToolOutput::err(format!("启动 Shell 失败: {e}")),
    };
    let pid = child.id();
    let cap = max_bytes.saturating_add(4096);
    let out_buf = Arc::new(tokio::sync::Mutex::new(Vec::<u8>::new()));
    let err_buf = Arc::new(tokio::sync::Mutex::new(Vec::<u8>::new()));
    let mut out_task = child
        .stdout
        .take()
        .map(|r| spawn_bounded_reader(r, Arc::clone(&out_buf), cap));
    let mut err_task = child
        .stderr
        .take()
        .map(|r| spawn_bounded_reader(r, Arc::clone(&err_buf), cap));

    // 仅等待主 bash 进程退出；避免后台子进程继承 stdout/stderr 写端导致死等到超时并误杀进程组
    match tokio::time::timeout(Duration::from_secs(timeout_secs), child.wait()).await {
        Ok(Ok(status)) => {
            let drain = async {
                if let Some(t) = out_task.as_mut() {
                    let _ = t.await;
                }
                if let Some(t) = err_task.as_mut() {
                    let _ = t.await;
                }
            };
            if tokio::time::timeout(Duration::from_millis(250), drain)
                .await
                .is_err()
            {
                if let Some(t) = out_task.take() {
                    t.abort();
                }
                if let Some(t) = err_task.take() {
                    t.abort();
                }
            }
            let stdout_bytes = out_buf.lock().await.clone();
            let stderr_bytes = err_buf.lock().await.clone();
            let code = status.code().unwrap_or(-1);
            let mut text = String::new();
            let stdout = String::from_utf8_lossy(&stdout_bytes);
            let stderr = String::from_utf8_lossy(&stderr_bytes);
            if !stdout.is_empty() {
                text.push_str(&stdout);
            }
            if !stderr.is_empty() {
                if !text.is_empty() {
                    text.push_str("\n[stderr]\n");
                }
                text.push_str(&stderr);
            }
            if text.len() > max_bytes {
                let cut = text.floor_char_boundary(max_bytes);
                text.truncate(cut);
                text.push_str("\n[... 输出超出上限已截断 ...]");
            }
            let result = format!("exit_code={code}\n{text}");
            if code == 0 {
                ToolOutput::ok(result)
            } else {
                ToolOutput::err(result)
            }
        }
        Ok(Err(e)) => {
            if let Some(t) = out_task.take() {
                t.abort();
            }
            if let Some(t) = err_task.take() {
                t.abort();
            }
            ToolOutput::err(format!("等待命令结束失败: {e}"))
        }
        Err(_) => {
            if let Some(t) = out_task.take() {
                t.abort();
            }
            if let Some(t) = err_task.take() {
                t.abort();
            }
            #[cfg(unix)]
            if let Some(p) = pid {
                let _ = Command::new("kill")
                    .args(["-9", &format!("-{p}")])
                    .status()
                    .await;
            }
            ToolOutput::err(format!("命令执行超过 {timeout_secs}s 已强制终止进程组"))
        }
    }
}

fn spawn_bounded_reader<R>(
    mut reader: R,
    buf: Arc<tokio::sync::Mutex<Vec<u8>>>,
    cap: usize,
) -> tokio::task::JoinHandle<()>
where
    R: tokio::io::AsyncRead + Unpin + Send + 'static,
{
    tokio::spawn(async move {
        use tokio::io::AsyncReadExt;
        let mut chunk = [0u8; 4096];
        loop {
            match reader.read(&mut chunk).await {
                Ok(0) | Err(_) => break,
                Ok(n) => {
                    let mut guard = buf.lock().await;
                    if guard.len() < cap {
                        let remain = cap - guard.len();
                        let take = n.min(remain);
                        guard.extend_from_slice(&chunk[..take]);
                    }
                }
            }
        }
    })
}

// ---------------- load_skill ----------------

struct LoadSkillTool {
    config: Arc<ConfigStore>,
}

#[async_trait]
impl ToolHandler for LoadSkillTool {
    fn definition(&self) -> ToolDefinition {
        ToolDefinition {
            name: "load_skill".into(),
            description: "按名称渐进加载完整 SKILL.md 使用指南（避免把所有技能塞进常驻 System Prompt）。".into(),
            parameters: json!({
                "type": "object",
                "properties": {
                    "name": { "type": "string", "description": "Available Skills 索引中的技能名" }
                },
                "required": ["name"]
            }),
            has_side_effects: false,
        }
    }

    async fn call(&self, args: Value, _ctx: &ToolCallContext) -> ToolOutput {
        let Some(name) = args.get("name").and_then(Value::as_str) else {
            return ToolOutput::err("缺少参数 name");
        };
        let cfg = self.config.snapshot().await;
        let loader = WorkspaceLoader::from_config(&cfg);
        match loader.load_skill_full(name) {
            Ok(doc) => ToolOutput::ok(doc),
            Err(e) => ToolOutput::err(format!("{e}")),
        }
    }
}

// ---------------- memory_search & memory_append ----------------

struct MemorySearchTool {
    config: Arc<ConfigStore>,
    memory: Arc<SqliteMemoryStore>,
    http: Client,
}

#[async_trait]
impl ToolHandler for MemorySearchTool {
    fn definition(&self) -> ToolDefinition {
        ToolDefinition {
            name: "memory_search".into(),
            description: "从嵌入式 SQLite 长期记忆库宽召回候选，并自动调用路由网关 bge-reranker-v2-m3 重排返回最相关记忆片段。".into(),
            parameters: json!({
                "type": "object",
                "properties": {
                    "query": { "type": "string" },
                    "limit": { "type": "integer", "description": "重排后返回条数，默认 5" }
                },
                "required": ["query"]
            }),
            has_side_effects: false,
        }
    }

    async fn call(&self, args: Value, _ctx: &ToolCallContext) -> ToolOutput {
        let Some(query) = args.get("query").and_then(Value::as_str) else {
            return ToolOutput::err("缺少参数 query");
        };
        let limit = args.get("limit").and_then(Value::as_u64).unwrap_or(5).clamp(1, 20) as usize;
        let cfg = self.config.snapshot().await;
        let wide_n = (limit * 4).clamp(cfg.memory.recall_candidates.max(limit), 40);

        let lex_fut = self.memory.recall(query, wide_n);
        let vec_fut = async {
            let q_owned = query.to_string();
            if cfg
                .memory
                .embedding_url
                .as_deref()
                .map(str::trim)
                .is_some_and(|s| !s.is_empty())
                && let Ok(vecs) = embed_texts(&self.http, &cfg, &[q_owned]).await
                && let Some(qvec) = vecs.first()
            {
                return self
                    .memory
                    .vector_recall(qvec, &cfg.memory.embedding_model, wide_n)
                    .await
                    .unwrap_or_default();
            }
            Vec::new()
        };
        let (lex_res, vec_hits) = tokio::join!(lex_fut, vec_fut);
        let lex_hits = match lex_res {
            Ok(v) => v,
            Err(e) => return ToolOutput::err(format!("记忆检索失败: {e}")),
        };
        let vec_count = vec_hits.len();
        let cands = if vec_count > 0 {
            rrf_merge(lex_hits, vec_hits, wide_n)
        } else {
            lex_hits
        };
        if cands.is_empty() {
            return ToolOutput::ok("未检索到相关历史记忆");
        }
        let outcome = rerank_hits(&self.http, &cfg, query, cands, limit).await;
        if outcome.hits.is_empty() {
            return ToolOutput::ok(format!(
                "宽召回 {} 条（向量命中 {}），经重排过滤（阈值 {:.2}）后无高相关记录",
                outcome.candidate_count, vec_count, cfg.memory.rerank_min_score
            ));
        }
        let tag = if outcome.used_rerank {
            format!(
                "三段式 rerank={}ms, 向量={}, 候选 {} -> {}",
                outcome.duration_ms,
                vec_count,
                outcome.candidate_count,
                outcome.hits.len()
            )
        } else {
            format!("粗排直出, 向量={}, 候选 {}", vec_count, outcome.candidate_count)
        };
        let mut lines = vec![format!("# 记忆检索结果 ({tag})")];
        for (i, h) in outcome.hits.into_iter().enumerate() {
            lines.push(format!(
                "{}. [score={:.2}] [{}] {}",
                i + 1,
                h.score,
                h.source,
                h.snippet
            ));
        }
        ToolOutput::ok(lines.join("\n"))
    }
}

struct MemoryAppendTool {
    config: Arc<ConfigStore>,
    memory: Arc<SqliteMemoryStore>,
}

#[async_trait]
impl ToolHandler for MemoryAppendTool {
    fn definition(&self) -> ToolDefinition {
        ToolDefinition {
            name: "memory_append".into(),
            description: "向今天的 memory/YYYY-MM-DD.md 追加一条重要记忆，并立即写入 SQLite 检索索引。".into(),
            parameters: json!({
                "type": "object",
                "properties": {
                    "entry": { "type": "string", "description": "要记下来的事实、约定或感受" }
                },
                "required": ["entry"]
            }),
            has_side_effects: true,
        }
    }

    async fn call(&self, args: Value, _ctx: &ToolCallContext) -> ToolOutput {
        let Some(entry) = args.get("entry").and_then(Value::as_str) else {
            return ToolOutput::err("缺少参数 entry");
        };
        let cfg = self.config.snapshot().await;
        let loader = WorkspaceLoader::from_config(&cfg);
        let tz = parse_timezone_offset_secs(&cfg.agent.timezone);
        match loader.append_daily_note(tz, entry) {
            Ok(path) => {
                let src = format!(
                    "memory/{}",
                    path.file_name().unwrap_or_default().to_string_lossy()
                );
                let _ = self.memory.insert_memory_chunk(&src, entry);
                ToolOutput::ok(format!("已记录至 {}。（若你在调用本工具的同时已写好给用户的完整回复，请直接回复 [SILENT]，系统会自动发出刚才那段回复，切勿再补写重复收尾句；若刚才尚未写回复正文，请正常输出最终回复。）", path.display()))
            }
            Err(e) => ToolOutput::err(format!("写入每日记忆失败: {e}")),
        }
    }
}

// ---------------- a2a_send ----------------

struct A2aSendTool {
    config: Arc<ConfigStore>,
    http: Client,
}

#[async_trait]
impl ToolHandler for A2aSendTool {
    fn definition(&self) -> ToolDefinition {
        ToolDefinition {
            name: "a2a_send".into(),
            description: "通过 /a2a/v1 协议向已配置的同伴 Agent（如 peer-a、peer-b）发送消息。".into(),
            parameters: json!({
                "type": "object",
                "properties": {
                    "peer": { "type": "string", "description": "目标 peer 名称（如 peer-a、peer-b）" },
                    "text": { "type": "string", "description": "要发送的文本内容" },
                    "wait_reply": { "type": "boolean", "description": "是否同步等待对方回复，默认 false（异步发送）" }
                },
                "required": ["peer", "text"]
            }),
            has_side_effects: true,
        }
    }

    async fn call(&self, args: Value, _ctx: &ToolCallContext) -> ToolOutput {
        let Some(peer_name) = args.get("peer").and_then(Value::as_str) else {
            return ToolOutput::err("缺少参数 peer");
        };
        let Some(text) = args.get("text").and_then(Value::as_str) else {
            return ToolOutput::err("缺少参数 text");
        };
        let wait_reply = args.get("wait_reply").and_then(Value::as_bool).unwrap_or(false);
        let cfg = self.config.snapshot().await;
        let Some(peer) = cfg.channels.a2a.peers.get(peer_name) else {
            return ToolOutput::err(format!("未配置 A2A peer `{peer_name}`"));
        };
        let Some(url) = &peer.url else {
            return ToolOutput::err(format!("peer `{peer_name}` 未配置 outbound url"));
        };

        let msg_id = Uuid::new_v4().to_string();
        let rpc_id = Uuid::new_v4().to_string();
        let payload = json!({
            "jsonrpc": "2.0",
            "id": rpc_id,
            "method": "SendMessage",
            "params": {
                "message": {
                    "messageId": msg_id,
                    "role": "ROLE_USER",
                    "contextId": format!("ctx-ch-{}", cfg.agent.id),
                    "parts": [{ "text": text }]
                },
                "configuration": {
                    "returnImmediately": !wait_reply
                }
            }
        });

        let timeout = if wait_reply {
            Duration::from_millis(cfg.channels.a2a.reply_timeout_ms)
        } else {
            Duration::from_secs(20)
        };

        let mut req = self.http.post(url).timeout(timeout).json(&payload);
        if let Some(tok) = &peer.outbound_token
            && !tok.trim().is_empty()
        {
            req = req.bearer_auth(tok.trim());
        }

        match req.send().await {
            Ok(resp) => {
                let status = resp.status();
                let body = resp.text().await.unwrap_or_default();
                if !status.is_success() {
                    return ToolOutput::err(format!("A2A 发送失败 ({status}): {body}"));
                }
                ToolOutput::ok(format!("已发送给 {peer_name} (messageId={msg_id})，响应: {body}"))
            }
            Err(e) => ToolOutput::err(format!("连接 A2A peer `{peer_name}` 失败: {e}")),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(unix)]
    #[tokio::test]
    async fn exec_shell_returns_promptly_when_background_child_inherits_pipe() {
        let envs = std::collections::BTreeMap::new();
        let t0 = std::time::Instant::now();
        let out = run_shell_command(
            "true && sleep 3 & echo launched",
            &std::env::temp_dir(),
            &envs,
            2,
            32_768,
        )
        .await;
        let elapsed = t0.elapsed();
        assert!(!out.is_error, "应正常返回而非超时报错: {}", out.content);
        assert!(out.content.contains("launched"), "应保留标准输出: {}", out.content);
        assert!(
            elapsed < Duration::from_millis(1500),
            "后台子进程继承管道写端时不应阻塞至超时，实际耗时 {elapsed:?}"
        );
    }
}
