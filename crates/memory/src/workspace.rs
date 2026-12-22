//! 原位读取现有 OpenClaw 兼容 Workspace Markdown 文件与 `SKILL.md` 渐进加载索引。

use anyhow::{Context, Result};
use cheshire_core::{AgentConfig, SkillSummary, WorkspaceSnapshot};
use chrono::{FixedOffset, Utc};
use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use tracing::warn;

#[derive(Clone)]
pub struct WorkspaceLoader {
    workspace: PathBuf,
    extra_skill_dirs: Vec<PathBuf>,
    bootstrap_files: Vec<String>,
    bootstrap_max_chars: usize,
}

impl WorkspaceLoader {
    pub fn from_config(cfg: &AgentConfig) -> Self {
        Self {
            workspace: cfg.agent.workspace.clone(),
            extra_skill_dirs: cfg.tools.extra_skill_dirs.clone(),
            bootstrap_files: cfg.agent.bootstrap_files.clone(),
            bootstrap_max_chars: cfg.agent.bootstrap_max_chars,
        }
    }

    pub fn workspace_dir(&self) -> &Path {
        &self.workspace
    }

    /// 加载完整的只读工作区快照（Segment 0 引导文件 + Skill 索引 + Segment 1 长期/近期记忆）
    pub fn load_snapshot(&self) -> WorkspaceSnapshot {
        let mut bootstrap_docs = Vec::new();
        for name in &self.bootstrap_files {
            let p = self.workspace.join(name);
            if let Ok(raw) = fs::read_to_string(&p) {
                let trimmed = truncate_chars_with_note(&raw, self.bootstrap_max_chars, name);
                bootstrap_docs.push((name.clone(), trimmed));
            }
        }

        let skills = self.scan_skills();

        let long_term_memory = fs::read_to_string(self.workspace.join("MEMORY.md"))
            .ok()
            .map(|s| truncate_chars_with_note(&s, 28_000, "MEMORY.md"));

        let recent_daily_memory = self.load_recent_daily_notes(2);

        WorkspaceSnapshot {
            bootstrap_docs,
            skills,
            long_term_memory,
            recent_daily_memory,
        }
    }

    /// 扫描 `<workspace>/skills/*/SKILL.md` 以及额外技能目录，提取精简索引用于 Segment 0
    pub fn scan_skills(&self) -> Vec<SkillSummary> {
        let mut dirs = vec![self.workspace.join("skills")];
        // 同步兼容 OpenClaw 上级目录 ~/.openclaw/skills（如果存在）
        if let Some(parent) = self.workspace.parent() {
            let sibling = parent.join("skills");
            if sibling.is_dir() {
                dirs.push(sibling);
            }
        }
        dirs.extend(self.extra_skill_dirs.clone());

        let mut dedup: BTreeMap<String, SkillSummary> = BTreeMap::new();
        for dir in dirs {
            let Ok(entries) = fs::read_dir(&dir) else {
                continue;
            };
            for entry in entries.flatten() {
                let path = entry.path();
                if !path.is_dir() {
                    continue;
                }
                let skill_file = path.join("SKILL.md");
                if !skill_file.is_file() {
                    continue;
                }
                let Ok(content) = fs::read_to_string(&skill_file) else {
                    continue;
                };
                let folder_name = entry.file_name().to_string_lossy().to_string();
                let (name, description) = parse_skill_frontmatter(&content, &folder_name);
                dedup.entry(name.clone()).or_insert(SkillSummary {
                    name,
                    description,
                    path: skill_file.to_string_lossy().to_string(),
                });
            }
        }
        dedup.into_values().collect()
    }

    /// 按技能名称按需读取完整 `SKILL.md` 正文（供 `load_skill` 工具使用）
    pub fn load_skill_full(&self, skill_name: &str) -> Result<String> {
        let needle = skill_name.trim().to_lowercase();
        for sk in self.scan_skills() {
            if sk.name.to_lowercase() == needle {
                let body = fs::read_to_string(&sk.path)
                    .with_context(|| format!("读取技能文件失败: {}", sk.path))?;
                return Ok(format!("# Skill: {} ({})\n\n{}", sk.name, sk.path, body));
            }
        }
        anyhow::bail!("未找到名为 `{skill_name}` 的技能，请检查可用技能列表");
    }

    /// 读取最近 N 天的 `memory/YYYY-MM-DD.md` 日志（排除 `.bak` 与隐藏文件）
    fn load_recent_daily_notes(&self, count: usize) -> Vec<(String, String)> {
        let mem_dir = self.workspace.join("memory");
        let Ok(entries) = fs::read_dir(&mem_dir) else {
            return Vec::new();
        };
        let mut candidates: Vec<(String, PathBuf)> = Vec::new();
        for entry in entries.flatten() {
            let fname = entry.file_name().to_string_lossy().to_string();
            // 仅匹配 YYYY-MM-DD.md 格式
            if fname.len() == 13
                && fname.ends_with(".md")
                && fname.as_bytes()[4] == b'-'
                && fname.as_bytes()[7] == b'-'
                && fname[0..4].chars().all(|c| c.is_ascii_digit())
            {
                candidates.push((fname[0..10].to_string(), entry.path()));
            }
        }
        candidates.sort_by(|a, b| b.0.cmp(&a.0));
        let mut out = Vec::new();
        for (date_label, path) in candidates.into_iter().take(count) {
            if let Ok(text) = fs::read_to_string(&path) {
                out.push((
                    date_label,
                    truncate_chars_with_note(&text, 10_000, &path.to_string_lossy()),
                ));
            }
        }
        // 按时间正序排回（昨天 -> 今天），对阅读和 KV 更自然
        out.reverse();
        out
    }

    /// 唤醒通过后按需加载临时引导文件（例如主人格 + 惦记模式文档）
    pub fn load_ephemeral_files(&self, rel_paths: &[String]) -> Vec<(String, String)> {
        let mut blocks = Vec::new();
        for rel in rel_paths {
            let p = if Path::new(rel).is_absolute() {
                PathBuf::from(rel)
            } else {
                self.workspace.join(rel)
            };
            match fs::read_to_string(&p) {
                Ok(content) => {
                    blocks.push((rel.clone(), truncate_chars_with_note(&content, 20_000, rel)));
                }
                Err(err) => {
                    warn!("读取唤醒文档失败 {}: {err}", p.display());
                }
            }
        }
        blocks
    }

    /// 向今日 `memory/YYYY-MM-DD.md` 追加一条带本地时间戳的记忆记录
    pub fn append_daily_note(&self, tz_offset_secs: i32, entry: &str) -> Result<PathBuf> {
        let offset = FixedOffset::east_opt(tz_offset_secs)
            .unwrap_or_else(|| FixedOffset::east_opt(8 * 3600).expect("valid +08:00"));
        let local_now = Utc::now().with_timezone(&offset);
        let mem_dir = self.workspace.join("memory");
        fs::create_dir_all(&mem_dir)?;
        let file = mem_dir.join(format!("{}.md", local_now.format("%Y-%m-%d")));
        let line = format!("\n- [{}] {}\n", local_now.format("%H:%M"), entry.trim());
        use std::io::Write;
        let mut f = fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&file)?;
        f.write_all(line.as_bytes())?;
        Ok(file)
    }
}

fn parse_skill_frontmatter(content: &str, fallback_name: &str) -> (String, String) {
    let mut name = fallback_name.to_string();
    let mut desc = String::new();
    let trimmed = content.trim_start();
    if let Some(rest) = trimmed.strip_prefix("---")
        && let Some(end) = rest.find("\n---")
    {
        let fm = &rest[..end];
        for line in fm.lines() {
            if let Some(v) = line.strip_prefix("name:") {
                let cleaned = v.trim().trim_matches(['"', '\'']);
                if !cleaned.is_empty() {
                    name = cleaned.to_string();
                }
            } else if let Some(v) = line.strip_prefix("description:") {
                desc = v.trim().trim_matches(['"', '\'']).to_string();
            }
        }
    }
    if desc.is_empty() {
        desc = content
            .lines()
            .find(|l| !l.trim().is_empty() && !l.starts_with("---") && !l.starts_with('#'))
            .unwrap_or("按需加载技能文档")
            .chars()
            .take(120)
            .collect();
    } else if desc.chars().count() > 160 {
        desc = desc.chars().take(160).collect::<String>() + "...";
    }
    (name, desc)
}

fn truncate_chars_with_note(s: &str, max_chars: usize, label: &str) -> String {
    if max_chars == 0 || s.chars().count() <= max_chars {
        return s.to_string();
    }
    let head: String = s.chars().take(max_chars).collect();
    format!("{head}\n\n[... {label} 超过 {max_chars} 字符上限已截断，完整内容请用 read_file 按需读取 ...]")
}
