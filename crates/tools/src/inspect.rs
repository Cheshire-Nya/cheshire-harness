//! 专用只读文档与压缩包安全解析工具（`inspect_file`）：
//! - 不走 `exec_shell`，不执行任何宏、脚本或二进制
//! - 非主人角色（TrustedUser / Guest）严格锁定只允许解析 `<workspace>/inbox/` 下的入站附件
//! - 原生支持 PDF（pypdf）、Office（.docx / .xlsx / .pptx，零依赖纯 Python stdlib zipfile+XML 解析）、
//!   ZIP 压缩包清单、图片元信息（PIL），以及纯文本/CSV/JSON/Markdown
//! - 所有输出自动套 `<untrusted_external_data source="inspect_file">` 边界标签并触发污点追踪。

use crate::registry::ToolHandler;
use async_trait::async_trait;
use cheshire_core::{
    ConfigStore, ToolCallContext, ToolDefinition, ToolOutput, check_sensitive_path, frame_untrusted,
};
use serde_json::{Value, json};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;
use tokio::process::Command;

pub fn build_inspect_tools(config: Arc<ConfigStore>) -> Vec<Arc<dyn ToolHandler>> {
    vec![Arc::new(InspectFileTool { config })]
}

struct InspectFileTool {
    config: Arc<ConfigStore>,
}

#[async_trait]
impl ToolHandler for InspectFileTool {
    fn definition(&self) -> ToolDefinition {
        ToolDefinition {
            name: "inspect_file".into(),
            description: "安全只读解析下载到 inbox/ 的常见文件（支持 PDF / Word(.docx) / Excel(.xlsx) / PPT(.pptx) / ZIP 目录清单 / 图片尺寸信息 / 纯文本），无需 Shell 权限，不执行文件内代码。".into(),
            parameters: json!({
                "type": "object",
                "properties": {
                    "path": {
                        "type": "string",
                        "description": "待解析的文件路径（非主人仅允许 workspace/inbox/ 下的文件）"
                    },
                    "max_chars": {
                        "type": "integer",
                        "description": "最大返回字符数（默认 10000，最大 20000）"
                    }
                },
                "required": ["path"]
            }),
            has_side_effects: false,
        }
    }

    async fn call(&self, args: Value, ctx: &ToolCallContext) -> ToolOutput {
        let Some(raw_path) = args
            .get("path")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        else {
            return ToolOutput::err("缺少参数 path");
        };
        let max_chars = args
            .get("max_chars")
            .and_then(Value::as_u64)
            .unwrap_or(10_000)
            .clamp(500, 20_000) as usize;

        let cfg = self.config.snapshot().await;
        let resolved = resolve_path(&cfg.agent.workspace, raw_path);
        let canonical = match std::fs::canonicalize(&resolved) {
            Ok(p) => p,
            Err(e) => return ToolOutput::err(format!("找不到文件 {}: {e}", resolved.display())),
        };
        if !canonical.is_file() {
            return ToolOutput::err(format!("目标不是普通文件: {}", canonical.display()));
        }

        if !ctx.approved_sensitive_access
            && let Err(e) = check_sensitive_path(&canonical, &cfg.security)
        {
            return ToolOutput::err(e);
        }

        // 非主人严格锁定只允许解析 <workspace>/inbox/ 目录下的入站附件，杜绝路径穿越
        if !ctx.is_owner {
            let inbox_dir = cfg.agent.workspace.join("inbox");
            let canon_inbox = std::fs::canonicalize(&inbox_dir).unwrap_or(inbox_dir);
            if !canonical.starts_with(&canon_inbox) {
                return ToolOutput::err(
                    "安全策略限制：非主人角色仅允许使用 inspect_file 解析工作区 inbox/ 内的入站附件。",
                );
            }
        }

        let meta = match std::fs::metadata(&canonical) {
            Ok(m) => m,
            Err(e) => return ToolOutput::err(format!("读取文件元数据失败: {e}")),
        };
        if meta.len() > 55 * 1024 * 1024 {
            return ToolOutput::err("文件体积超过 55 MB，为保护内存已跳过解析");
        }

        let ext = canonical
            .extension()
            .and_then(|e| e.to_str())
            .map(|s| s.to_ascii_lowercase())
            .unwrap_or_default();

        let extracted = match ext.as_str() {
            "txt" | "md" | "markdown" | "json" | "csv" | "tsv" | "yaml" | "yml" | "toml"
            | "xml" | "html" | "htm" | "log" | "py" | "rs" | "js" | "ts" | "sh" | "sql"
            | "ini" | "cfg" | "conf" => match std::fs::read(&canonical) {
                Ok(bytes) => {
                    let s = String::from_utf8_lossy(&bytes);
                    let preview: String = s.chars().take(max_chars).collect();
                    Ok(format!(
                        "[文本文件 | {} | {} 字节]\n{}",
                        canonical.file_name().unwrap_or_default().to_string_lossy(),
                        meta.len(),
                        preview
                    ))
                }
                Err(e) => Err(format!("读取文本失败: {e}")),
            },
            "pdf" | "docx" | "xlsx" | "pptx" | "zip" | "png" | "jpg" | "jpeg" | "webp" | "gif"
            | "bmp" => run_readonly_python_inspector(&canonical, &ext, max_chars).await,
            _ => Ok(format!(
                "[二进制/未知格式文件]\n路径: {}\n大小: {} 字节\n扩展名: .{ext}\n提示：文件已安全保存在本地，但该格式不支持只读文本提取。",
                canonical.display(),
                meta.len()
            )),
        };

        match extracted {
            Ok(body) => ToolOutput::ok(frame_untrusted("inspect_file", &body, &cfg.security)),
            Err(e) => ToolOutput::err(e),
        }
    }
}

async fn run_readonly_python_inspector(
    path: &Path,
    ext: &str,
    max_chars: usize,
) -> Result<String, String> {
    let py = r#"
import os, sys, zipfile, xml.etree.ElementTree as ET

path, ext, limit = sys.argv[1], sys.argv[2], int(sys.argv[3])
size = os.path.getsize(path)
name = os.path.basename(path)

def cut(s):
    if len(s) > limit:
        return s[:limit] + f"\n[... 已截断，共 {len(s)} 字符 ...]"
    return s

try:
    if ext == "pdf":
        try:
            from pypdf import PdfReader
        except ImportError:
            print(f"[PDF 文件 | {name} | {size} 字节]\n提示：当前环境尚未安装 pypdf，无法提取 PDF 文本。")
            sys.exit(0)
        reader = PdfReader(path)
        pages = len(reader.pages)
        chunks = [f"[PDF 文档 | {name} | {pages} 页 | {size} 字节]"]
        total = 0
        for idx, page in enumerate(reader.pages, 1):
            t = (page.extract_text() or "").strip()
            if t:
                chunks.append(f"\n--- 第 {idx} 页 ---\n{t}")
                total += len(t)
            if total >= limit:
                break
        print(cut("\n".join(chunks)))

    elif ext == "docx":
        with zipfile.ZipFile(path, "r") as zf:
            xml_bytes = zf.read("word/document.xml")
        root = ET.fromstring(xml_bytes)
        ns = {"w": "http://schemas.openxmlformats.org/wordprocessingml/2006/main"}
        paras = []
        for p in root.findall(".//w:p", ns):
            texts = [t.text for t in p.findall(".//w:t", ns) if t.text]
            if texts:
                paras.append("".join(texts))
        print(cut(f"[Word 文档 (.docx) | {name} | {len(paras)} 段 | {size} 字节]\n" + "\n".join(paras)))

    elif ext == "xlsx":
        with zipfile.ZipFile(path, "r") as zf:
            shared = []
            if "xl/sharedStrings.xml" in zf.namelist():
                sroot = ET.fromstring(zf.read("xl/sharedStrings.xml"))
                for si in sroot.iter():
                    if si.tag.endswith("}si"):
                        shared.append("".join(t.text or "" for t in si.iter() if t.tag.endswith("}t")))
            sheets = sorted(n for n in zf.namelist() if n.startswith("xl/worksheets/sheet") and n.endswith(".xml"))
            out = [f"[Excel 表格 (.xlsx) | {name} | {len(sheets)} 个工作表 | {size} 字节]"]
            for sname in sheets[:6]:
                out.append(f"\n--- {os.path.basename(sname)} ---")
                root = ET.fromstring(zf.read(sname))
                row_count = 0
                for row in root.iter():
                    if not row.tag.endswith("}row"):
                        continue
                    vals = []
                    for c in row:
                        if not c.tag.endswith("}c"):
                            continue
                        ctype = c.attrib.get("t", "")
                        v = next((ch.text for ch in c if ch.tag.endswith("}v") and ch.text is not None), "")
                        if ctype == "s" and v.isdigit() and int(v) < len(shared):
                            vals.append(shared[int(v)])
                        elif ctype == "inlineStr":
                            vals.append("".join(t.text or "" for t in c.iter() if t.tag.endswith("}t")))
                        else:
                            vals.append(v)
                    if any(x.strip() for x in vals):
                        out.append(" | ".join(vals[:20]))
                        row_count += 1
                    if row_count >= 120:
                        out.append("...(该表仅展示前 120 非空行)")
                        break
            print(cut("\n".join(out)))

    elif ext == "pptx":
        with zipfile.ZipFile(path, "r") as zf:
            slides = sorted(n for n in zf.namelist() if n.startswith("ppt/slides/slide") and n.endswith(".xml"))
            out = [f"[PPT 演示文稿 (.pptx) | {name} | {len(slides)} 页 | {size} 字节]"]
            for idx, sl in enumerate(slides[:40], 1):
                root = ET.fromstring(zf.read(sl))
                texts = [t.text.strip() for t in root.iter() if t.tag.endswith("}t") and t.text and t.text.strip()]
                if texts:
                    out.append(f"\n--- Slide {idx} ---\n" + " ".join(texts))
            print(cut("\n".join(out)))

    elif ext == "zip":
        with zipfile.ZipFile(path, "r") as zf:
            infos = zf.infolist()
            out = [f"[ZIP 压缩包 | {name} | 共 {len(infos)} 项 | {size} 字节]"]
            for info in infos[:120]:
                out.append(f"- {info.filename} ({info.file_size} B)")
            if len(infos) > 120:
                out.append(f"...(其余 {len(infos) - 120} 项省略)")
            print(cut("\n".join(out)))

    elif ext in ("png", "jpg", "jpeg", "webp", "gif", "bmp"):
        from PIL import Image
        with Image.open(path) as im:
            print(f"[图片元信息 | {name} | {size} 字节]\n格式: {im.format} | 尺寸: {im.width}x{im.height} | 模式: {im.mode}\n提示：如需识别画面内容请调用 view_image。")
except Exception as e:
    print(f"只读解析 {name} 失败: {e}", file=sys.stderr)
    sys.exit(2)
"#;

    let mut cmd = Command::new("python3");
    cmd.args([
        "-I",
        "-c",
        py,
        &path.to_string_lossy(),
        ext,
        &max_chars.to_string(),
    ])
    .stdout(std::process::Stdio::piped())
    .stderr(std::process::Stdio::piped())
    .kill_on_drop(true);

    // 注意：`-I` 会屏蔽 ~/.local/lib 下的 pypdf，因此仅在非 PDF 时用 -I，PDF 允许读取用户 site-packages
    if ext == "pdf" {
        cmd = Command::new("python3");
        cmd.args([
            "-c",
            py,
            &path.to_string_lossy(),
            ext,
            &max_chars.to_string(),
        ])
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .kill_on_drop(true);
    }

    let out = tokio::time::timeout(Duration::from_secs(20), cmd.output())
        .await
        .map_err(|_| "只读解析文件超时（20s）".to_string())?
        .map_err(|e| format!("启动只读解析进程失败: {e}"))?;

    if out.status.success() {
        Ok(String::from_utf8_lossy(&out.stdout).trim().to_string())
    } else {
        let err = String::from_utf8_lossy(&out.stderr).trim().to_string();
        Err(if err.is_empty() {
            format!("解析文件失败 (exit={})", out.status)
        } else {
            err
        })
    }
}

fn resolve_path(workspace: &Path, raw: &str) -> PathBuf {
    let trimmed = raw.trim();
    if let Some(rest) = trimmed.strip_prefix("~/")
        && let Ok(home) = std::env::var("HOME")
    {
        return PathBuf::from(home).join(rest);
    }
    let p = Path::new(trimmed);
    if p.is_absolute() {
        p.to_path_buf()
    } else {
        workspace.join(p)
    }
}
