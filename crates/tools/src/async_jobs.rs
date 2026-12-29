//! 后台异步长任务 Worker（不阻塞主聊天）：
//! 支持将耗时的 VL4B 批量识图、ComfyUI 生图、或长耗时 Shell 扔进后台 Worker 执行，
//! 主聊天先自然回应，跑完后通过回调通知通道把结果主动送回原会话。

use crate::registry::ToolHandler;
use async_trait::async_trait;
use cheshire_core::media::prepare_image_for_vision;
use cheshire_core::{ConfigStore, TelemetryHub, ToolCallContext, ToolDefinition, ToolOutput};
use chrono::{DateTime, Utc};
use reqwest::Client;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::fs;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;
use tokio::process::Command;
use tokio::sync::{RwLock, mpsc};
use tracing::info;
use uuid::Uuid;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BackgroundJob {
    pub id: String,
    pub task_type: String,
    pub description: String,
    pub session_id: String,
    pub channel: String,
    pub status: String,
    pub created_at: DateTime<Utc>,
    pub finished_at: Option<DateTime<Utc>>,
    pub result_preview: Option<String>,
}

#[derive(Debug, Clone)]
pub struct BackgroundJobCompletion {
    pub job: BackgroundJob,
    pub full_output: String,
    pub is_error: bool,
}

pub struct JobManager {
    config: Arc<ConfigStore>,
    http: Client,
    telemetry: Arc<TelemetryHub>,
    jobs: RwLock<BTreeMap<String, BackgroundJob>>,
    completion_tx: mpsc::UnboundedSender<BackgroundJobCompletion>,
}

impl JobManager {
    pub fn new(
        config: Arc<ConfigStore>,
        http: Client,
        telemetry: Arc<TelemetryHub>,
    ) -> (Arc<Self>, mpsc::UnboundedReceiver<BackgroundJobCompletion>) {
        let (tx, rx) = mpsc::unbounded_channel();
        let mgr = Arc::new(Self {
            config,
            http,
            telemetry,
            jobs: RwLock::new(BTreeMap::new()),
            completion_tx: tx,
        });
        (mgr, rx)
    }

    pub async fn list_jobs(&self) -> Vec<BackgroundJob> {
        self.jobs.read().await.values().cloned().collect()
    }

    pub fn build_tools(self: &Arc<Self>, include_comfy: bool) -> Vec<Arc<dyn ToolHandler>> {
        vec![
            Arc::new(SpawnBackgroundTaskTool {
                manager: Arc::clone(self),
                include_comfy,
            }),
            Arc::new(ListBackgroundTasksTool {
                manager: Arc::clone(self),
            }),
        ]
    }

    async fn spawn_job(
        self: &Arc<Self>,
        task_type: String,
        description: String,
        params: Value,
        ctx: &ToolCallContext,
    ) -> BackgroundJob {
        let id = format!("job-{}", &Uuid::new_v4().to_string()[..8]);
        let job = BackgroundJob {
            id: id.clone(),
            task_type: task_type.clone(),
            description: description.clone(),
            session_id: ctx.session_id.clone(),
            channel: ctx.channel.clone(),
            status: "running".into(),
            created_at: Utc::now(),
            finished_at: None,
            result_preview: None,
        };
        {
            let mut map = self.jobs.write().await;
            if map.len() > 60
                && let Some(oldest) = map.keys().next().cloned()
            {
                map.remove(&oldest);
            }
            map.insert(id.clone(), job.clone());
            let active = map.values().filter(|j| j.status == "running").count();
            self.telemetry.set_background_jobs_active(active).await;
        }

        let mgr = Arc::clone(self);
        let job_clone = job.clone();
        tokio::spawn(async move {
            info!(job_id = %job_clone.id, task_type = %task_type, "后台异步任务开始执行");
            let (output, is_error) = run_job_inner(&mgr.config, &mgr.http, &task_type, params).await;
            let preview: String = output.chars().take(240).collect();

            let completed_job = {
                let mut map = mgr.jobs.write().await;
                if let Some(entry) = map.get_mut(&job_clone.id) {
                    entry.status = if is_error { "failed" } else { "completed" }.into();
                    entry.finished_at = Some(Utc::now());
                    entry.result_preview = Some(preview);
                }
                let active = map.values().filter(|j| j.status == "running").count();
                mgr.telemetry.set_background_jobs_active(active).await;
                map.get(&job_clone.id).cloned().unwrap_or(job_clone)
            };

            let _ = mgr.completion_tx.send(BackgroundJobCompletion {
                job: completed_job,
                full_output: output,
                is_error,
            });
        });

        job
    }
}

async fn run_job_inner(
    config: &Arc<ConfigStore>,
    http: &Client,
    task_type: &str,
    params: Value,
) -> (String, bool) {
    let cfg = config.snapshot().await;
    match task_type {
        "shell" => {
            if !cfg.tools.shell_enabled {
                return ("shell 工具未启用".into(), true);
            }
            let Some(command) = params.get("command").and_then(Value::as_str) else {
                return ("params 缺少 command".into(), true);
            };
            let timeout_secs = params
                .get("timeout_secs")
                .and_then(Value::as_u64)
                .unwrap_or(300)
                .clamp(5, 900);
            let mut cmd = Command::new("bash");
            cmd.arg("-lc")
                .arg(command)
                .current_dir(&cfg.agent.workspace)
                .envs(&cfg.hooks.env)
                .stdout(std::process::Stdio::piped())
                .stderr(std::process::Stdio::piped())
                .kill_on_drop(true);
            #[cfg(unix)]
            cmd.process_group(0);

            let Ok(child) = cmd.spawn() else {
                return ("启动后台 Shell 失败".into(), true);
            };
            let pid = child.id();
            match tokio::time::timeout(Duration::from_secs(timeout_secs), child.wait_with_output())
                .await
            {
                Ok(Ok(out)) => {
                    let code = out.status.code().unwrap_or(-1);
                    let mut txt = String::from_utf8_lossy(&out.stdout).to_string();
                    let err = String::from_utf8_lossy(&out.stderr);
                    if !err.is_empty() {
                        txt.push_str("\n[stderr]\n");
                        txt.push_str(&err);
                    }
                    let cut = txt.floor_char_boundary(txt.len().min(16_000));
                    txt.truncate(cut);
                    (format!("exit_code={code}\n{txt}"), code != 0)
                }
                Ok(Err(e)) => (format!("执行出错: {e}"), true),
                Err(_) => {
                    #[cfg(unix)]
                    if let Some(p) = pid {
                        let _ = Command::new("kill")
                            .args(["-9", &format!("-{p}")])
                            .status()
                            .await;
                    }
                    (format!("后台命令超时 ({timeout_secs}s) 已终止"), true)
                }
            }
        }
        "comfy_generate" => {
            let Some(base) = cfg.multimodal.comfy_url.as_deref().filter(|s| !s.is_empty()) else {
                return ("未配置 multimodal.comfy_url".into(), true);
            };
            let url = format!("{}/generate", base.trim_end_matches('/'));
            match http
                .post(&url)
                .timeout(Duration::from_secs(300))
                .json(&params)
                .send()
                .await
            {
                Ok(r) => {
                    let ok = r.status().is_success();
                    let body = r.text().await.unwrap_or_default();
                    (body, !ok)
                }
                Err(e) => (format!("调用生图接口失败: {e}"), true),
            }
        }
        "vl4b_batch" => {
            let Some(vl4b_url) = cfg.multimodal.vl4b_url.as_deref().filter(|s| !s.is_empty()) else {
                return ("未配置 multimodal.vl4b_url".into(), true);
            };
            let Some(paths) = params.get("image_paths").and_then(Value::as_array) else {
                return ("params 缺少 image_paths".into(), true);
            };
            let prompt = params
                .get("prompt")
                .and_then(Value::as_str)
                .unwrap_or("请准确描述图片并提取文字。");
            let mut lines = Vec::new();
            for item in paths.iter().take(50) {
                let Some(p_str) = item.as_str() else { continue };
                let full = if Path::new(p_str).is_absolute() {
                    Path::new(p_str).to_path_buf()
                } else {
                    cfg.agent.workspace.join(p_str)
                };
                let uri = match fs::read(&full) {
                    Ok(b) => prepare_image_for_vision(&b, "image/jpeg", 1280, 82),
                    Err(e) => {
                        lines.push(format!("- {p_str}: 读取失败 ({e})"));
                        continue;
                    }
                };
                let payload = json!({
                    "model": cfg.multimodal.vl4b_model,
                    "messages": [{
                        "role": "user",
                        "content": [
                            { "type": "text", "text": prompt },
                            { "type": "image_url", "image_url": { "url": uri } }
                        ]
                    }],
                    "max_tokens": 1024
                });
                match http
                    .post(vl4b_url)
                    .timeout(Duration::from_secs(90))
                    .json(&payload)
                    .send()
                    .await
                {
                    Ok(r) if r.status().is_success() => {
                        let v: Value = r.json().await.unwrap_or(Value::Null);
                        let txt = v["choices"][0]["message"]["content"]
                            .as_str()
                            .unwrap_or("(空)");
                        lines.push(format!("- {p_str}: {}", txt.trim()));
                    }
                    Ok(r) => lines.push(format!("- {p_str}: HTTP {}", r.status())),
                    Err(e) => lines.push(format!("- {p_str}: {e}")),
                }
            }
            (lines.join("\n"), false)
        }
        other => (format!("不支持的后台任务类型: {other}"), true),
    }
}

struct SpawnBackgroundTaskTool {
    manager: Arc<JobManager>,
    include_comfy: bool,
}

#[async_trait]
impl ToolHandler for SpawnBackgroundTaskTool {
    fn definition(&self) -> ToolDefinition {
        let (desc, types, params_desc) = if self.include_comfy {
            (
                "将耗时的重活（shell 长命令 / vl4b_batch 批量识图 / comfy_generate 生图）放入后台异步执行，立即返回 job_id 不阻塞当前聊天；跑完后系统会自动回传结果提醒你汇报。",
                json!(["shell", "vl4b_batch", "comfy_generate"]),
                "任务参数（shell: {command}; vl4b_batch: {image_paths, prompt}; comfy_generate: {prompt, ...}）",
            )
        } else {
            (
                "将耗时的重活（shell 长命令 / vl4b_batch 批量识图）放入后台异步执行，立即返回 job_id 不阻塞当前聊天；跑完后系统会自动回传结果提醒你汇报。",
                json!(["shell", "vl4b_batch"]),
                "任务参数（shell: {command}; vl4b_batch: {image_paths, prompt}）",
            )
        };
        ToolDefinition {
            name: "spawn_background_task".into(),
            description: desc.into(),
            parameters: json!({
                "type": "object",
                "properties": {
                    "task_type": { "type": "string", "enum": types },
                    "description": { "type": "string", "description": "简短任务说明" },
                    "params": { "type": "object", "description": params_desc }
                },
                "required": ["task_type", "description", "params"]
            }),
            has_side_effects: true,
        }
    }

    async fn call(&self, args: Value, ctx: &ToolCallContext) -> ToolOutput {
        let Some(task_type) = args.get("task_type").and_then(Value::as_str) else {
            return ToolOutput::err("缺少参数 task_type");
        };
        if task_type == "comfy_generate" && !self.include_comfy {
            return ToolOutput::err("当前实例未启用直连 comfy_generate，请改用工作区生图技能或 shell 后台任务。");
        }
        let description = args
            .get("description")
            .and_then(Value::as_str)
            .unwrap_or(task_type);
        let params = args.get("params").cloned().unwrap_or_else(|| json!({}));
        let job = self
            .manager
            .spawn_job(task_type.to_string(), description.to_string(), params, ctx)
            .await;
        ToolOutput::ok(format!(
            "已派发后台任务 {} ({})，你可以先回复用户，完成后系统会自动通知你。",
            job.id, job.description
        ))
    }
}

struct ListBackgroundTasksTool {
    manager: Arc<JobManager>,
}

#[async_trait]
impl ToolHandler for ListBackgroundTasksTool {
    fn definition(&self) -> ToolDefinition {
        ToolDefinition {
            name: "list_background_tasks".into(),
            description: "查看正在运行与近期完成的后台异步任务列表与结果摘要。".into(),
            parameters: json!({
                "type": "object",
                "properties": {}
            }),
            has_side_effects: false,
        }
    }

    async fn call(&self, _args: Value, _ctx: &ToolCallContext) -> ToolOutput {
        let jobs = self.manager.list_jobs().await;
        if jobs.is_empty() {
            return ToolOutput::ok("当前没有后台任务记录");
        }
        let lines: Vec<String> = jobs
            .into_iter()
            .rev()
            .take(15)
            .map(|j| {
                format!(
                    "- {} [{}] ({}) {}",
                    j.id,
                    j.status,
                    j.task_type,
                    j.result_preview.as_deref().unwrap_or(&j.description)
                )
            })
            .collect();
        ToolOutput::ok(lines.join("\n"))
    }
}
