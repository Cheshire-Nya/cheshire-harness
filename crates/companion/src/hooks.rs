//! 外置状态机与惦记模式 Hook 宿主：
//! Rust 核心不写死任何情绪数值算法，只负责统一环境变量、超时保护与 0 LLM 消耗的前置判定。

use cheshire_core::AgentConfig;
use serde_json::Value;
use std::time::Duration;
use tokio::io::AsyncWriteExt;
use tokio::process::Command;
use tracing::{debug, warn};

#[derive(Debug, Clone)]
pub enum WakeDecision {
    Wake { detail: String },
    Silent { detail: String },
}

pub struct HookRunner;

impl HookRunner {
    /// 执行心跳状态补算命令（例如 state_tick_v2.py tick），纯本地运算、零 LLM 调用
    pub async fn run_heartbeat_tick(cfg: &AgentConfig) -> Option<String> {
        if cfg.hooks.heartbeat_tick_cmd.is_empty() {
            return None;
        }
        match run_cmd(cfg, &cfg.hooks.heartbeat_tick_cmd, None).await {
            Ok((code, stdout, stderr)) => {
                debug!(code, "heartbeat_tick_cmd 执行完成");
                if code != 0 && !stderr.is_empty() {
                    warn!("heartbeat_tick_cmd 退出码 {code}: {stderr}");
                }
                let out = stdout.trim();
                if out.is_empty() { None } else { Some(out.to_string()) }
            }
            Err(err) => {
                warn!("执行 heartbeat_tick_cmd 失败: {err}");
                None
            }
        }
    }

    /// 执行唤醒判定命令（例如 missing_heartbeat.py check）：
    /// 退出码 0 才唤醒 LLM；非 0 直接安静跳过，0 token、0 显存占用！
    pub async fn run_wake_check(cfg: &AgentConfig) -> WakeDecision {
        if cfg.hooks.wake_check_cmd.is_empty() {
            return WakeDecision::Silent {
                detail: "未配置 wake_check_cmd".into(),
            };
        }
        match run_cmd(cfg, &cfg.hooks.wake_check_cmd, None).await {
            Ok((0, stdout, _)) => WakeDecision::Wake {
                detail: stdout.trim().to_string(),
            },
            Ok((code, stdout, stderr)) => {
                let msg = if !stdout.trim().is_empty() {
                    stdout.trim().to_string()
                } else if !stderr.trim().is_empty() {
                    stderr.trim().to_string()
                } else {
                    format!("exit_code={code}")
                };
                WakeDecision::Silent { detail: msg }
            }
            Err(err) => WakeDecision::Silent {
                detail: format!("执行失败: {err}"),
            },
        }
    }

    /// 每轮推理前只读拉取状态快照（注入 Segment 3 动态尾部，不污染前缀 KV Cache）
    pub async fn run_before_prompt(cfg: &AgentConfig) -> Option<String> {
        if cfg.hooks.before_prompt_cmd.is_empty() {
            return None;
        }
        match run_cmd(cfg, &cfg.hooks.before_prompt_cmd, None).await {
            Ok((0, stdout, _)) => {
                let s = stdout.trim();
                if s.is_empty() {
                    None
                } else {
                    Some(s.chars().take(4000).collect())
                }
            }
            Ok((code, _, stderr)) => {
                warn!("before_prompt_cmd 退出码 {code}: {stderr}");
                None
            }
            Err(err) => {
                warn!("执行 before_prompt_cmd 失败: {err}");
                None
            }
        }
    }

    /// 每轮对话结束后异步通知外部脚本（stdin 传入本轮 JSON 摘要），不阻塞回复发送
    pub fn spawn_after_turn(cfg: AgentConfig, payload: Value) {
        if cfg.hooks.after_turn_cmd.is_empty() {
            return;
        }
        tokio::spawn(async move {
            let body = serde_json::to_string(&payload).unwrap_or_else(|_| "{}".into());
            match run_cmd(&cfg, &cfg.hooks.after_turn_cmd, Some(&body)).await {
                Ok((code, _, stderr)) if code != 0 => {
                    warn!("after_turn_cmd 退出码 {code}: {stderr}");
                }
                Err(err) => warn!("after_turn_cmd 执行失败: {err}"),
                _ => {}
            }
        });
    }
}

async fn run_cmd(
    cfg: &AgentConfig,
    argv: &[String],
    stdin_data: Option<&str>,
) -> Result<(i32, String, String), String> {
    let Some((prog, args)) = argv.split_first() else {
        return Err("命令为空".into());
    };
    let mut cmd = Command::new(prog);
    cmd.args(args)
        .current_dir(&cfg.agent.workspace)
        .envs(&cfg.hooks.env)
        .env("CHESHIRE_AGENT_ID", &cfg.agent.id)
        .env("CHESHIRE_WORKSPACE", &cfg.agent.workspace)
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .kill_on_drop(true);
    if stdin_data.is_some() {
        cmd.stdin(std::process::Stdio::piped());
    } else {
        cmd.stdin(std::process::Stdio::null());
    }

    let mut child = cmd.spawn().map_err(|e| format!("spawn `{prog}` 失败: {e}"))?;
    let stdin = child.stdin.take();
    let input = stdin_data.map(|d| d.as_bytes().to_vec());

    let timeout = Duration::from_secs(cfg.hooks.timeout_secs.max(1));
    // 并发写 stdin 并抽干 stdout/stderr，避免大体积 hook 负载阻塞管道或绕过超时
    let out = tokio::time::timeout(timeout, async move {
        let write_fut = async move {
            if let (Some(data), Some(mut s)) = (input, stdin) {
                let _ = s.write_all(&data).await;
                let _ = s.shutdown().await;
                drop(s);
            }
        };
        let (_, wait_res) = tokio::join!(write_fut, child.wait_with_output());
        wait_res
    })
    .await
    .map_err(|_| format!("hook `{prog}` 超时 ({}s)", cfg.hooks.timeout_secs))?
    .map_err(|e| format!("等待 `{prog}` 失败: {e}"))?;

    let code = out.status.code().unwrap_or(-1);
    let stdout = String::from_utf8_lossy(&out.stdout).to_string();
    let stderr = String::from_utf8_lossy(&out.stderr).to_string();
    Ok((code, stdout, stderr))
}
