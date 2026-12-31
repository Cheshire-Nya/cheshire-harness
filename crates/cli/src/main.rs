//! Cheshire Agent v0.4.0 单二进制入口：支持 serve / repl / doctor / migrate-tdai 四个子命令。

use anyhow::{Context, Result};
use cheshire_channels::{serve_http, spawn_qqbot};
use cheshire_companion::{CompanionRuntime, IdleConsolidator, spawn_background_schedulers};
use cheshire_core::kv_prompt::{DynamicTail, KvPromptCompiler, parse_timezone_offset_secs};
use cheshire_core::{
    AgentConfig, AgentEngine, AwarenessPool, ComputeGuard, ConfigStore, EngineEvent,
    InboundMessage, LlmClient, OutboundDispatcher, ReminderStore, SecurityStore, SessionStore,
    TelemetryHub,
};
use cheshire_memory::{SqliteMemoryStore, WorkspaceLoader, spawn_embedding_indexer};
use cheshire_tools::admin::build_admin_tools;
use cheshire_tools::builtin::build_builtin_tools;
use cheshire_tools::inspect::build_inspect_tools;
use cheshire_tools::multimodal::build_multimodal_tools;
use cheshire_tools::outbound::build_outbound_tools;
use cheshire_tools::scheduler::build_scheduler_tools;
use cheshire_tools::web::build_web_tools;
use cheshire_tools::{BackgroundJobCompletion, JobManager, McpManager, ToolRegistry};
use clap::{Parser, Subcommand};
use serde_json::json;
use std::io::{self, Write};
use std::path::PathBuf;
use std::sync::Arc;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use tracing::{info, warn};
use tracing_subscriber::EnvFilter;

#[derive(Parser)]
#[command(
    name = "cheshire-agent",
    version,
    about = "Cheshire Harness — 轻量、高性能、兼容 OpenClaw 无缝迁移的 Rust 陪伴型 Agent Harness"
)]
struct Cli {
    #[arg(short, long, default_value = "config/agent.toml")]
    config: PathBuf,

    #[arg(long, default_value_t = false)]
    json_log: bool,

    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    /// 启动常驻守护进程（HTTP 调试台 + A2A + QQBot + 静音心跳 + 后台向量索引 + 空闲提炼 + 异步长任务）
    Serve,
    /// 启动本地交互式终端 REPL
    Repl {
        #[arg(long, default_value = "repl:main")]
        session: String,
    },
    /// 自检配置、Workspace、KV 前缀、向量进度与网关连通性
    Doctor,
    /// 只读迁移旧版 OpenClaw memory-tdai 文本记忆至 SQLite
    MigrateTdai {
        #[arg(long)]
        tdai_dir: PathBuf,
    },
}

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();
    init_tracing(cli.json_log);

    match cli.command {
        Commands::Serve => run_serve(cli.config).await,
        Commands::Repl { session } => run_repl(cli.config, session).await,
        Commands::Doctor => run_doctor(cli.config).await,
        Commands::MigrateTdai { tdai_dir } => run_migrate_tdai(cli.config, tdai_dir).await,
    }
}

fn init_tracing(json_log: bool) {
    let filter = EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| EnvFilter::new("info,cheshire_core=info,cheshire_channels=info"));
    if json_log {
        tracing_subscriber::fmt().with_env_filter(filter).json().init();
    } else {
        tracing_subscriber::fmt().with_env_filter(filter).init();
    }
}

struct RuntimeBundle {
    config_store: Arc<ConfigStore>,
    memory: Arc<SqliteMemoryStore>,
    runtime: Arc<CompanionRuntime>,
    jobs: Arc<JobManager>,
    compute_guard: Arc<ComputeGuard>,
    job_rx: mpsc::UnboundedReceiver<BackgroundJobCompletion>,
    idle: Arc<IdleConsolidator>,
    _mcp_mgr: McpManager,
}

async fn build_stack(config_path: PathBuf) -> Result<RuntimeBundle> {
    let config_store = ConfigStore::load_and_watch(config_path)?;
    let cfg = config_store.snapshot().await;

    let db_path = cfg.agent.data_dir.join(format!("{}.db", cfg.agent.id));
    let memory = SqliteMemoryStore::open(db_path)?;
    if let Err(err) = memory.sync_workspace_markdown(&cfg.agent.workspace) {
        warn!("首次同步 workspace Markdown 失败: {err:#}");
    }

    let telemetry = TelemetryHub::new(cfg.agent.id.clone(), cfg.agent.name.clone());
    let awareness = AwarenessPool::new(24);
    let llm = LlmClient::new()?;
    let (jobs, job_rx) = JobManager::new(
        Arc::clone(&config_store),
        llm.http().clone(),
        Arc::clone(&telemetry),
    );

    let compute_guard = ComputeGuard::new();
    let sec_store_dyn: Arc<dyn SecurityStore> = memory.clone();

    let registry = ToolRegistry::new(Arc::clone(&config_store));
    registry
        .register_many(build_builtin_tools(
            Arc::clone(&config_store),
            Arc::clone(&memory),
            llm.http().clone(),
        ))
        .await;
    let has_comfy = cfg
        .multimodal
        .comfy_url
        .as_deref()
        .is_some_and(|s| !s.trim().is_empty());
    registry
        .register_many(build_multimodal_tools(
            Arc::clone(&config_store),
            llm.http().clone(),
            Arc::clone(&telemetry),
            Arc::clone(&compute_guard),
            has_comfy,
        ))
        .await;
    registry
        .register_many(build_inspect_tools(Arc::clone(&config_store)))
        .await;
    registry
        .register_many(build_admin_tools(
            Arc::clone(&config_store),
            Arc::clone(&sec_store_dyn),
        ))
        .await;
    registry
        .register_many(build_web_tools(
            Arc::clone(&config_store),
            llm.http().clone(),
        ))
        .await;
    registry
        .register_many(build_scheduler_tools(
            Arc::clone(&config_store),
            memory.clone(),
        ))
        .await;
    registry.register_many(jobs.build_tools(has_comfy)).await;

    let mcp_mgr = McpManager::connect_and_register(&cfg.mcp.servers, &registry, llm.http().clone()).await;

    let store_dyn: Arc<dyn SessionStore> = memory.clone();
    let tools_dyn: Arc<dyn cheshire_core::ToolExecutor> = registry.clone();
    let engine = Arc::new(
        AgentEngine::new(
            Arc::clone(&config_store),
            llm.clone(),
            store_dyn,
            tools_dyn,
            Arc::clone(&telemetry),
            awareness,
        )
        .with_security_store(sec_store_dyn)
        .with_message_ref_store(memory.clone()),
    );
    let runtime = CompanionRuntime::new(Arc::clone(&config_store), engine);
    registry
        .register_many(build_outbound_tools(
            Arc::clone(&config_store),
            Arc::clone(&runtime) as Arc<dyn OutboundDispatcher>,
        ))
        .await;
    let idle = IdleConsolidator::new(
        Arc::clone(&config_store),
        llm,
        Arc::clone(&memory),
        telemetry,
    );
    runtime.attach_idle_consolidator(Arc::clone(&idle)).await;

    Ok(RuntimeBundle {
        config_store,
        memory,
        runtime,
        jobs,
        compute_guard,
        job_rx,
        idle,
        _mcp_mgr: mcp_mgr,
    })
}

async fn run_serve(config_path: PathBuf) -> Result<()> {
    let mut bundle = build_stack(config_path).await?;
    let cfg = bundle.config_store.snapshot().await;
    let shutdown = CancellationToken::new();

    info!(
        version = env!("CARGO_PKG_VERSION"),
        agent_id = %cfg.agent.id,
        agent_name = %cfg.agent.name,
        workspace = %cfg.agent.workspace.display(),
        bind = %cfg.server.bind,
        "启动 Cheshire Harness 常驻服务"
    );

    // 1. 启动原生 QQBot Gateway（若启用）
    let _qq = spawn_qqbot(
        Arc::clone(&bundle.runtime),
        bundle.memory.clone(),
        shutdown.clone(),
    )
    .await;

    // 2. 启动静音心跳、持久化提醒/静态 Cron 调度器与 03:00 做梦 + Git 快照调度器
    let reminders_dyn: Arc<dyn ReminderStore> = bundle.memory.clone();
    spawn_background_schedulers(
        Arc::clone(&bundle.runtime),
        Arc::clone(&reminders_dyn),
        shutdown.clone(),
    );

    // 3. 启动低优先级后台记忆向量索引器
    spawn_embedding_indexer(
        Arc::clone(&bundle.config_store),
        Arc::clone(&bundle.memory),
        bundle.runtime.engine().llm().http().clone(),
        shutdown.clone(),
    );

    // 4. 启动空闲异步记账与记忆提炼 Worker
    bundle.idle.spawn_worker(shutdown.clone());

    // 5. 监听后台异步长任务完成通知，把结果自动回传原会话让 Agent 汇报给用户
    let rt_jobs = Arc::clone(&bundle.runtime);
    let sd_jobs = shutdown.clone();
    tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = sd_jobs.cancelled() => break,
                item = bundle.job_rx.recv() => {
                    let Some(done) = item else { break };
                    let status_label = if done.is_error { "失败" } else { "已完成" };
                    let preview: String = done.full_output.chars().take(1800).collect();
                    let notify_msg = InboundMessage {
                        id: uuid::Uuid::new_v4().to_string(),
                        channel: done.job.channel.clone(),
                        session_id: done.job.session_id.clone(),
                        sender_id: "background-worker".into(),
                        sender_name: Some("后台任务完成通知".into()),
                        text: format!(
                            "[后台异步任务{}通知] job_id={} ({} / {})\n输出：\n{}\n\n请用自然口吻把结果简明汇报给用户；若产出本地图片且适合直发，可附带 <image path=\"...\"/> 标签。",
                            status_label, done.job.id, done.job.task_type, done.job.description, preview
                        ),
                        attachments: Vec::new(),
                        reply_meta: json!({ "source": "background_job", "job_id": done.job.id }),
                        quote: None,
                        bypass_debounce: true,
                        timestamp: chrono::Utc::now(),
                    };
                    if let Err(err) = rt_jobs.submit(notify_msg).await {
                        warn!("回传后台任务通知失败: {err:#}");
                    }
                }
            }
        }
    });

    // 6. 捕获退出信号触发优雅停机
    let sd_sig = shutdown.clone();
    tokio::spawn(async move {
        let _ = wait_shutdown_signal().await;
        info!("收到退出信号，正在优雅停机...");
        sd_sig.cancel();
    });

    // 7. 启动统一 HTTP 服务与调试控制台
    serve_http(
        bundle.runtime,
        bundle.memory,
        bundle.jobs,
        bundle.compute_guard,
        shutdown,
    )
    .await?;
    Ok(())
}

async fn run_repl(config_path: PathBuf, session: String) -> Result<()> {
    let bundle = build_stack(config_path).await?;
    let cfg = bundle.config_store.snapshot().await;
    println!(
        "Cheshire Harness REPL 已就绪 | Agent: {} ({}) | Session: {} | 输入 /exit 退出",
        cfg.agent.name, cfg.agent.id, session
    );

    let stdin = io::stdin();
    let mut line = String::new();
    loop {
        print!("\n你 > ");
        io::stdout().flush()?;
        line.clear();
        if stdin.read_line(&mut line)? == 0 {
            break;
        }
        let input = line.trim();
        if input.is_empty() {
            continue;
        }
        if matches!(input, "/exit" | "/quit") {
            break;
        }

        let (tx, mut rx) = mpsc::unbounded_channel();
        let printer = tokio::spawn(async move {
            let mut in_think = false;
            let mut started_reply = false;
            while let Some(ev) = rx.recv().await {
                match ev {
                    EngineEvent::ThinkingDelta(d) => {
                        if !in_think {
                            print!("\x1b[90m[思考] ");
                            in_think = true;
                        }
                        print!("{d}");
                        let _ = io::stdout().flush();
                    }
                    EngineEvent::ContentDelta(d) => {
                        if in_think {
                            println!("\x1b[0m");
                            in_think = false;
                        }
                        if !started_reply {
                            print!("回复 > ");
                            started_reply = true;
                        }
                        print!("{d}");
                        let _ = io::stdout().flush();
                    }
                    EngineEvent::ToolStart { name, .. } => {
                        if in_think {
                            println!("\x1b[0m");
                            in_think = false;
                        }
                        println!("\n\x1b[33m[调用工具: {name}]\x1b[0m");
                    }
                    EngineEvent::ToolEnd { name, duration_ms, is_error, .. } => {
                        println!(
                            "\x1b[36m[工具完成: {name} | {duration_ms}ms | error={is_error}]\x1b[0m"
                        );
                    }
                    EngineEvent::Compacted { dropped_messages } => {
                        println!("\x1b[35m[安全压缩: 已折叠 {dropped_messages} 条旧消息]\x1b[0m");
                    }
                }
            }
            if in_think {
                print!("\x1b[0m");
            }
            println!();
        });

        let msg = InboundMessage {
            id: uuid::Uuid::new_v4().to_string(),
            channel: "repl".into(),
            session_id: session.clone(),
            sender_id: "local-owner".into(),
            sender_name: Some("主人".into()),
            text: input.to_string(),
            attachments: Vec::new(),
            reply_meta: json!({ "source": "repl" }),
            quote: None,
            bypass_debounce: true,
            timestamp: chrono::Utc::now(),
        };

        match bundle.runtime.request(msg, Some(tx)).await {
            Ok(delivery) => {
                let _ = printer.await;
                println!(
                    "\x1b[90m[统计] TTFT={}ms Total={}ms Prompt={} Cached={} Completion={} Prefix={}\x1b[0m",
                    delivery.result.ttft_ms,
                    delivery.result.total_ms,
                    delivery.result.prompt_tokens,
                    delivery.result.cached_tokens,
                    delivery.result.completion_tokens,
                    &delivery.result.frozen_prefix_sha256[..12.min(delivery.result.frozen_prefix_sha256.len())]
                );
            }
            Err(err) => {
                let _ = printer.await;
                eprintln!("[错误] {err:#}");
            }
        }
    }
    Ok(())
}

async fn run_doctor(config_path: PathBuf) -> Result<()> {
    let cfg = AgentConfig::load_from_file(&config_path)?;
    println!("=== Cheshire Harness Doctor ===");
    println!("配置文件: {}", config_path.display());
    println!("Agent   : {} ({})", cfg.agent.name, cfg.agent.id);
    println!("Workspace: {}", cfg.agent.workspace.display());
    println!("Data Dir : {}", cfg.agent.data_dir.display());
    println!("LLM 端点 : {} | model={}", cfg.llm.base_url, cfg.llm.model);

    let loader = WorkspaceLoader::from_config(&cfg);
    let snap = loader.load_snapshot();
    println!(
        "引导文档 : {} 份 ({})",
        snap.bootstrap_docs.len(),
        snap.bootstrap_docs
            .iter()
            .map(|(n, s)| format!("{n}:{}c", s.chars().count()))
            .collect::<Vec<_>>()
            .join(", ")
    );
    println!("可用技能 : {} 个 (SKILL.md 渐进加载索引)", snap.skills.len());
    println!(
        "长期记忆 : MEMORY.md={} | 近期日志={} 份",
        snap.long_term_memory.as_ref().map(|s| s.chars().count()).unwrap_or(0),
        snap.recent_daily_memory.len()
    );

    let db_path = cfg.agent.data_dir.join(format!("{}.db", cfg.agent.id));
    if db_path.exists()
        && let Ok(store) = SqliteMemoryStore::open(db_path)
    {
        let (emb, tot) = store.embedding_counts(&cfg.memory.embedding_model);
        println!("向量索引 : {emb} / {tot} 条已向量化 (model={})", cfg.memory.embedding_model);
    }

    let compiled = KvPromptCompiler::compile(
        &cfg.agent.name,
        &snap,
        &[],
        &DynamicTail {
            now: chrono::Utc::now(),
            timezone_offset_secs: parse_timezone_offset_secs(&cfg.agent.timezone),
            channel: "doctor".into(),
            ..Default::default()
        },
    );
    println!(
        "KV 前缀  : seg0≈{} tok | seg1≈{} tok | SHA-256={}",
        compiled.stats.segment0_tokens,
        compiled.stats.segment1_tokens,
        compiled.stats.frozen_prefix_sha256
    );
    println!(
        "陪伴特性 : debounce={}ms/{}ms | stream_bubbles={} | idle_consolidate={}",
        cfg.companion.debounce_ms,
        cfg.companion.debounce_max_ms,
        cfg.companion.stream_bubbles,
        cfg.companion.idle_consolidate_enabled
    );
    println!(
        "通道状态 : A2A={} ({} peers) | QQBot={}",
        cfg.channels.a2a.enabled,
        cfg.channels.a2a.peers.len(),
        cfg.channels.qqbot.enabled
    );
    println!(
        "记忆检索 : auto_recall={} | 宽召回 {} -> Top {} | embed={} | rerank={}",
        cfg.memory.auto_recall,
        cfg.memory.recall_candidates,
        cfg.memory.recall_top_k,
        cfg.memory.embedding_url.as_deref().unwrap_or("未启用"),
        cfg.memory.rerank_url.as_deref().unwrap_or("未启用")
    );

    let health_url = format!(
        "{}/health",
        cfg.llm
            .base_url
            .trim_end_matches('/')
            .trim_end_matches("/v1")
    );
    let client = reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(5))
        .build()?;
    match client.get(&health_url).send().await {
        Ok(r) => println!("网关探测 : {} -> HTTP {}", health_url, r.status()),
        Err(e) => println!("网关探测 : {} -> 失败 ({e})", health_url),
    }
    Ok(())
}

async fn run_migrate_tdai(config_path: PathBuf, tdai_dir: PathBuf) -> Result<()> {
    let cfg = AgentConfig::load_from_file(&config_path)?;
    let db_path = cfg.agent.data_dir.join(format!("{}.db", cfg.agent.id));
    let store = SqliteMemoryStore::open(db_path).context("打开目标 SQLite 数据库失败")?;
    let report = store.migrate_tdai_dir(&tdai_dir)?;
    println!("迁移完成: {}", serde_json::to_string_pretty(&report)?);
    Ok(())
}

async fn wait_shutdown_signal() -> Result<()> {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        let mut term = signal(SignalKind::terminate())?;
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = term.recv() => {}
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
    Ok(())
}
