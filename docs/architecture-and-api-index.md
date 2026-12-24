# Rust Workspace 架构与核心函数 / Trait 索引

Cheshire Harness（v0.5.2）采用 Rust 2024 Edition 多 crate workspace，最终编译为单一无运行时依赖的 `cheshire-agent` 二进制。

---

## 1. Crate 拓扑与职责

```text
crates/
├── core/        # 配置热重载、4段式 KV Prompt 编译、ReAct 引擎、LLM SSE 客户端、安全/审批/算力限流、感知池与遥测
├── memory/      # SQLite 持久化（会话/记忆/FTS5/向量/引用索引/提醒/审计）、Workspace 扫描、后台向量补齐
├── companion/   # Per-Session Actor、防抖打断、严格静默解析与短气泡节拍、Hook 宿主、心跳/做梦调度、空闲提炼器
├── tools/       # 24 个内置工具注册表、后台异步任务 Manager、MCP Client（stdio/http）
├── channels/    # axum HTTP/SSE/管控台 API、OpenClaw 兼容 A2A、原生 QQBot Gateway v2
└── cli/         # cheshire-agent 二进制入口（serve / repl / doctor / migrate-tdai）
```

---

## 2. 核心 Trait（`cheshire_core::types`）

| Trait | 核心方法 | 默认实现 |
|---|---|---|
| `SessionStore` | `load_messages`, `append_message`, `replace_messages`, `clear_session`, `delete_messages_by_ids`, `recall`, `vector_recall`, `list_sessions` | `SqliteMemoryStore` |
| `ReminderStore` | `add_reminder`, `list_reminders`, `cancel_reminder`, `take_due_reminders` | `SqliteMemoryStore` |
| `SecurityStore` | `upsert_known_user`, `list_known_users`, `find_known_users`, `set_known_user_alias`, `record_security_audit`, `list_security_audits` | `SqliteMemoryStore` |
| `MessageRefStore` | `upsert_message_ref`, `get_message_ref`, `find_history_by_snippet` | `SqliteMemoryStore` |
| `ToolExecutor` | `list_definitions`, `list_all_definitions`, `has_side_effects`, `execute` | `ToolRegistry` |
| `OutboundDispatcher` | `dispatch_outbound` | `CompanionRuntime` |

---

## 3. 核心模块与公开函数速查

### 3.1 `cheshire_core`

| 符号 | 位置 | 作用 |
|---|---|---|
| `KvPromptCompiler::compile` | `kv_prompt.rs` | 编译 4 段式 KV-Cache 优先 OpenAI `messages` 数组；对活跃工具轮自动传入 `include_reasoning_content = true`，历史旧轮固定 `""` |
| `ChatMessage::to_openai_json_with_reasoning` | `types.rs` | OpenAI 消息序列化器，保证带 `tool_calls` 的 `assistant` 消息始终附带 `reasoning_content` 键以兼容云端思考模型回退 |
| `AgentEngine::run_turn` | `engine.rs` | 执行完整多步 ReAct 循环（主动召回 → 安全压缩 → KV 编译 → 流式调用 → 三态策略评估 → 污点传播 → 落库记录 `appended_msg_ids`） |
| `AgentEngine::rollback_turn_messages` | `engine.rs` | 回滚静默且无副作用心跳轮次已落库的消息，保持主会话干净 |
| `AgentEngine::compact_session_now` | `engine.rs` | 立即触发带「前情提要」摘要的工具对安全压缩（失败回退 `compact_history_safe`） |
| `AgentEngine::execute_approved_ticket` | `engine.rs` | 精准执行主人批准的审批单（凭据类强制 `Once` 且原文不入库） |
| `evaluate_tool_policy` | `security.rs` | 统一三态权限评估（`Allow / Ask / Deny`） |
| `detect_shell_sensitive_target` | `security.rs` | 检测 Shell 命令敏感目标，内置 `.cheshire-harness/` 子命令级精细化放行/拦截 |
| `ApprovalManager` | `security.rs` | 审批单生命周期与 `SessionGrant` 管理；`parse_owner_decision` 解析主人自然语言审批口令 |
| `ComputeGuard` | `security.rs` | 可选（默认关闭）的路由网关 + 推理指标 + 本机 GPU 动态算力探测与令牌桶限流 |
| `AwarenessPool` | `awareness.rs` | 带 TTL 与按 `source` 去重的静默环境感知池（含 `active_session:{channel}` 跨会话状态） |
| `ConfigStore` | `config.rs` | 基于 `notify` 的 TOML 配置热重载与 `update_and_persist` 原子写回 |
| `TelemetryHub` | `telemetry.rs` | 遥测指标聚合与 `broadcast` SSE 事件总线 |

### 3.2 `cheshire_companion`

| 符号 | 位置 | 作用 |
|---|---|---|
| `CompanionRuntime` | `actor.rs` | 对话调度总入口：`submit`（防抖入队）、`submit_wake`（心跳唤醒带临时文档）、`request`（同步直返） |
| `parse_reply_and_split_with_mode` | `pacer.rs` | 提取 `<voice>` / `<image>` 标签、执行严格零误杀静默判定（支持 `is_heartbeat` 差异模式）并按自然短句切分气泡 |
| `parse_reply_and_split` | `pacer.rs` | 上述函数的非心跳模式薄包装 |
| `is_standalone_silent_token` | `pacer.rs` | 校验单行是否为孤立裸静默令牌（`[SILENT]` / `NO_REPLY` / `HEARTBEAT_OK`） |
| `is_pure_parenthetical` | `pacer.rs` | 嵌套括号栈扫描器，严格校验文本是否 100% 由成对闭合中/英文括号独白组成 |
| `compute_bubble_delay_ms` | `pacer.rs` | 计算自然打字节拍气泡间隔 |
| `HookRunner` | `hooks.rs` | 执行外置 `heartbeat_tick` / `wake_check` / `before_prompt` / `after_turn` / `idle_state` 脚本 |
| `trigger_heartbeat_once` | `heartbeat.rs` | 执行单次心跳（状态补算 → 唤醒判定 → 15 分钟跨会话活跃门控 → 投递临时信号） |
| `spawn_background_schedulers` | `heartbeat.rs` | 启动心跳循环、03:00 做梦+Git 快照循环、持久化提醒与静态 Cron 循环 |
| `IdleConsolidator` | `idle.rs` | 空闲异步记忆提炼与外置状态机补记（跳过静默轮次，写日记前按末尾 30 行去重） |
| `TurnCoordinator` | `coordinator.rs` | 群聊防抢话与 A2A 循环预算协调器 |

### 3.3 `cheshire_memory` / `cheshire_tools` / `cheshire_channels`

* **`cheshire_memory`**：`SqliteMemoryStore`（会话、FTS5+向量检索、引用索引、提醒、审计、记忆分片增删查、`delete_messages_by_ids`、`migrate_tdai_dir`）、`WorkspaceLoader`、`spawn_embedding_indexer`。
* **`cheshire_tools`**：`ToolRegistry`、`JobManager`、`McpManager`，以及 7 组工具构造器（`build_builtin_tools`、`build_multimodal_tools`、`build_inspect_tools`、`build_admin_tools`、`build_web_tools`、`build_scheduler_tools`、`build_outbound_tools`）。
* **`cheshire_channels`**：`serve_http`（统一 axum 路由）、`spawn_qqbot`（QQBot Gateway v2 + 心跳看门狗 + RESUME 续传）、`A2aState`（JSON-RPC 2.0）。

---

## 4. CLI 子命令速查（`cheshire-agent`）

全局参数：`--config <路径>`（默认 `config/agent.toml`）、`--json-log`（切换 JSON 结构化日志）。

| 子命令 | 示例 | 作用 |
|---|---|---|
| `serve` | `cheshire-agent -c agent.toml serve` | 启动完整守护进程（HTTP/调试台 + A2A + QQBot + 心跳/Cron/做梦 + 向量补齐 + 空闲提炼） |
| `repl` | `cheshire-agent -c agent.toml repl --session repl:main` | 启动本地流式终端交互调试（显示思考流、工具耗时与 KV 前缀哈希） |
| `doctor` | `cheshire-agent -c agent.toml doctor` | 自检配置、引导文档、技能索引、记忆/向量进度、KV 前缀 Token 与网关健康 |
| `migrate-tdai` | `cheshire-agent -c agent.toml migrate-tdai --tdai-dir ~/.openclaw/memory-tdai` | 只读迁移旧版 `memory-tdai/` 文本记忆到 SQLite |
