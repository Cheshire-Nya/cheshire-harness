# Cheshire Harness

面向本地 512K KV-Cache 推理（Radiance / Strata）与陪伴型多 Agent 的轻量 Rust Agent Harness。

## 核心特性

- **极低常驻内存与单二进制分发**：基于 `tokio` + `axum` + `rusqlite (bundled)` + `rustls`，常驻内存约 15~30 MB，无 Node/Python 运行时依赖。
- **4 段式 KV-Cache 优先 Prompt 编译器**：
  - `Segment 0`（冻结前缀 SHA-256）：人设、核心规则、按名称确定性排序的 Tool Schema 与 `SKILL.md` 渐进索引。
  - `Segment 1`（低频记忆快照）：`MEMORY.md` 与近 1~2 日日志。
  - `Segment 2`（只追加多模态对话流）：支持日常聊天图片直通 **Qwen4 原生视觉塔**，仅在工具对安全 Compaction 时折叠历史陈旧图片。
  - `Segment 3`（动态尾部）：精确时间、外置状态机 Hook 快照、SQLite FTS5 + 中文短语召回，永不污染前缀 KV Cache。
- **陪伴交互调度引擎**：Per-Session Actor 串行锁、连发防抖合并、未触发外部副作用前允许新消息优雅打断（`CancellationToken`）、自然短气泡节拍发送、以及 `<voice instruct="...">` 直连 Breeze TTS 情绪语音路由。
- **外置状态机 Hook 宿主（零编译热改）**：Rust 只管静音心跳与生命周期钩子，直接驱动现有 `state_tick_v2.py` 与 `missing_heartbeat.py`；唤醒判定非 0 时 **0 LLM 调用、0 显存占用**。
- **全生态兼容**：
  - 原位兼容 OpenClaw Workspace（`SOUL.md` / `MEMORY.md` / `DREAMS.md` / `memory/YYYY-MM-DD.md` / `skills/*/SKILL.md`），附带 `migrate-tdai` 只读记忆迁移命令。
  - 100% 协议兼容 OpenClaw `/a2a/v1`（JSON-RPC 2.0 `SendMessage` / `GetTask` + `/.well-known/agent-card.json`）。
  - 原生 Tencent QQBot API v2（内置心跳 ACK 看门狗 + `RESUME` 自动续传）。
  - `vl4b_batch_vision` 专职批量识图工具 + 标准 `stdio`/`http` MCP Client + 内置单页 Web 调试与遥测台。

## 快速开始

```bash
# 编译 Release 单二进制
cargo build --release

# 自检配置、Workspace 与 KV 前缀状态
./target/release/cheshire-agent --config config/agent.toml doctor

# 终端 REPL 交互测试
./target/release/cheshire-agent --config config/agent.toml repl

# 启动常驻服务（含内置 Web 调试台 / A2A / QQBot / 心跳调度）
./target/release/cheshire-agent --config config/agent.toml serve

# 只读迁移旧版 OpenClaw memory-tdai 文本记忆
./target/release/cheshire-agent --config config/agent.toml migrate-tdai --tdai-dir ~/.openclaw/memory-tdai
```
