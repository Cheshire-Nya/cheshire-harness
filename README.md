# Cheshire Harness

面向本地 512K KV-Cache 推理（Radiance / Strata）与陪伴型多 Agent 的轻量 Rust Agent Harness（当前版本：**`v0.5.2`**）。

## 核心特性

- **极低常驻内存与单二进制分发**：基于 `tokio` + `axum` + `rusqlite (bundled)` + `rustls`，常驻内存约 18~55 MB，无 Node/Python 运行时依赖。
- **4 段式 KV-Cache 优先 Prompt 编译器**：
  - `Segment 0`（冻结前缀 SHA-256）：人设、核心规则、按名称确定性排序的 Tool Schema 与 `SKILL.md` 渐进索引。
  - `Segment 1`（低频记忆快照）：`MEMORY.md` 与近 1~2 日日志。
  - `Segment 2`（只追加多模态对话流）：日常图片直通 **Qwen4 原生视觉塔**；带 `tool_calls` 的 `assistant` 消息兼容云端思考模型 `reasoning_content` 回退校验，同时保护前缀 KV 命中率。
  - `Segment 3`（动态尾部）：精确时间、外置状态机 Hook 快照、三段式记忆召回（SQLite FTS5 + 向量 RRF + Rerank）、静默环境感知与跨会话活跃状态，永不污染前缀 KV Cache。
- **陪伴交互调度引擎**：Per-Session Actor 串行锁、连发防抖合并、未触发外部副作用前优雅打断（`CancellationToken`）、严格零误杀静默令牌判定（`[SILENT]` / `NO_REPLY` / `HEARTBEAT_OK`）、`stream_bubbles` 流式防抢发守卫、静默心跳无损回滚、自然短气泡节拍发送与 `<voice instruct="...">` 情绪语音路由。
- **纵深安全与管控台**：三档 RBAC（`Owner` / `TrustedUser` / `Guest`）、三态策略（`Allow` / `Ask` / `Deny`）、通配规则覆写、污点追踪防提示词注入、`.cheshire-harness/` 精细化 Shell 检测、防绕过熔断拆分、一次性当面审批单（`Once` / `Session` / `Always`）与 `ComputeGuard` 动态算力感知限流。
- **全生态兼容**：原位兼容 OpenClaw Workspace（附带 `migrate-tdai`）、OpenClaw `/a2a/v1`、原生 Tencent QQBot API v2（内置引用消息 `REFIDX` 三级反查隔离）、24 个内置工具 + 标准 `stdio`/`http` MCP Client + 联网搜索三级抓取 + 内置单页 Web 调试管控台。

## 文档导航

| 文档 | 内容说明 |
|---|---|
| [docs/protocol-and-tags.md](docs/protocol-and-tags.md) | 静默令牌（`[SILENT]` / `NO_REPLY` / `HEARTBEAT_OK`）零误杀规则、流式防抢发、自动拆气泡、`<voice>` / `<image>` 标签与全部系统注入边界标识 |
| [docs/tools-and-security.md](docs/tools-and-security.md) | 24 个内置工具完整参数表、MCP 扩展、RBAC 权限矩阵、审批口令、污点升级、熔断拆分与 `ComputeGuard` |
| [docs/hooks-and-api.md](docs/hooks-and-api.md) | 5 个外置生命周期 Hook 契约、跨会话活跃同步门控、全部 HTTP/SSE/Webhook/A2A 接口速查 |
| [docs/configuration.md](docs/configuration.md) | `agent.toml` 全量配置段、字段类型、默认值与热重载说明 |
| [docs/architecture-and-api-index.md](docs/architecture-and-api-index.md) | 6 个 Rust crate 结构、核心 Trait / 公开函数速查表与 CLI 子命令 |
| [config/agent.example.toml](config/agent.example.toml) | 可直接复制使用的完整配置模板 |

## 快速开始

```bash
# 编译 Release 单二进制
cargo build --release

# 运行全部单元测试
cargo test --workspace

# 自检配置、Workspace、向量进度与 KV 前缀状态
./target/release/cheshire-agent --config config/agent.toml doctor

# 终端 REPL 流式交互调试
./target/release/cheshire-agent --config config/agent.toml repl

# 启动常驻服务（内置 Web 调试台 / A2A / QQBot / 心跳与 Cron 调度）
./target/release/cheshire-agent --config config/agent.toml serve

# 只读迁移旧版 OpenClaw memory-tdai 文本记忆
./target/release/cheshire-agent --config config/agent.toml migrate-tdai --tdai-dir ~/.openclaw/memory-tdai
```
