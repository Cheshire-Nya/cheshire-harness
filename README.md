# Cheshire Harness

轻量、高性能、**原生兼容 OpenClaw 无缝迁移**的 Rust 陪伴型 Agent Harness（当前版本：**`v0.5.10`**）。

支持任意 OpenAI 兼容端点——无论是云端 API（OpenAI / DeepSeek / Claude / Gemini / 通义千问等），还是自部署本地推理服务，单二进制开箱即用。

---

## 为什么选择 Cheshire Harness（OpenClaw 无缝迁移）

- **原位直读 OpenClaw Workspace**：零目录改造成本，直接挂载现有 `IDENTITY.md` / `SOUL.md` / `USER.md` / `AGENTS.md` / `TOOLS.md` / `MEMORY.md` / `DREAMS.md` / `memory/YYYY-MM-DD.md` / `skills/*/SKILL.md`。
- **一键迁移旧记忆库**：内置 `migrate-tdai` 子命令，只读将旧版 OpenClaw `memory-tdai/` 文本记忆导入嵌入式 SQLite（FTS5 + 可选向量索引 + 重排）。
- **100% 协议兼容 OpenClaw A2A**：原生实现 `/a2a/v1`（JSON-RPC 2.0 `SendMessage` / `GetTask`）与 `/.well-known/agent-card.json`，可直接与现有 OpenClaw 实例互通。
- **极低常驻内存与零运行时依赖**：基于 `tokio` + `axum` + `rusqlite (bundled)` + `rustls` 编译为单一二进制，常驻内存仅约 **18~55 MB**，无需 Node/Python 常驻进程。

## 核心特性

- **4 段式 Prompt Caching / KV-Cache 优先编译器**：
  - `Segment 0`（冻结前缀 SHA-256）：人设、核心规则、按名称确定性排序的 Tool Schema 与 `SKILL.md` 渐进索引，同时吃满云端前缀缓存折扣与本地 KV 复用。
  - `Segment 1`（低频记忆快照）：`MEMORY.md` 与近 1~2 日日志。
  - `Segment 2`（只追加多模态对话流）：支持图片自动控分辨率并直通任意支持 OpenAI Vision 的主模型；带 `tool_calls` 的历史消息兼容云端思考模型 `reasoning_content` 校验。
  - `Segment 3`（动态尾部）：精确时间、外置状态机 Hook 快照、主动记忆召回与环境感知条目，永不污染前缀缓存。
- **陪伴交互调度引擎**：Per-Session Actor 串行锁、连发防抖合并、未触发外部副作用前优雅打断（`CancellationToken`）、严格零误杀静默令牌判定（`[SILENT]` / `NO_REPLY` / `HEARTBEAT_OK`）、`stream_bubbles` 流式防抢发守卫、静默心跳无损回滚与自然短气泡节拍发送。
- **外置状态机 Hook 宿主（零编译热改）**：通过 5 个轻量脚本钩子驱动自定义情绪状态机、作息与惦记判定；唤醒脚本返回非 `0` 时 **0 LLM 调用、0 Token 消耗**。
- **纵深安全与内置 Web 管控台（v0.5.6）**：三档 RBAC（`Owner` / `TrustedUser` / `Guest`）、三态策略（`Allow` / `Ask` / `Deny`）、通配规则覆写、污点追踪防提示词注入、`.cheshire-harness/` 精细化 Shell 检测、防绕过熔断拆分、一次性当面审批单（`Once` / `Session` / `Always`）；内置 Fusion Liquid Glass 全量可视化管控台，覆盖全部 14 个 TOML 配置分区（凭据写保护脱敏、子标签与关键词搜索、`热生效`/`需重启` 标注）、系统诊断 Doctor、脱敏原始 TOML 审阅与磁盘重载、静态 Cron 编辑与立即试跑、实时 SSE 事件时间线与可选 CDP 共用浏览器。
- **开箱即用通道与工具**：原生 Tencent QQBot API v2（内置心跳看门狗、`RESUME` 续传与引用消息 `REFIDX` 三级反查隔离）、24 个内置工具（文件、Shell、记忆、提醒、文档解析、联网搜索/抓取等）及标准 `stdio`/`http` MCP Client。

## 可选扩展（按需启用）

以下能力默认不强依赖，云端 API 用户可直接忽略：

- **语音合成与转写**：接入任意 OpenAI 兼容 TTS（支持 `<voice instruct="...">` 情绪标签自动路由）与 ASR 端点。
- **图片生成与独立批量识图**：按需接入 ComfyUI / 自定义生图 API，或独立批量 OCR 视觉端点。
- **增强检索与自建搜索**：可选向量嵌入（`embedding_url`）+ 重排（`rerank_url`）升级三段式记忆召回，可选自建鉴权 SearXNG + 无头浏览器抓取兜底。
- **算力感知动态限流（`ComputeGuard`）**：**默认关闭（`enabled = false`）**；仅推荐在本地自部署 GPU 生图/推理服务且需要给非主人让路时开启。

## 文档导航

| 文档 | 内容说明 |
|---|---|
| [docs/protocol-and-tags.md](docs/protocol-and-tags.md) | 静默令牌（`[SILENT]` / `NO_REPLY` / `HEARTBEAT_OK`）零误杀规则、流式防抢发、自动拆气泡、`<voice>` / `<image>` 标签与系统边界标识 |
| [docs/tools-and-security.md](docs/tools-and-security.md) | 24 个内置工具完整参数表、MCP 扩展、RBAC 权限矩阵、审批口令、污点升级、熔断拆分与可选 `ComputeGuard` |
| [docs/hooks-and-api.md](docs/hooks-and-api.md) | 5 个外置生命周期 Hook 契约、跨会话活跃同步门控、全部 HTTP/SSE/Webhook/A2A 接口速查 |
| [docs/configuration.md](docs/configuration.md) | `agent.toml` 全量配置段、字段类型、默认值与热重载说明 |
| [docs/architecture-and-api-index.md](docs/architecture-and-api-index.md) | 6 个 Rust crate 结构、核心 Trait / 公开函数速查表与 CLI 子命令 |
| [config/agent.example.toml](config/agent.example.toml) | 可直接复制使用的通用配置模板 |

## 快速开始

```bash
# 编译 Release 单二进制
cargo build --release

# 运行全部单元测试
cargo test --workspace

# 复制模板并填写你的 OpenAI 兼容 API Key 与现有 OpenClaw Workspace 路径
cp config/agent.example.toml config/agent.toml

# 自检配置、Workspace、向量进度与前缀缓存状态
./target/release/cheshire-agent --config config/agent.toml doctor

# 终端 REPL 流式交互调试
./target/release/cheshire-agent --config config/agent.toml repl

# 启动常驻服务（内置 Web 调试台 / A2A / QQBot / 心跳与 Cron 调度）
./target/release/cheshire-agent --config config/agent.toml serve

# 只读迁移旧版 OpenClaw memory-tdai 文本记忆
./target/release/cheshire-agent --config config/agent.toml migrate-tdai --tdai-dir ~/.openclaw/memory-tdai
```
