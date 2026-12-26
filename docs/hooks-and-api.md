# 外置 Hook 脚本协议与 HTTP / Webhook / A2A 接口手册

Cheshire Harness 将所有情绪数值算法、惦记判定与作息状态机完全外置到独立脚本（Python / Shell 均可），支持零编译热改，同时提供完整的 HTTP 管控 API、SSE 遥测流、Webhook 事件口与 OpenClaw 兼容 A2A 协议。

---

## 1. 外置生命周期 Hook 契约

### 1.1 公共运行环境

所有 Hook 命令执行时（实现见 `crates/companion/src/hooks.rs`）统一满足：
* 工作目录（`cwd`）：`agent.workspace`
* 超时保护：`hooks.timeout_secs`（超时自动 `kill_on_drop`）
* 自动注入环境变量：
  * `CHESHIRE_AGENT_ID`：`agent.id`
  * `CHESHIRE_WORKSPACE`：`agent.workspace`
  * `[hooks.env]` 中声明的全部自定义变量（如 `STATE_FILE`、`MISSING_STATE_FILE`、`LEDGER_FILE` 等）

### 1.2 五个 Hook 详情

| 配置项 | 触发时机 | 输入 | 输出 / 退出码约定 |
|---|---|---|---|
| `heartbeat_tick_cmd` | 每次心跳周期开始（0 LLM） | 无 | 仅执行本地状态衰减/补算；非 0 退出码仅记录 warn 日志 |
| `wake_check_cmd` | `heartbeat_tick_cmd` 之后 | 无 | **退出码 `0` = 判定通过、允许唤醒 LLM**；**非 `0` = 安静跳过（0 LLM、0 显存）**。stdout（通常为 JSON）会作为临时块 `wake_decision_signal` 注入 Segment 3，不落入主会话历史 |
| `before_prompt_cmd` | 每轮推理构建 Segment 3 时 | 无 | 退出码 `0` 时，stdout（截断上限 4000 字符）注入 `[hidden_state_machine_snapshot]` |
| `after_turn_cmd` | 每轮对话结束后（异步 `spawn`，不阻塞回复） | **stdin JSON**（见下） | 非 0 退出码仅记录 warn 日志 |
| `idle_state_cmd` | `IdleConsolidator` 检测到互动增量时 | 自动在命令末尾追加 `--kind <kind>` | `<kind>` 取值为 `deep`、`care`、`sincere`、`perfunctory`、`fight` 之一；超时固定 10s |

`after_turn_cmd` 传入的 stdin JSON 结构：

```json
{
  "session_id": "qqbot:c2c:...",
  "channel": "qqbot",
  "sender_id": "...",
  "user_text": "用户输入文本",
  "reply_text": "模型原始回复文本",
  "is_silent": false,
  "steps": 1,
  "ttft_ms": 1420
}
```

> **开发建议**：在 `after_turn_cmd` 中优先判断 `if payload.get("is_silent"): return`，避免静默心跳被错误记为主动开口。

### 1.3 凌晨做梦与自动 Git 快照

当 `hooks.dream_enabled = true` 且到达本地时区 `dream_hour:dream_minute` 时，调度器会在独立会话 `dream:YYYY-MM-DD` 触发一次记忆整理任务。若 `dream_git_snapshot = true` 且工作区存在 `.git`，整理完成后自动执行 `git add -- MEMORY.md DREAMS.md memory/` 并在有变更时提交 `chore(dream): auto memory snapshot YYYY-MM-DD`（需预先配置该仓库的 `git user.name` 与 `user.email`）。

### 1.4 跨会话活跃同步与心跳防打扰门控（v0.5.2）

当主人在**非** `wake_target_session` 的常规通道（例如 `mc`、`console` 等，排除 `dream`/`cron`/`reminder`/`webhook`/`eye-review`）发送消息时，Harness 会自动向 `AwarenessPool` 写入：

* `source`: `active_session:{channel}`
* `summary`: `主人刚刚在 {channel} 会话（{session_id}）中与你互动：{前60字}`
* `ttl_secs`: `900`（15 分钟）

静音心跳触发前会检查 `AwarenessPool`：只要存在 15 分钟内活跃的 `active_session:*` 条目，即直接静默跳过并记录遥测，避免「正在另一通道互动时，QQ 却突然发久别问候」。

---

## 2. HTTP / 控制台 / 遥测 / Webhook 接口速查

所有接口默认监听 `server.bind`（若设置了 `server.base_path`，同时会挂载一份在 `<base_path>/...` 下）。

### 2.1 健康、遥测与调试台

| 方法与路径 | 说明 |
|---|---|
| `GET /`、`GET /console` | 内置单页 Web 调试与运维管控台（受 `server.console_enabled` 控制） |
| `GET /health` | 探活与基础指标（`ok`, `service`, `version`, `agent_id`, `agent_name`, `rss_mb`, `uptime_secs`, `qqbot_connected`, `rerank_calls`, `last_rerank_ms`, `background_jobs_active`） |
| `GET /api/telemetry` | 完整遥测快照（KV 前缀 SHA-256 与命中数、TTFT、心跳唤醒/静默计数、重排统计、最近工具调用轨迹、Hook 状态快照） |
| `GET /api/events` | SSE 实时事件流（思考增量、正文增量、工具事件、审批单创建/结算等） |

### 2.2 会话与同步对话

| 方法与路径 | 说明 |
|---|---|
| `POST /api/chat` | 同步对话入口（跳过防抖直接执行）。JSON 请求体：`{"session_id":"...","channel":"console","sender_id":"console-user","text":"...","images":[]}`；返回 `reply`, `bubbles`, `reasoning`, `voices`, `images`, `steps`, `ttft_ms`, `total_ms`, `prompt_tokens`, `completion_tokens`, `cached_tokens`, `frozen_prefix_sha256` |
| `GET /api/sessions` | 列出所有会话及其消息数、最后更新时间 |
| `GET /api/sessions/{id}` | 读取指定会话最近 120 条消息 |
| `DELETE /api/sessions/{id}` | 清空指定会话消息并撤销该会话所有临时审批放行规则 |
| `POST /api/sessions/{id}/compact` | 立即对该会话执行带前情提要的工具对安全压缩 |

### 2.3 提醒与静态 Cron

| 方法与路径 | 说明 |
|---|---|
| `GET /api/reminders` | 列出持久化定时提醒（支持 `?include_done=true`） |
| `POST /api/reminders` | 新建持久化定时提醒 |
| `DELETE /api/reminders/{id}` | 取消指定提醒 |
| `POST /api/cron` | 可视化增删/启停 `[[cron]]` 配置任务并持久化（编辑改名时可携带 `original_name` 避免重复） |
| `POST /api/cron/run` | 手动立即试跑指定静态 `[[cron]]` 任务（请求体 `{"name":"..."}`，非静默任务复用出站目标白名单校验） |

### 2.4 审批与安全管控

| 方法与路径 | 说明 |
|---|---|
| `GET /api/approvals` | 列出当前未过期的待批单（`approvals`）与会话临时放行规则（`session_grants`） |
| `POST /api/approvals/{id}/approve` | 批准指定审批单。可选请求体：`{"scope":"once\|session\|always","rule":"可选自定义规则"}` |
| `POST /api/approvals/{id}/reject` | 拒绝并取消指定审批单 |
| `DELETE /api/approvals/session-grants` | 撤销指定会话/规则（或全部）会话级临时放行 |
| `GET /api/security/audit` | 查看近期安全决策与审批审计日志（SQLite `security_audit`） |
| `GET /api/security/users` | 查看 `owner_ids`、`trusted_user_ids`、`user_aliases` 与近期可见群成员目录 |
| `POST /api/security/users` | 增删信任用户或修改别名并持久化 |
| `POST /api/security/rules` | 增删自定义规则。请求体：`{"bucket":"allow\|ask\|deny","op":"add\|remove","rule":"..."}` |
| `GET /api/security/compute` | 实时探测路由网关、推理引擎与本机 GPU 算力负载级别 |

### 2.5 热配置、工具、技能、记忆与工作区

| 方法与路径 | 说明 |
|---|---|
| `GET /api/config` | 读取全部 14 个分区的脱敏配置（密钥字段仅返回 `has_*` 布尔值，MCP `env`/`headers` 敏感值打码为 `<REDACTED>`） |
| `POST /api/config` | 分区在线热更新全部 14 个配置分区并原子写回 `agent.toml`（凭据写保护；返回 `restart_required` 与 `restart_fields`） |
| `GET /api/config/toml` | 导出脱敏后的当前运行时 TOML 全文（所有密钥均以 `<REDACTED>` 占位） |
| `POST /api/config/reload` | 手动从磁盘重载配置文件并替换内存快照 |
| `GET /api/config/tunables` / `POST /api/config/tunables` | 读取/快速热调防抖、流式气泡、空闲提炼与重排阈值 |
| `GET /api/diagnostics` | 系统诊断 Doctor：并发探测主/备 LLM、Rerank、Embedding、TTS、ASR、VL4B、ComfyUI、SearXNG、CDP 浏览器、QQBot、MCP、Workspace、SQLite 与配置文件健康状态 |
| `GET /api/tools` / `POST /api/tools/toggle` | 列出全部已注册工具（含被禁用项）与一键启停（修改 `tools.deny`） |
| `GET /api/skills` / `GET /api/skills/{name}` | 浏览已发现技能索引及完整 `SKILL.md` |
| `GET /api/memory/stats` | SQLite 记忆条数、向量覆盖进度、FTS5 与引用索引统计 |
| `GET /api/memory/chunks` / `DELETE /api/memory/chunks/{id}` | 按关键字检索或精准删除指定记忆分片（同步清理向量与 FTS5） |
| `POST /api/memory/sync` | 手动重新扫描同步工作区 Markdown 到 SQLite |
| `GET /api/workspace/files` | 列出允许在线浏览编辑的工作区引导/记忆/日记 Markdown 文件 |
| `GET /api/workspace/file` / `POST /api/workspace/file` | 安全读取/保存工作区 Markdown 文件（受敏感路径保护校验） |

### 2.6 心跳触发、环境感知与后台任务

| 方法与路径 | 说明 |
|---|---|
| `POST /api/hooks/heartbeat` | 手动立即执行一次静音心跳判定并返回 `(woken, detail)` |
| `GET /api/awareness` / `DELETE /api/awareness` | 查看或清空当前未过期的静默环境感知条目 |
| `GET /api/jobs` | 查看后台异步任务队列与近期结果摘要 |
| `POST /webhooks/event` | 外部哨兵/游戏桥/客户端事件统一入口（见下方说明） |

`POST /webhooks/event` 请求体示例：

```json
{
  "source": "minecraft",
  "mode": "ambient",
  "ttl_secs": 900,
  "text": "当前位于主城坐标 (10,64,-8)，夜间晴朗"
}
```

* `mode = "ambient"`（默认）：写入 `AwarenessPool`，不主动打断或刷屏，仅在 `ttl_secs` 有效期内静默注入后续对话与心跳的 Segment 3。
* `mode = "active"`：立即投递到 `session_id`（默认 `webhook:<source>`）触发一轮推理，支持可选 `images` URL 数组。

---

## 3. A2A 跨 Agent 协议（兼容 OpenClaw）

| 方法与路径 | 说明 |
|---|---|
| `GET /.well-known/agent-card.json`、`GET /.well-known/agent.json` | Agent Card 能力描述发现端点 |
| `POST /a2a/v1` | JSON-RPC 2.0 端点，支持 `SendMessage`（`message/send`）与 `GetTask`（`tasks/get`） |

* 鉴权：HTTP Header `Authorization: Bearer <token>`，采用 SHA-256 常量时间比对（匹配 `[channels.a2a.peers.<name>].token`）。
* 保护：内置滑动窗口限流（`rate_limit_per_minute`）、`message_id` 去重以及防止双 Agent 无限互相回复的自动轮次预算（`max_auto_turns`）。

---

## 4. 共用浏览器桥接 API（`[browser]` 启用时可用）

| 方法与路径 | 说明 |
|---|---|
| `GET /api/browser/status` | 探测 CDP 可达性、浏览器版本与 `page` 标签页列表 |
| `POST /api/browser/tabs/new` | 新建标签页（Body `{ "url": "https://..." }`） |
| `POST /api/browser/tabs/{id}/activate` | 激活指定标签页 |
| `DELETE /api/browser/tabs/{id}` | 关闭指定标签页 |
| `GET /api/browser/tabs/{id}/screenshot` | 抓单帧 JPEG Base64 与当前 URL/标题（支持 `?quality=75`） |
| `POST /api/browser/tabs/{id}/action` | 一次性动作（`navigate` / `reload` / `back` / `forward` / `resize` / `mouse` / `key` / `insert_text`） |
| `GET /ws/browser` | WebSocket 实时 Screencast + 双向交互桥接（Query `tab_id`、`width`、`height`、`quality`、`mobile`） |

断开 `/ws/browser` 时服务端会自动向 Chrome 发送 `Page.stopScreencast` 与 `Emulation.clearDeviceMetricsOverride`，不占用后台资源且不干扰自动化脚本视口。
