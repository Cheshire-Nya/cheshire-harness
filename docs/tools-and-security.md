# 内置工具与纵深安全权限参考

本文档列出 Cheshire Harness（v0.5.2）的全部 **24 个内置工具**、MCP 外部工具接入方式，以及完整的 RBAC 分级、三态策略引擎、当面审批闸门、防绕过熔断与动态算力感知限流机制。

---

## 1. 内置工具清单（24 个）

所有工具在发送给 LLM 前按 `name` 确定性排序，确保 Segment 0 的 Prefix KV Cache 稳定命中。标记 `side_fx = true` 的工具一旦开始执行，本轮将置位 `side_effect_committed = true` 并禁用新消息打断。

### 1.1 文件与工作区（6 个）

| 工具名 | 必填参数 | 可选参数 | 风险分级 | `side_fx` | 作用 |
|---|---|---|---|---|---|
| `read_file` | `path` | `start_line`, `end_line` | `read_only` | `false` | 读取文本文件（支持相对工作区路径或绝对路径，以及按行区间截取） |
| `write_file` | `path`, `content` | `append` | `workspace_write` | `true` | 创建、覆盖或追加写入文件（自动创建父目录） |
| `edit_file` | `path`, `target`, `replacement` | — | `workspace_write` | `true` | 对已有文件执行精确字符串替换 |
| `list_dir` | — | `path` | `read_only` | `false` | 列出目录中的文件与子目录 |
| `search_files` | `query` | `subdir`, `max_matches` | `read_only` | `false` | 在工作区文本文件中按关键字检索匹配行 |
| `inspect_file` | `path` | `max_chars` | `read_only` | `false` | 安全只读解析 `inbox/` 下载的 PDF、`.docx`、`.xlsx`、`.pptx`、ZIP 目录、图片元数据与纯文本（无需 Shell，不执行文件内代码） |

### 1.2 系统执行与后台长任务（3 个）

| 工具名 | 必填参数 | 可选参数 | 风险分级 | `side_fx` | 作用 |
|---|---|---|---|---|---|
| `exec_shell` | `command` | `timeout_secs` | `system_exec` | `true` | 在工作区目录执行 Shell 命令，自动注入 `[hooks.env]`，带进程组硬超时保护 |
| `spawn_background_task` | `task_type`, `description`, `params` | — | `system_exec` | `true` | 将耗时任务（Shell 长命令 / `vl4b_batch` 批量识图 / `comfy_generate` 生图）提交后台异步执行并立即返回 `job_id`，完成后自动回传原会话 |
| `list_background_tasks` | — | — | `read_only` | `false` | 查看运行中与近期完成的后台异步任务及结果摘要 |

### 1.3 记忆与技能（3 个）

| 工具名 | 必填参数 | 可选参数 | 风险分级 | `side_fx` | 作用 |
|---|---|---|---|---|---|
| `memory_search` | `query` | `limit` | `read_only` | `false` | 从 SQLite 记忆库宽召回候选（FTS5 + 向量 RRF），经重排模型精排返回相关片段 |
| `memory_append` | `entry` | — | `workspace_write` | `true` | 向当日 `memory/YYYY-MM-DD.md` 追加重要记忆并立即写入 SQLite 检索索引 |
| `load_skill` | `name` | — | `read_only` | `false` | 按名称渐进加载完整 `SKILL.md` 使用指南，避免把全部技能塞入常驻 System Prompt |

### 1.4 多模态工具（4 个）

| 工具名 | 必填参数 | 可选参数 | 风险分级 | `side_fx` | 作用 |
|---|---|---|---|---|---|
| `view_image` | — | `image_path`, `image_paths`, `items`, `prompt` | `read_only` | `false` | 读取本地图片（1~4 张）并直通主模型原生视觉塔识别画面，无需 VL4B |
| `vl4b_batch_vision` | `image_paths`, `prompt` | `items` | `read_only` | `false` | 专用于大批量图片识别/批量截图 OCR 的本地 VL4B 工具 |
| `breeze_speak` | `text` | `instruct`, `voice` | `safe_compute` | `true` | 调用 Breeze TTS 生成情绪语音音频文件 |
| `comfy_generate` | `prompt` | `negative_prompt`, `width`, `height` | `safe_compute` | `true` | 调用 ComfyUI / 生图 API；非主人调用受 `ComputeGuard` 动态算力限流 |

### 1.5 联网搜索与网页抓取（2 个）

| 工具名 | 必填参数 | 可选参数 | 风险分级 | `side_fx` | 作用 |
|---|---|---|---|---|---|
| `web_search` | `query` | `count`, `categories`, `time_range`, `provider` | `read_only` | `false` | 默认走自建鉴权 SearXNG 多引擎聚合，失败自动降级 DeepSeek 服务端联网搜索 |
| `web_fetch` | `url` | `mode`, `max_chars` | `read_only` | `false` | 默认三级升级抓取：原生 HTTP 清洗 → `r.jina.ai` 阅读器 → 本地真实无头 Chromium 渲染（`mode=browser` 可直接走浏览器） |

### 1.6 跨会话通信与定时提醒（5 个）

| 工具名 | 必填参数 | 可选参数 | 风险分级 | `side_fx` | 作用 |
|---|---|---|---|---|---|
| `send_message` | `target_session` | `text`, `voice_text`, `voice_instruct`, `image_path`, `image_caption` | `external_send` | `true` | 主动向授权会话（支持别名或完整 `session_id`）发送文字、情绪语音或图片；**勿用于当前会话常规拆条回复** |
| `a2a_send` | `peer`, `text` | `wait_reply` | `external_send` | `true` | 通过 `/a2a/v1` 协议向已配置的同伴 Agent 发送消息 |
| `schedule_reminder` | `title`, `message` | `delay_minutes`, `delay_secs`, `fire_at`, `repeat`, `target_session` | `workspace_write` | `true` | 创建持久化定时提醒或循环闹钟（存入 SQLite，重启不丢）；`repeat` 支持 `daily:HH:MM`、`weekday:HH:MM`、`every:<secs>[s\|m\|h]` |
| `list_reminders` | — | `include_done` | `read_only` | `false` | 查看待触发（或含已完成）的定时提醒与循环闹钟 |
| `cancel_reminder` | `id` | — | `workspace_write` | `true` | 按 ID 取消尚未触发的定时提醒或循环闹钟 |

### 1.7 权限管理（1 个）

| 工具名 | 必填参数 | 可选参数 | 风险分级 | `side_fx` | 作用 |
|---|---|---|---|---|---|
| `manage_trusted_users` | `action` | `user_id`, `name_or_alias`, `alias` | `admin_control` | `true` | 仅主人可用：查看近期群成员、授/撤 `trusted_user_ids` 权限、绑定联系人别名（自动持久化至配置） |

### 1.8 MCP 外部工具扩展

通过 `[[mcp.servers]]` 支持 `stdio` 与 `http` 两种 MCP 传输模式。外部工具会在启动时自动发现并注册进 `ToolRegistry`（工具可见性与策略判定沿用统一 `ToolRiskTier` 机制）。注意：若 `tools.deny` 中包含某工具名，该工具会被隐藏停用。

---

## 2. RBAC 角色分级与工具风险矩阵

### 2.1 三档角色（`ActorRole`）

`resolve_actor_role` 按以下顺序判定：

1. 若 `security.enabled = false`、`security.owner_ids` 为空、或属于内部来源（`webhook` / `reminder` / `cron` / `background_job` / `heartbeat` / `console`）→ `owner`。
2. 若通道属于 `console` / `cli` / `repl` / `dream` / `eye-review` / `reminder` / `cron` / `webhook` / `a2a` → `owner`。
3. 若 `sender_id` 属于内置系统身份（`heartbeat`、`scheduler`、`reminder`、`cron`、`background-worker`、`console`、`console-user`、`cli`、`local-owner`、`agent-eye`）→ `owner`。
4. 命中 `security.owner_ids` → `owner`。
5. 命中 `security.trusted_user_ids` → `trusted_user`。
6. 其他 → `guest`。

### 2.2 工具可见性与默认权限

当 `security.group_non_owner_readonly = true` 时，发往 LLM 的 `tool_defs` 会按角色过滤：

| `ToolRiskTier` | `owner` | `trusted_user` | `guest` |
|---|---|---|---|
| `read_only` | 允许 | 允许 | 允许 |
| `safe_compute` | 允许 | 允许（受算力限流） | 取决于 `guest_allow_safe_compute`（受算力限流） |
| `workspace_write` | 允许（污点态改核心文件需 `Ask`） | 拒绝/隐藏 | 拒绝/隐藏 |
| `external_send` | 允许（受出站白名单约束；污点态需 `Ask`） | 拒绝/隐藏 | 拒绝/隐藏 |
| `system_exec` | 允许（高影响命令或污点态需 `Ask`） | 拒绝/隐藏 | 拒绝/隐藏 |
| `admin_control` | 允许（污点态需 `Ask`） | 拒绝/隐藏 | 拒绝/隐藏 |

---

## 3. 三态策略评估引擎（`Allow` / `Ask` / `Deny`）

`evaluate_tool_policy` 按以下严格优先级执行（实现见 `crates/core/src/security.rs`）：

1. **绝对红线毁灭命令**（任何角色均 `Deny`）：如 `rm -rf /`、`rm -fr /*`、`mkfs.`、fork 炸弹、`dd if=/dev/zero of=/dev/`、覆盖 `/dev/sda`/`/dev/nvme`、`chmod -R 777 /`。
2. **凭据与敏感路径访问检测**：
   * 非主人 → `Deny`；主人群聊 → `Deny`；主人私聊 → `Ask`（`is_credential = true`，原文不落库）。
   * 受保护路径含：`/.ssh`、`/.gnupg`、`/.config/cheshire-searxng`、`/.config/agent-eye`、`/var/lib/agent-eye/token`、`/etc/cheshire-searxng`、`/etc/shadow`、`/etc/gshadow`、`/etc/sudoers`、`/.openclaw/openclaw.json`、`/.aws/credentials`、以及 `security.extra_denied_paths`。
   * **`.cheshire-harness/` 精细化检测（v0.5.2）**：
     * `read_file` 等文件工具仅拦截 `/.cheshire-harness/*.toml`。
     * `exec_shell` 按子命令分段检查：放行纯目录查看（`ls`、`stat`、`du` 等）和查看明确非敏感脚本/文档扩展名（`.py`、`.sh`、`.md`、`.service`、`.txt` 且不含敏感关键词）；**严格拦截**任何触及 `.toml` / `.db` / `.sqlite` / `.env`、`token` / `key` / `secret` / `pass` / `cred`、通配符 `*`/`?`、打包导出（`tar`/`zip`/`base64`/`scp`/`curl`）及 `cd ~/.cheshire-harness` 后的脚本读取。
3. **非主人角色硬分级拦截**：不在允许等级内直接 `Deny`。
4. **出站目标白名单硬检查**：`send_message` / `schedule_reminder` 解析 `target_aliases` 后校验 `allowed_send_targets`。
5. **自定义通配规则覆写**（优先级：`deny_rules > ask_rules > allow_rules`）：
   * 规则格式：`"tool_name"` 或 `"tool_name(通配符*)"`，例如 `"exec_shell(systemctl --user restart *)"`。
6. **Owner 默认矩阵与污点升级（Taint Escalation）**：
   * 本轮一旦读入外部网页（`web_search` / `web_fetch`）、外部文档（`inspect_file`）、`<untrusted_external_data>` 或合并了非主人消息，即进入 `turn_tainted = true`。
   * 污点态下，`system_exec`、`external_send`、`admin_control` 以及修改核心文件（`SOUL.md`、`IDENTITY.md`、`AGENTS.md`、`USER.md`、`MEMORY.md`、`.cheshire-harness/`）的 `workspace_write` 会自动从 `Allow` 升级为 `Ask`。
   * 干净态下，对非 `/tmp/` 的递归 `rm -r/-rf`、`apt remove/purge`、`docker rm -f / system prune / volume rm`、`systemctl mask`、`iptables -F`、`ufw disable`、`userdel`、`shutdown`、`poweroff`、`reboot` 等高影响运维命令也会触发 `Ask`。

---

## 4. 一次性当面审批协议（`ApprovalManager`）

触发 `Ask` 后系统会生成审批单 `apr-xxxxxx`（默认有效期 `approval_ttl_secs = 120s`），绑定 `session_id` + `tool_name` + 参数 SHA-256。

主人在该会话直接回复以下口令可走**零 LLM 审批快通道**精准执行（也可在 Web 调试台点击审批）：

| 放行作用域 | 可用中文/英文口令（可附带审批单号 `apr-xxxxxx`） | 说明 |
|---|---|---|
| `Once`（仅本次） | `确认` / `同意` / `批准` / `放行` / `准许` / `仅本次` / `approve` / `yes` / `once` / `ok` / `可以` / 直接回单号 | 敏感凭据类**强制仅允许 `Once`**，结果原文不入 SQLite |
| `Session`（本会话同类） | `本会话允许` / `本次会话允许` / `会话允许` / `session allow` / `session` | 添加内存级通配放行规则（重启或清空会话失效） |
| `Always`（永久白名单） | `永久允许` / `始终允许` / `永久放行` / `always allow` / `always` | 自动将推导规则原子持久化至 `[security].allow_rules` |
| 拒绝取消 | `拒绝` / `取消` / `不同意` / `不准` / `驳回` / `deny` / `reject` / `cancel` / `no` / `算了` | 取消该审批单并记录审计日志 |

---

## 5. 防绕过熔断拆分（v0.5.2）

`AgentEngine::run_turn` 将熔断状态拆分为两个独立开关：

* **`hard_deny_lockdown`**：仅在真安全红线或非主人越权触发 `PolicyDecision::Deny` 时置 `true`。一旦置位，本轮剩余步骤锁死所有 `system_exec` 与 `external_send` 调用，严禁换命令绕过。
* **`credential_ask_pending`**：仅在主人私聊触发敏感凭据审批单（`PolicyDecision::Ask { is_credential: true }`）时置 `true`。它**只阻止本轮继续重试或换方式读取敏感凭据**，绝不锁死 `send_message` / `a2a_send` 汇报或其他无关常规只读命令。

---

## 6. 动态算力感知限流（`ComputeGuard`）

针对非主人调用 `comfy_generate` 等 `safe_compute` 工具，Harness 会实时探测三级信号：
1. 路由网关健康接口（`router_health_url`：`inflight` / `running` / `queued` / `shed_active`）
2. 推理引擎 Prometheus 指标接口（`inference_metrics_url`：`num_requests_running` / `waiting`）
3. 本机 GPU 利用率（`gpu_moderate_threshold_pct` / `gpu_busy_threshold_pct`）

* **全局忙碌 / 长任务运行中**：非主人生图立即礼貌让路（审计记为 `rate_limited`）。
* **中度负载**：按 `trusted_moderate_burst` / `trusted_moderate_refill_secs` 收紧配额。
* **全局空闲**：放宽至 `trusted_idle_*` 与 `guest_idle_*` 令牌桶配额。
