# 完整配置参考（`agent.toml`）

Cheshire Harness 通过 `ConfigStore::load_and_watch` 监听配置文件所在目录（兼容原子重命名替换与 150ms 防抖重试）。保存合法修改后自动热重载，无需重启进程。

> 以下默认值直接对应 `crates/core/src/config.rs`。带有 `~/` 的路径字段会自动展开为当前用户的 `$HOME`。

---

## `[agent]` — 实例身份与上下文窗口

| 字段 | 默认值 | 说明 |
|---|---|---|
| `id` | *(必填)* | 实例唯一 ID；SQLite 文件名固定为 `<data_dir>/<id>.db` |
| `name` | *(必填)* | 显示名称，会注入 Segment 0 与遥测面板 |
| `workspace` | *(必填)* | 原位直读的工作区路径（兼容 OpenClaw 目录结构） |
| `data_dir` | `"~/.cheshire-harness"` | 运行期 SQLite 与状态数据目录 |
| `timezone` | `"+08:00"` | 本地时区偏移（如 `"+08:00"`、`"-05:00"`），用于时间注入、做梦与定时提醒 |
| `max_tool_steps` | `16` | 单轮 ReAct 工具调用最大步数 |
| `max_context_tokens` | `480000` | 模型总上下文预算 |
| `compact_trigger_tokens` | `380000` | 历史估算超过该值时触发带「前情提要」的工具对安全压缩 |
| `keep_recent_messages` | `24` | 压缩时尽量保留的最近消息条数（自动向左对齐到 `user` 边界） |
| `bootstrap_max_chars` | `45000` | 单个常驻引导 Markdown 文件的最大截断字符数 |
| `bootstrap_files` | `["IDENTITY.md","SOUL.md","USER.md","TOOLS.md","AGENTS.md"]` | 依次拼入 Segment 0 冻结前缀的文件列表 |

## `[llm]` — 主推理与回退端点

| 字段 | 默认值 | 说明 |
|---|---|---|
| `base_url` | *(必填)* | OpenAI 兼容 `/v1` 端点（例如 `http://127.0.0.1:8390/v1`） |
| `api_key` | `""` | API 密钥（如设置 `api_key_env` 且环境变量非空则优先使用环境变量） |
| `api_key_env` | `None` | 可选 API 密钥环境变量名 |
| `model` | *(必填)* | 模型名或路由别名 |
| `fallback_base_url` / `fallback_api_key` / `fallback_model` | `None` | 可选首字前失败自动回退端点 |
| `temperature` | `None` | 采样温度（不填则由网关决定） |
| `max_tokens` | `8192` | 单次最大生成 tokens |
| `timeout_secs` | `300` | 请求超时秒数 |
| `vision_max_edge` | `1568` | 日常聊天图片直通视觉塔前缩放最大边长 |
| `vision_jpeg_quality` | `85` | 图片重编码 JPEG 质量 |
| `extra_body` | `{}` | 透传给网关的附加 JSON 字段 |

## `[server]` — HTTP 与调试台

| 字段 | 默认值 | 说明 |
|---|---|---|
| `bind` | `"0.0.0.0:24600"` | HTTP 监听地址 |
| `base_path` | `""` | 反向代理子路径前缀（如 `"/agent"`；根路径留空） |
| `auth_token` | `None` | 可选鉴权令牌预留字段 |
| `console_enabled` | `true` | 是否开启内置 Web 调试控制台 |
| `telemetry_enabled` | `true` | 是否采集遥测信息 |
| `hub_webhook_url` | `None` | 可选外部面板回调地址 |

## `[companion]` — 陪伴交互与拆气泡

| 字段 | 默认值 | 说明 |
|---|---|---|
| `debounce_ms` | `6000` | 用户连发消息基础防抖合并窗口（ms） |
| `debounce_max_ms` | `30000` | 持续连发的最大合并等待上限（ms） |
| `interrupt_on_new_message` | `true` | 未触发外部副作用前，允许新消息优雅取消并合并重算 |
| `bubble_split` | `true` | 开启自然短气泡切分 |
| `stream_bubbles` | `true` | 无工具调用时流式分段发送气泡（内置严格防抢发守卫；心跳轮次自动禁用） |
| `bubble_min_delay_ms` / `bubble_max_delay_ms` | `350` / `1100` | 气泡间打字节拍延迟范围（ms） |
| `bubble_max_count` | `4` | 单轮最多拆出的气泡数量 |
| `tts_auto_tagged` | `true` | 自动解析 `<voice instruct="...">...</voice>` 标签并合成语音 |
| `idle_consolidate_enabled` | `false` | 是否开启后台空闲异步记账与记忆提炼 |
| `idle_consolidate_secs` | `180` | 停聊多少秒后触发提炼 |
| `idle_consolidate_min_turns` | `4` | 累计多少轮立即触发提炼 |
| `idle_consolidate_exclude_prefixes` | `[]` | 跳过空闲异步记账与提炼的会话 ID 前缀（如 `["mc:"]`） |
| `group_turn_cooldown_secs` | `12` | 双 Agent 同群防抢话冷却（秒） |
| `peer_bot_ids` | `[]` | 同群同伴 Bot 的 `sender_id` 列表 |

## `[hooks]` 与 `[hooks.env]` — 外置状态机与心跳

| 字段 | 默认值 | 说明 |
|---|---|---|
| `env` | `{}` | 统一注入给全部 Hook 脚本和 `exec_shell` 的环境变量表 |
| `timeout_secs` | `15` | 单个 Hook 脚本硬超时（秒） |
| `heartbeat_enabled` | `false` | 是否启用后台随机抖动静音心跳 |
| `heartbeat_interval_secs` | `1620` | 心跳基础周期（秒，默认 27 分钟） |
| `heartbeat_jitter_secs` | `300` | 心跳随机抖动范围（`±jitter` 秒） |
| `heartbeat_tick_cmd` | `[]` | 纯本地状态补算命令 |
| `wake_check_cmd` | `[]` | 唤醒判定命令（退出码 `0` 才唤醒 LLM，非 `0` 安静跳过） |
| `wake_prompt_files` | `[]` | 唤醒通过后才临时读取注入的 Markdown 文件列表 |
| `wake_target_session` | `"console:main"` | 唤醒默认投递的目标会话 |
| `before_prompt_cmd` | `[]` | 每轮推理前只读拉取状态快照命令 |
| `after_turn_cmd` | `[]` | 每轮结束后异步记账命令（stdin 传 JSON，含 `is_silent`） |
| `idle_state_cmd` | `[]` | 空闲提炼后补记状态的前缀命令（自动追加 `--kind <kind>`） |
| `dream_enabled` | `false` | 是否启用每日凌晨做梦整理 |
| `dream_hour` / `dream_minute` | `3` / `0` | 每日做梦本地触发时刻 |
| `dream_prompt` | `None` | 自定义做梦提示词（留空使用内置默认提示） |
| `dream_git_snapshot` | `true` | 做梦后自动提交 `MEMORY.md`、`DREAMS.md`、`memory/` 的 Git 快照 |

## `[multimodal]` — 语音、批量识图与生图

| 字段 | 默认值 | 说明 |
|---|---|---|
| `breeze_url` / `breeze_api_key` | `None` / `""` | Breeze TTS OpenAI 兼容 `/v1/audio/speech` 端点与密钥 |
| `breeze_voice` / `breeze_model` / `breeze_format` | `"default"` / `"breeze-tts"` / `"wav"` | TTS 默认音色、模型与格式 |
| `asr_url` / `asr_api_key` / `asr_api_key_file` / `asr_model` | `None` / `""` / `None` / `"sensevoice"` | 语音条转写 ASR 端点与密钥（支持文件读取） |
| `vl4b_url` / `vl4b_model` | `None` / `"vl4b"` | 可选：`vl4b_batch_vision` 批量识图工具专用端点 |
| `comfy_url` | `None` | ComfyUI / 生图 API 基址 |

## `[memory]` — 三段式记忆检索（FTS5 + 向量 RRF + Rerank）

| 字段 | 默认值 | 说明 |
|---|---|---|
| `auto_recall` | `true` | 每轮自动检索并注入 Segment 3 |
| `recall_candidates` | `20` | 一段式宽召回候选条数 |
| `recall_top_k` | `4` | 重排精筛后最终保留条数 |
| `recall_min_query_chars` | `4` | 极短消息跳过自动召回重排的阈值 |
| `rerank_url` / `rerank_model` / `rerank_api_key` | `None` / `"rerank.local"` / `""` | 重排端点与密钥（留空自动复用 `[llm].api_key`） |
| `rerank_min_score` | `-1.0` | `bge-reranker-v2-m3` 原始 logit 过滤阈值 |
| `rerank_timeout_secs` | `8` | 重排超时秒数 |
| `embedding_url` / `embedding_model` / `embedding_api_key` | `None` / `"kinfra-text-embedding-4b"` / `""` | 可选向量嵌入端点（启用后自动升级三段式 RRF 融合） |
| `embedding_timeout_secs` | `10` | 嵌入超时秒数 |
| `embedding_bg_enabled` / `embedding_bg_batch_size` | `true` / `16` | 启动后后台低速补齐历史向量索引 |

## `[channels.a2a]` 与 `[channels.a2a.peers.<name>]`

| 字段 | 默认值 | 说明 |
|---|---|---|
| `enabled` | `false` | 启用 `/a2a/v1` 与 Agent Card 发现 |
| `rate_limit_per_minute` | `60` | 单 peer 每分钟请求限流 |
| `reply_timeout_ms` | `240000` | 同步等待响应超时（ms） |
| `expose_agents` | `[]` | Agent Card 暴露的 agent ID 列表 |
| `advertised_url` | `None` | 对外通告的 URL |
| `max_auto_turns` | `6` | 防双 Agent 无限循环的自动轮次预算 |
| `peers.<name>.token` | *(必填)* | 对方入站调用携带的 Bearer Token |
| `peers.<name>.url` / `outbound_token` | `None` | 我方主动调用对方的 `/a2a/v1` 地址与出站 Token |

## `[channels.qqbot]` 与 `[channels.qqbot.groups.<openid>]`

| 字段 | 默认值 | 说明 |
|---|---|---|
| `enabled` | `false` | 启用原生 QQBot Gateway v2 |
| `app_id` / `client_secret` | `""` | 机器人凭据 |
| `sandbox` | `false` | 是否连沙箱环境 |
| `dm_policy` | `"allowlist"` | 私聊策略：`"open"` 或 `"allowlist"` |
| `allow_from` | `[]` | 私聊允许名单 |
| `require_mention_in_group` | `false` | 全局群聊是否必须 `@` 机器人 |
| `groups.<openid>.name` / `require_mention` | `""` / `false` | 按群覆写 `@` 触发规则 |
| `max_attachment_bytes` | `52428800` | 入站任意文件单文件下载上限（默认 50 MB） |
| `markdown_support` | `true` | 是否按 Markdown 消息能力发信 |
| `intents` | `33554432` | 默认订阅 `GROUP_AND_C2C_EVENT (1 << 25)` |

## `[tools]`、`[[mcp.servers]]`、`[[cron]]`

* `[tools]`：`shell_enabled` (`true`)、`shell_timeout_secs` (`45`)、`shell_max_output_bytes` (`32768`)、`deny` (`[]`)、`extra_skill_dirs` (`[]`)。
* `[[mcp.servers]]`：`name`、`transport` (`"stdio"` 或 `"http"`)、`enabled` (`true`)、`timeout_secs` (`60`，范围 `5..=600`)、`command`/`args`/`env`（stdio）或 `url`/`headers`（http）。
* `[[cron]]`：`name`、`enabled` (`true`)、`schedule`（`"daily:HH:MM"` / `"weekday:HH:MM"` / `"every:3600s"`）、`target_session`、`prompt`、`silent` (`false`；为 `true` 时在独立 `cron:<name>` 静默执行不外发)。

## `[web]` — 联网搜索与三级抓取

| 字段 | 默认值 | 说明 |
|---|---|---|
| `enabled` | `true` | 总开关 |
| `searxng_url` / `searxng_token` / `searxng_token_file` | `None` / `""` / `None` | 自建鉴权 SearXNG 主搜索 |
| `deepseek_search_url` / `deepseek_search_model` / `deepseek_search_api_key` / `deepseek_search_api_key_file` | `None` / `"deepseek-flash"` / `""` / `None` | SearXNG 失败时的 DeepSeek Responses API 兜底 |
| `proxy_url` | `None` | 抓取海外网页可选 HTTP/SOCKS 代理 |
| `jina_reader_enabled` | `true` | 二级阅读器兜底（`r.jina.ai`） |
| `browser_fetch_cmd` | `[]` | 三级终极无头 Chromium 抓取命令数组 |
| `timeout_secs` / `max_fetch_chars` | `20` / `12000` | 抓取超时与正文截断字符上限 |

## `[security]` 与 `[security.compute_guard]`

| 字段 | 默认值 | 说明 |
|---|---|---|
| `enabled` | `true` | 安全策略引擎总开关 |
| `owner_ids` | `[]` | 受信任主人 `sender_id` 列表（留空则不区分主客） |
| `trusted_user_ids` | `[]` | 受信任熟人/亲友 `sender_id` 列表 |
| `user_aliases` | `{}` | `user_id -> 别名` 映射，支撑指名道姓授/撤权 |
| `group_non_owner_readonly` | `true` | 非主人隐藏/禁用高危工具 |
| `guest_allow_safe_compute` | `true` | 是否允许普通群友在全局算力空闲时调用 `safe_compute` |
| `approval_enabled` / `approval_ttl_secs` | `true` / `120` | 一次性当面审批闸门开关与有效期（秒） |
| `taint_escalation` | `true` | 污点追踪自动升级高风险动作至 `Ask` |
| `protect_sensitive_paths` / `extra_denied_paths` | `true` / `[]` | 保护敏感凭据路径（含 `.cheshire-harness/` 精细化检测） |
| `block_dangerous_shell` | `true` | 拦截毁灭性系统命令与直接凭据外传 |
| `frame_untrusted_content` | `true` | 不可信外部数据包裹 `<untrusted_external_data>` |
| `redact_known_secrets` | `true` | 自动脱敏工具输出与最终回复中意外出现的已知配置密钥 |
| `allow_rules` / `ask_rules` / `deny_rules` | `[]` | 通配规则覆写（优先级 `deny > ask > allow`） |
| `allowed_send_targets` / `target_aliases` | `[]` / `{}` | `send_message` 外发白名单与目标别名映射 |
| `compute_guard.enabled` | `false` | 可选：本地自部署算力感知限流开关（云端 API 用户保持 `false` 即可） |
| `compute_guard.router_health_url` / `inference_metrics_url` | `None` | 路由网关健康与推理引擎 Prometheus 探测地址 |
| `compute_guard.gpu_busy_threshold_pct` / `gpu_moderate_threshold_pct` | `65` / `30` | 本机 GPU 忙碌/中度负载阈值（%） |
| `compute_guard.trusted_idle_burst` / `trusted_idle_refill_secs` | `5` / `90` | 信任用户空闲态令牌桶容量与恢复秒数 |
| `compute_guard.trusted_moderate_burst` / `trusted_moderate_refill_secs` | `2` / `180` | 信任用户中度负载态令牌桶容量与恢复秒数 |
| `compute_guard.guest_idle_burst` / `guest_idle_refill_secs` | `2` / `300` | 普通群友空闲态令牌桶容量与恢复秒数 |

## `[browser]` — 控制台共用浏览器（可选）

启用后，`/console` 调试台新增「共用浏览器」面板，通过原生 Rust WebSocket 桥接 Chrome DevTools Protocol（Screencast 实时画面 + 鼠标/滚轮/键盘/中文文本输入），无需安装 noVNC 或额外桌面进程。

| 字段 | 默认值 | 说明 |
|---|---|---|
| `enabled` | `false` | 是否启用控制台共用浏览器面板 |
| `cdp_url` | `"http://127.0.0.1:9222"` | Chrome CDP HTTP 调试端点（仅允许回环或私网 IP，防 SSRF） |
| `quality` | `75` | JPEG 推流画质（`30..=95`） |
| `viewport_width` | `1280` | 默认桌面视口宽度（`320..=2560`） |
| `viewport_height` | `800` | 默认桌面视口高度（`320..=1600`） |
