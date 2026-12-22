//! 内置全功能 Web 调试与运维控制台（v0.5.0，对齐 Cheshire Hub Fusion 柔光液态玻璃风格）：
//! - 总览与遥测：RSS、512K KV 前缀命中与 SHA-256、三段式召回漏斗、跨主机算力实时状态、Hook 快照、感知池与后台任务
//! - 对话与会话：多图直通 Qwen4、流式思考、气泡/语音/表情包回显、历史会话旁观与 LLM 摘要压缩、角色身份模拟
//! - 权限与审批：三档精准审批（仅本次 / 本会话同类 / 永久写入规则）、会话临时放行撤销、信任用户与群成员目录、策略规则与安全审计
//! - 定时与心跳：SQLite 持久化提醒新建与管理、静态 [[cron]] 可视化 CRUD、静音心跳与做梦热调
//! - 记忆与文档：SQLite 记忆检索与精准删除、向量化进度、人格/记忆/日记 Markdown 在线安全编辑器
//! - 工具与技能：全部工具风险分级矩阵与一键热启停、SKILL.md 渐进加载技能浏览
//! - 全量热配置：覆盖 companion / agent / llm / multimodal / memory / web / channels.qqbot / a2a 全分区原子热保存。

pub const CONSOLE_HTML: &str = include_str!("../assets/console.html");
