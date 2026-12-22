//! 口头权限与信任名单管理工具（`manage_trusted_users`，仅 Owner 可见可用）：
//! - `list`：查看当前 `trusted_user_ids`、已绑定别名，以及近期在群聊/私聊出现过的 QQ 成员目录（`known_users`）
//! - `grant`：将指定 `user_id`（或通过昵称/别名/最近发言者匹配到的成员）加入 `security.trusted_user_ids` 并原子持久化到 TOML
//! - `revoke`：从 `security.trusted_user_ids` 移除权限并原子持久化
//! - `bind_alias`：给某个 `user_id` 绑定人类可读昵称/称呼（便于后续私聊直接指名道姓授/撤权）

use crate::registry::ToolHandler;
use async_trait::async_trait;
use cheshire_core::{
    ConfigStore, SecurityStore, ToolCallContext, ToolDefinition, ToolOutput,
};
use serde_json::{Value, json};
use std::sync::Arc;

pub fn build_admin_tools(
    config: Arc<ConfigStore>,
    security_store: Arc<dyn SecurityStore>,
) -> Vec<Arc<dyn ToolHandler>> {
    vec![Arc::new(ManageTrustedUsersTool {
        config,
        security_store,
    })]
}

struct ManageTrustedUsersTool {
    config: Arc<ConfigStore>,
    security_store: Arc<dyn SecurityStore>,
}

#[async_trait]
impl ToolHandler for ManageTrustedUsersTool {
    fn definition(&self) -> ToolDefinition {
        ToolDefinition {
            name: "manage_trusted_users".into(),
            description: "（仅主人可用）管理信任用户名单（trusted_user_ids）与联系人别名：支持查看近期在群里出现过的成员 ID、给某人授予/撤销信任权限（如宽松画图与文档解析权限），以及绑定昵称便于私聊指名道姓授权。变更自动持久化至配置文件。".into(),
            parameters: json!({
                "type": "object",
                "properties": {
                    "action": {
                        "type": "string",
                        "enum": ["list", "grant", "revoke", "bind_alias"],
                        "description": "操作类型：list=查看当前信任名单与近期可见成员；grant=授予信任权限；revoke=撤销信任权限；bind_alias=给指定用户ID绑定可读昵称"
                    },
                    "user_id": {
                        "type": "string",
                        "description": "目标用户的精确 ID（如 QQ member_openid / user_openid；若已知请直接传）"
                    },
                    "name_or_alias": {
                        "type": "string",
                        "description": "按昵称、别名或近期发言关键字查找目标用户（当主人在私聊指名道姓时使用）"
                    },
                    "alias": {
                        "type": "string",
                        "description": "可选：同时给该用户绑定的人类可读称呼（如：张三 / 表妹 / 小王）"
                    }
                },
                "required": ["action"]
            }),
            has_side_effects: true,
        }
    }

    async fn call(&self, args: Value, ctx: &ToolCallContext) -> ToolOutput {
        if !ctx.is_owner {
            return ToolOutput::err("安全策略拦截：仅主人有权管理信任用户名单（manage_trusted_users）。");
        }
        let Some(action) = args
            .get("action")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        else {
            return ToolOutput::err("缺少参数 action（可选 list / grant / revoke / bind_alias）");
        };

        let explicit_id = args
            .get("user_id")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty());
        let name_query = args
            .get("name_or_alias")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty());
        let alias = args
            .get("alias")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty());

        match action {
            "list" => self.handle_list(name_query).await,
            "grant" => self.handle_grant(explicit_id, name_query, alias).await,
            "revoke" => self.handle_revoke(explicit_id, name_query).await,
            "bind_alias" => self.handle_bind_alias(explicit_id, name_query, alias).await,
            other => ToolOutput::err(format!(
                "不支持的 action={other}，仅支持 list / grant / revoke / bind_alias"
            )),
        }
    }
}

impl ManageTrustedUsersTool {
    async fn handle_list(&self, filter: Option<&str>) -> ToolOutput {
        let cfg = self.config.snapshot().await;
        let mut lines = Vec::new();

        lines.push(format!(
            "【当前信任用户 trusted_user_ids（共 {} 人）】",
            cfg.security.trusted_user_ids.len()
        ));
        if cfg.security.trusted_user_ids.is_empty() {
            lines.push("- （暂无）".into());
        } else {
            for uid in &cfg.security.trusted_user_ids {
                let alias_label = cfg
                    .security
                    .user_aliases
                    .get(uid)
                    .map(|a| format!(" ({a})"))
                    .unwrap_or_default();
                lines.push(format!("- {uid}{alias_label}"));
            }
        }

        if !cfg.security.user_aliases.is_empty() {
            lines.push("\n【已登记别名映射】".into());
            for (uid, al) in &cfg.security.user_aliases {
                lines.push(format!("- {al} -> {uid}"));
            }
        }

        let known = match filter {
            Some(q) => self.security_store.find_known_users(q, 20).await,
            None => self.security_store.list_known_users(20).await,
        };
        match known {
            Ok(users) if !users.is_empty() => {
                lines.push(format!("\n【近期出现过的成员记录（共 {} 条）】", users.len()));
                for u in users {
                    let is_owner = cfg.security.owner_ids.iter().any(|o| o == &u.user_id);
                    let is_trusted = cfg.security.trusted_user_ids.iter().any(|t| t == &u.user_id);
                    let role = if is_owner {
                        "Owner"
                    } else if is_trusted {
                        "TrustedUser"
                    } else {
                        "Guest"
                    };
                    let al = u
                        .alias
                        .as_deref()
                        .or_else(|| cfg.security.user_aliases.get(&u.user_id).map(String::as_str))
                        .unwrap_or("-");
                    let obs = u.observed_name.as_deref().unwrap_or("-");
                    let grp = u.last_group_id.as_deref().unwrap_or("-");
                    let snip = u.last_snippet.as_deref().unwrap_or("");
                    lines.push(format!(
                        "- id={} | 角色={} | 别名={} | 昵称={} | 最近群={} | 最近发言=\"{}\"",
                        u.user_id, role, al, obs, grp, snip
                    ));
                }
            }
            Ok(_) => {
                lines.push("\n【近期出现过的成员记录】暂无匹配记录。".into());
            }
            Err(e) => {
                lines.push(format!("\n读取成员目录失败: {e:#}"));
            }
        }

        ToolOutput::ok(lines.join("\n"))
    }

    async fn resolve_target_user_id(
        &self,
        explicit_id: Option<&str>,
        name_query: Option<&str>,
    ) -> Result<(String, Option<String>), String> {
        if let Some(uid) = explicit_id {
            let cfg = self.config.snapshot().await;
            let existing_alias = cfg.security.user_aliases.get(uid).cloned();
            return Ok((uid.to_string(), existing_alias));
        }
        let Some(q) = name_query else {
            return Err("请提供精确 user_id 或 name_or_alias（可先调用 action=\"list\" 查看近期成员记录）".into());
        };
        let q_lower = q.to_ascii_lowercase();
        let cfg = self.config.snapshot().await;

        // 1. 先匹配已绑定的别名映射
        let alias_hits: Vec<(String, String)> = cfg
            .security
            .user_aliases
            .iter()
            .filter(|(_, al)| al.to_ascii_lowercase() == q_lower || al.to_ascii_lowercase().contains(&q_lower))
            .map(|(uid, al)| (uid.clone(), al.clone()))
            .collect();
        if alias_hits.len() == 1 {
            return Ok((alias_hits[0].0.clone(), Some(alias_hits[0].1.clone())));
        }
        if alias_hits.len() > 1 {
            let list: Vec<String> = alias_hits
                .iter()
                .map(|(u, a)| format!("{a}({u})"))
                .collect();
            return Err(format!(
                "匹配到多个别名候选：{}，请明确指定要操作的 user_id 或完整称呼。",
                list.join("、")
            ));
        }

        // 2. 再从 SQLite known_users 按昵称/别名/ID/最近发言检索
        let found = self
            .security_store
            .find_known_users(q, 10)
            .await
            .map_err(|e| format!("检索成员目录失败: {e:#}"))?;
        if found.len() == 1 {
            let u = &found[0];
            let label = u.alias.clone().or_else(|| u.observed_name.clone());
            return Ok((u.user_id.clone(), label));
        }
        if found.is_empty() {
            return Err(format!(
                "未在已知成员或别名目录中找到「{q}」。请让对方先在群里发一句话，或在群里 @我 时顺带 @对方 一下，记下对方 ID 后我就能立刻授权啦。"
            ));
        }
        let cands: Vec<String> = found
            .iter()
            .map(|u| {
                format!(
                    "{} (别名={}, 昵称={}, 最近发言={})",
                    u.user_id,
                    u.alias.as_deref().unwrap_or("-"),
                    u.observed_name.as_deref().unwrap_or("-"),
                    u.last_snippet.as_deref().unwrap_or("")
                )
            })
            .collect();
        Err(format!(
            "找到多个匹配「{q}」的成员候选，请向主人确认具体是哪一位后再用精确 user_id 操作：\n- {}",
            cands.join("\n- ")
        ))
    }

    async fn handle_grant(
        &self,
        explicit_id: Option<&str>,
        name_query: Option<&str>,
        alias: Option<&str>,
    ) -> ToolOutput {
        let (uid, resolved_alias) = match self.resolve_target_user_id(explicit_id, name_query).await {
            Ok(v) => v,
            Err(e) => return ToolOutput::err(e),
        };
        let final_alias = alias
            .map(ToString::to_string)
            .or(resolved_alias)
            .or_else(|| name_query.filter(|q| *q != uid).map(ToString::to_string));

        let uid_c = uid.clone();
        let alias_c = final_alias.clone();
        let res = self
            .config
            .update_and_persist(move |cfg| {
                if !cfg.security.trusted_user_ids.iter().any(|x| x == &uid_c) {
                    cfg.security.trusted_user_ids.push(uid_c.clone());
                }
                if let Some(ref al) = alias_c {
                    cfg.security.user_aliases.insert(uid_c.clone(), al.clone());
                }
            })
            .await;

        match res {
            Ok(_) => {
                if let Some(ref al) = final_alias {
                    let _ = self.security_store.set_known_user_alias(&uid, al).await;
                }
                let al_note = final_alias
                    .as_deref()
                    .map(|a| format!("（已绑定称呼：{a}）"))
                    .unwrap_or_default();
                ToolOutput::ok(format!(
                    "已将用户 {uid}{al_note} 加入 trusted_user_ids 并持久化生效！现在 ta 在群里享有熟人级宽松画图（算力空闲时）与 inbox 文档解析权限。"
                ))
            }
            Err(e) => ToolOutput::err(format!("保存配置失败: {e:#}")),
        }
    }

    async fn handle_revoke(
        &self,
        explicit_id: Option<&str>,
        name_query: Option<&str>,
    ) -> ToolOutput {
        let (uid, resolved_alias) = match self.resolve_target_user_id(explicit_id, name_query).await {
            Ok(v) => v,
            Err(e) => return ToolOutput::err(e),
        };
        let uid_c = uid.clone();
        let mut existed = false;
        let res = self
            .config
            .update_and_persist(|cfg| {
                let before = cfg.security.trusted_user_ids.len();
                cfg.security.trusted_user_ids.retain(|x| x != &uid_c);
                existed = cfg.security.trusted_user_ids.len() < before;
            })
            .await;

        match res {
            Ok(_) => {
                let al = resolved_alias
                    .as_deref()
                    .map(|a| format!(" ({a})"))
                    .unwrap_or_default();
                if existed {
                    ToolOutput::ok(format!(
                        "已从 trusted_user_ids 移除用户 {uid}{al} 并持久化生效。"
                    ))
                } else {
                    ToolOutput::ok(format!("用户 {uid}{al} 当前原本就不在 trusted_user_ids 名单中。"))
                }
            }
            Err(e) => ToolOutput::err(format!("保存配置失败: {e:#}")),
        }
    }

    async fn handle_bind_alias(
        &self,
        explicit_id: Option<&str>,
        name_query: Option<&str>,
        alias: Option<&str>,
    ) -> ToolOutput {
        let Some(new_alias) = alias else {
            return ToolOutput::err("bind_alias 操作需要提供参数 alias（可读称呼）");
        };
        let (uid, _) = match self.resolve_target_user_id(explicit_id, name_query).await {
            Ok(v) => v,
            Err(e) => return ToolOutput::err(e),
        };
        let uid_c = uid.clone();
        let al_c = new_alias.to_string();
        match self
            .config
            .update_and_persist(move |cfg| {
                cfg.security.user_aliases.insert(uid_c, al_c);
            })
            .await
        {
            Ok(_) => {
                let _ = self.security_store.set_known_user_alias(&uid, new_alias).await;
                ToolOutput::ok(format!(
                    "已将称呼「{new_alias}」绑定到用户 ID {uid}（以后在私聊直接提「{new_alias}」就能授权/撤权啦）。"
                ))
            }
            Err(e) => ToolOutput::err(format!("绑定别名持久化失败: {e:#}")),
        }
    }
}
