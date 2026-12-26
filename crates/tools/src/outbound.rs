//! 主动跨会话外发工具（`send_message`）：
//! 允许 Agent 在 A2A 对话后、后台任务完成后，或在私聊受主人委托往群聊发话时，
//! 主动向白名单内的目标会话发送文本、Breeze 情绪语音或本地图片。

use crate::registry::ToolHandler;
use async_trait::async_trait;
use cheshire_core::{
    ConfigStore, OutboundDispatchRequest, OutboundDispatcher, ToolCallContext, ToolDefinition,
    ToolOutput, check_outbound_target,
};
use serde_json::{Value, json};
use std::sync::Arc;

pub fn build_outbound_tools(
    config: Arc<ConfigStore>,
    dispatcher: Arc<dyn OutboundDispatcher>,
) -> Vec<Arc<dyn ToolHandler>> {
    vec![Arc::new(SendMessageTool { config, dispatcher })]
}

struct SendMessageTool {
    config: Arc<ConfigStore>,
    dispatcher: Arc<dyn OutboundDispatcher>,
}

#[async_trait]
impl ToolHandler for SendMessageTool {
    fn definition(&self) -> ToolDefinition {
        ToolDefinition {
            name: "send_message".into(),
            description: "仅用于跨会话主动发送（如从后台任务/定时任务向主人私聊或授权群聊发文字、情绪语音、本地音频或图片）。当前会话回复请直接输出正文段落（空行分隔自动拆泡）与 <voice instruct=\"语气\">台词</voice>，不要循环调用本工具。".into(),
            parameters: json!({
                "type": "object",
                "properties": {
                    "target_session": {
                        "type": "string",
                        "description": "目标会话 ID 或配置别名（例如 \"owner\"、\"group_main\"、\"qqbot:c2c:...\"、\"qqbot:group:...\"）"
                    },
                    "text": {
                        "type": "string",
                        "description": "要发送的文本消息（可选）"
                    },
                    "voice_text": {
                        "type": "string",
                        "description": "可选：用 Breeze TTS 合成并发送的语音台词"
                    },
                    "voice_instruct": {
                        "type": "string",
                        "description": "可选：语音语气/情绪指令（配合 voice_text）"
                    },
                    "audio_path": {
                        "type": "string",
                        "description": "可选：直接发送本地已生成的音频文件（如 .wav/.ogg/.mp3/.silk，相对工作区或绝对路径）"
                    },
                    "image_path": {
                        "type": "string",
                        "description": "可选：要发送的本地图片路径（相对工作区或绝对路径）"
                    },
                    "image_caption": {
                        "type": "string",
                        "description": "可选：图片附带文字说明"
                    }
                },
                "required": ["target_session"]
            }),
            has_side_effects: true,
        }
    }

    async fn call(&self, args: Value, _ctx: &ToolCallContext) -> ToolOutput {
        let cfg = self.config.snapshot().await;
        let Some(raw_target) = args
            .get("target_session")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        else {
            return ToolOutput::err("缺少参数 target_session");
        };

        let resolved_target = cfg
            .security
            .target_aliases
            .get(raw_target)
            .cloned()
            .unwrap_or_else(|| raw_target.to_string());

        if let Err(e) = check_outbound_target(&resolved_target, &cfg.security) {
            return ToolOutput::err(e);
        }

        let text = args
            .get("text")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToString::to_string);
        let voice_text = args
            .get("voice_text")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToString::to_string);
        let voice_instruct = args
            .get("voice_instruct")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToString::to_string);
        let audio_path = args
            .get("audio_path")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToString::to_string);
        let image_path = args
            .get("image_path")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToString::to_string);
        let image_caption = args
            .get("image_caption")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToString::to_string);

        if text.is_none() && voice_text.is_none() && audio_path.is_none() && image_path.is_none() {
            return ToolOutput::err("至少需要提供 text、voice_text、audio_path 或 image_path 之一");
        }

        let req = OutboundDispatchRequest {
            target_session: resolved_target.clone(),
            text,
            voice_text,
            voice_instruct,
            audio_path,
            image_path,
            image_caption,
        };
        match self.dispatcher.dispatch_outbound(req).await {
            Ok(detail) => ToolOutput::ok(format!("已主动发送至 {resolved_target}（{detail}）")),
            Err(e) => ToolOutput::err(format!("发送至 {resolved_target} 失败: {e:#}")),
        }
    }
}
