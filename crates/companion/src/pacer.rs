//! 自然短气泡切分、`<voice instruct="...">` 情绪语音标签与 `<image path="..."/>` 富媒体图片/表情包标签解析器。

use cheshire_core::config::CompanionSection;
use regex::Regex;
use std::sync::OnceLock;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VoiceSegment {
    pub text: String,
    pub instruct: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ImageSegment {
    pub path: String,
    pub caption: Option<String>,
}

#[derive(Debug, Clone)]
pub struct ParsedReply {
    pub bubbles: Vec<String>,
    pub voices: Vec<VoiceSegment>,
    pub audio_files: Vec<String>,
    pub images: Vec<ImageSegment>,
    /// 是否命中严格静默判定（用于跳过发送、心跳回滚历史与跳过记忆提炼）
    pub is_silent: bool,
}

const SILENT_TOKENS: [&str; 3] = ["[SILENT]", "NO_REPLY", "HEARTBEAT_OK"];

/// 判断单行（去除首尾空白后）是否为孤立的裸静默令牌
pub fn is_standalone_silent_token(line: &str) -> bool {
    let t = line.trim();
    SILENT_TOKENS.iter().any(|tok| t.eq_ignore_ascii_case(tok))
}

/// 判断文本是否完全由成对闭合的中/英文括号内心独白组成（括号外不允许出现任何非空白字符）
pub fn is_pure_parenthetical(text: &str) -> bool {
    let trimmed = text.trim();
    if trimmed.is_empty() {
        return false;
    }
    let mut stack: Vec<char> = Vec::new();
    let mut saw_group = false;
    for ch in trimmed.chars() {
        if stack.is_empty() {
            if ch.is_whitespace() {
                continue;
            }
            match ch {
                '（' => {
                    stack.push('）');
                    saw_group = true;
                }
                '(' => {
                    stack.push(')');
                    saw_group = true;
                }
                _ => return false,
            }
        } else {
            match ch {
                '（' => stack.push('）'),
                '(' => stack.push('('),
                '）' | ')' => {
                    if stack.last().copied() == Some(ch) {
                        stack.pop();
                    } else if ch == ')' && stack.last().copied() == Some('(') {
                        stack.pop();
                    } else {
                        return false;
                    }
                }
                _ => {}
            }
        }
    }
    saw_group && stack.is_empty()
}

fn strip_leading_silent_token(s: &str) -> Option<&str> {
    let trimmed = s.trim_start();
    for tok in SILENT_TOKENS {
        if trimmed.len() >= tok.len()
            && trimmed.is_char_boundary(tok.len())
            && trimmed[..tok.len()].eq_ignore_ascii_case(tok)
        {
            let rest = &trimmed[tok.len()..];
            if rest.is_empty()
                || rest.starts_with(|c: char| c.is_whitespace() || c == '（' || c == '(')
            {
                return Some(rest);
            }
        }
    }
    None
}

fn strip_trailing_silent_token(s: &str) -> Option<&str> {
    let trimmed = s.trim_end();
    for tok in SILENT_TOKENS {
        let start = trimmed.len().checked_sub(tok.len())?;
        if trimmed.is_char_boundary(start) && trimmed[start..].eq_ignore_ascii_case(tok) {
            let prefix = &trimmed[..start];
            if prefix.is_empty()
                || prefix.ends_with(|c: char| c.is_whitespace() || c == '）' || c == ')')
            {
                return Some(prefix);
            }
        }
    }
    None
}

/// 剥除正文末尾连续的独立静默令牌行（保留前文原有的 `\n\n` 段落结构）
fn strip_trailing_silent_lines(text: &str) -> (String, bool) {
    let mut lines: Vec<&str> = text.lines().collect();
    let mut stripped_any = false;
    while let Some(&last) = lines.last() {
        if last.trim().is_empty() {
            lines.pop();
            continue;
        }
        if is_standalone_silent_token(last) {
            lines.pop();
            stripped_any = true;
        } else {
            break;
        }
    }
    if stripped_any {
        (lines.join("\n").trim().to_string(), true)
    } else {
        (text.to_string(), false)
    }
}

fn voice_regex() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(r#"(?s)<voice(?:\s+instruct\s*=\s*["']([^"']*)["'])?\s*>(.*?)</voice>"#)
            .expect("valid voice regex")
    })
}

fn image_self_closing_regex() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(r#"(?s)<image\s+path\s*=\s*["']([^"']+)["'](?:\s+caption\s*=\s*["']([^"']*)["'])?\s*/?>"#)
            .expect("valid image regex")
    })
}

fn image_pair_regex() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(r#"(?s)<image>(.*?)</image>"#).expect("valid image pair regex")
    })
}

fn audio_attr_regex() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(
            r#"(?is)<(?:audio\s+(?:path|src)|span\s+audio)\s*=\s*["']([^"']+)["'](?:\s*/>|\s*>.*?</(?:audio|span)>)"#,
        )
        .expect("valid audio attr regex")
    })
}

fn audio_pair_regex() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(r#"(?is)<audio>(.*?)</audio>"#).expect("valid audio pair regex")
    })
}

/// 解析 `<voice>`、`<audio>` / `<span audio="...">` 与 `<image>` 富媒体标签，并将剩余文字按自然段落/短句切分为气泡。
/// 若正文包含代码块（```），保留代码块完整不撕裂；采用严格零误杀规则判定静默令牌。
pub fn parse_reply_and_split(raw: &str, cfg: &CompanionSection) -> ParsedReply {
    parse_reply_and_split_with_mode(raw, cfg, false)
}

/// 带场景模式的回复解析器：`is_heartbeat = true` 时，首行孤立静默令牌后的说明文字也判定为静默。
pub fn parse_reply_and_split_with_mode(
    raw: &str,
    cfg: &CompanionSection,
    is_heartbeat: bool,
) -> ParsedReply {
    let mut voices = Vec::new();
    let mut audio_files = Vec::new();
    let mut images = Vec::new();

    let after_voice = if cfg.tts_auto_tagged {
        let re = voice_regex();
        for caps in re.captures_iter(raw) {
            let instruct = caps
                .get(1)
                .map(|m| m.as_str().trim().to_string())
                .filter(|s| !s.is_empty());
            let spoken = caps
                .get(2)
                .map(|m| m.as_str().trim().to_string())
                .unwrap_or_default();
            if !spoken.is_empty() {
                voices.push(VoiceSegment {
                    text: spoken,
                    instruct,
                });
            }
        }
        re.replace_all(raw, "").to_string()
    } else {
        raw.to_string()
    };

    // 提取 <audio path/src="..."/> / <span audio="..."></span> 与 <audio>path</audio>，防止裸标签泄露给用户
    let re_aud1 = audio_attr_regex();
    for caps in re_aud1.captures_iter(&after_voice) {
        let path = caps
            .get(1)
            .map(|m| m.as_str().trim().to_string())
            .unwrap_or_default();
        if !path.is_empty() {
            audio_files.push(path);
        }
    }
    let after_aud1 = re_aud1.replace_all(&after_voice, "").to_string();

    let re_aud2 = audio_pair_regex();
    for caps in re_aud2.captures_iter(&after_aud1) {
        let path = caps
            .get(1)
            .map(|m| m.as_str().trim().to_string())
            .unwrap_or_default();
        if !path.is_empty() {
            audio_files.push(path);
        }
    }
    let after_aud = re_aud2.replace_all(&after_aud1, "").to_string();

    // 提取 <image path="..."/> 与 <image>path</image>
    let re_img = image_self_closing_regex();
    for caps in re_img.captures_iter(&after_aud) {
        let path = caps
            .get(1)
            .map(|m| m.as_str().trim().to_string())
            .unwrap_or_default();
        let caption = caps
            .get(2)
            .map(|m| m.as_str().trim().to_string())
            .filter(|s| !s.is_empty());
        if !path.is_empty() {
            images.push(ImageSegment { path, caption });
        }
    }
    let after_img1 = re_img.replace_all(&after_aud, "").to_string();

    let re_img2 = image_pair_regex();
    for caps in re_img2.captures_iter(&after_img1) {
        let path = caps
            .get(1)
            .map(|m| m.as_str().trim().to_string())
            .unwrap_or_default();
        if !path.is_empty() {
            images.push(ImageSegment { path, caption: None });
        }
    }
    let cleaned = re_img2.replace_all(&after_img1, "").trim().to_string();

    if cleaned.is_empty() {
        return ParsedReply {
            bubbles: Vec::new(),
            voices,
            audio_files,
            images,
            is_silent: false,
        };
    }

    let silent_reply = || ParsedReply {
        bubbles: Vec::new(),
        voices: Vec::new(),
        audio_files: Vec::new(),
        images: Vec::new(),
        is_silent: true,
    };

    // 1. 整段仅为孤立静默令牌
    if is_standalone_silent_token(&cleaned) {
        return silent_reply();
    }

    // 2. 行内前缀令牌 + 纯闭合括号独白（如 `[SILENT]（算了）`、`NO_REPLY （心里话）`）
    if let Some(rest) = strip_leading_silent_token(&cleaned)
        && is_pure_parenthetical(rest)
    {
        return silent_reply();
    }

    // 3. 纯闭合括号独白 + 行内后缀令牌（如 `（心里话）NO_REPLY`）
    if let Some(prefix) = strip_trailing_silent_token(&cleaned)
        && is_pure_parenthetical(prefix)
    {
        return silent_reply();
    }

    // 4. 多行结构判定（严守零误杀：括号外的正常正文绝不被吞）
    let mut effective_text = cleaned.clone();
    let non_empty_lines: Vec<&str> = cleaned
        .lines()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .collect();
    if !non_empty_lines.is_empty() && is_standalone_silent_token(non_empty_lines[0]) {
        let rest = non_empty_lines[1..].join("\n");
        if rest.trim().is_empty() || is_pure_parenthetical(&rest) || is_heartbeat {
            return silent_reply();
        }
    } else {
        let (stripped, had_trailing_token) = strip_trailing_silent_lines(&cleaned);
        if had_trailing_token {
            if stripped.is_empty() || is_pure_parenthetical(&stripped) {
                return silent_reply();
            }
            // 普通正文末尾不小心粘带了 `NO_REPLY`，仅剥除尾行令牌并正常发出正文
            effective_text = stripped;
        }
    }

    if !cfg.bubble_split || effective_text.contains("```") || cfg.bubble_max_count == 1 {
        return ParsedReply {
            bubbles: vec![effective_text],
            voices,
            audio_files,
            images,
            is_silent: false,
        };
    }

    let raw_parts: Vec<String> = effective_text
        .split("\n\n")
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToString::to_string)
        .collect();

    let mut bubbles = if raw_parts.len() > 1 {
        raw_parts
    } else {
        let lines: Vec<String> = effective_text
            .lines()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToString::to_string)
            .collect();
        let looks_like_list = lines
            .iter()
            .filter(|l| l.starts_with("- ") || l.starts_with("* ") || l.starts_with("1."))
            .count()
            >= 2;
        if lines.len() > 1 && !looks_like_list {
            lines
        } else {
            vec![effective_text]
        }
    };

    const HARD_BUBBLE_SAFETY_CAP: usize = 24;
    let max_n = if cfg.bubble_max_count == 0 {
        HARD_BUBBLE_SAFETY_CAP
    } else {
        cfg.bubble_max_count
    };
    if bubbles.len() > max_n {
        let tail = bubbles.split_off(max_n - 1).join("\n");
        bubbles.push(tail);
    }

    ParsedReply {
        bubbles,
        voices,
        audio_files,
        images,
        is_silent: false,
    }
}

/// 根据已流式发出的气泡原文列表，精确剔除 `bubbles` 前缀中已发出的段落。
/// 相比按数量 `skip(n)`，当多步工具调用后最终回复不再包含首步过渡文本时，绝不会误吞新回复的前几条气泡。
pub fn remaining_bubbles_after_stream(
    bubbles: &[String],
    streamed_texts: &[String],
) -> Vec<String> {
    if streamed_texts.is_empty() {
        return bubbles.to_vec();
    }
    // 有序子序列去重：按顺序消耗已成功流式发出的气泡。
    // 即使某条早期气泡超时失败但后续气泡已发出，也不会把已发过的气泡全部重复重发；
    // 若多步工具调用后最终回复与旧过渡句完全无关，则不会误吞任何新气泡。
    let mut out = Vec::with_capacity(bubbles.len());
    let mut s_idx = 0usize;
    for b in bubbles {
        let bt = b.trim();
        if let Some(rel) = streamed_texts[s_idx..].iter().position(|s| s.trim() == bt) {
            s_idx += rel + 1;
            continue;
        }
        out.push(b.clone());
    }
    out
}

/// 根据下一条气泡字数计算自然打字节拍延迟（毫秒）
pub fn compute_bubble_delay_ms(bubble: &str, cfg: &CompanionSection) -> u64 {
    let min_ms = cfg.bubble_min_delay_ms;
    let max_ms = cfg.bubble_max_delay_ms.max(min_ms);
    let chars = bubble.chars().count() as u64;
    (min_ms + chars * 18).clamp(min_ms, max_ms)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn extracts_voice_and_image_tags_and_splits_bubbles() {
        let cfg = CompanionSection::default();
        let raw = "哼，才不是特意等你的。\n\n刚画好一张图给你看！<image path=\"outputs/cat.png\" caption=\"小猫\"/>\n<voice instruct=\"低沉耳语\">不许再熬夜了哦</voice>";
        let parsed = parse_reply_and_split(raw, &cfg);
        assert_eq!(parsed.bubbles.len(), 2);
        assert_eq!(parsed.images.len(), 1);
        assert_eq!(parsed.images[0].path, "outputs/cat.png");
        assert_eq!(parsed.images[0].caption.as_deref(), Some("小猫"));
        assert_eq!(parsed.voices.len(), 1);
        assert_eq!(parsed.voices[0].text, "不许再熬夜了哦");
    }

    #[test]
    fn preserves_fenced_code_blocks_in_single_bubble() {
        let cfg = CompanionSection::default();
        let raw = "给你代码：\n\n```rust\nfn main() {}\n```\n\n拿去用吧。";
        let parsed = parse_reply_and_split(raw, &cfg);
        assert_eq!(parsed.bubbles.len(), 1);
        assert!(!parsed.is_silent);
    }

    #[test]
    fn strict_silent_matching_never_swallows_real_replies() {
        let cfg = CompanionSection::default();

        // 应判静默的典型情况
        for s in [
            "[SILENT]",
            "NO_REPLY",
            "heartbeat_ok",
            "[SILENT]\n\n（才过去半小时，先不打扰啦）",
            "（本轮工具被拦截了，先记进度）\n\nNO_REPLY",
            "[SILENT]（先不打扰）",
            "（再等一会儿）NO_REPLY",
            "（第一段独白）\n\n（第二段独白（嵌套说明））\n\n[SILENT]",
        ] {
            let p = parse_reply_and_split(s, &cfg);
            assert!(p.is_silent, "expected silent for: {s:?}");
            assert!(p.bubbles.is_empty());
        }

        // 普通对话绝不能误杀
        let discuss = parse_reply_and_split("诶，[SILENT] 确实有 bug", &cfg);
        assert!(!discuss.is_silent);
        assert_eq!(discuss.bubbles, vec!["诶，[SILENT] 确实有 bug"]);

        let backtick = parse_reply_and_split("`[SILENT]` 在新版本里修好了", &cfg);
        assert!(!backtick.is_silent);
        assert_eq!(backtick.bubbles, vec!["`[SILENT]` 在新版本里修好了"]);

        let action = parse_reply_and_split("（轻轻抱住你）\n\n早安呀", &cfg);
        assert!(!action.is_silent);
        assert_eq!(action.bubbles, vec!["（轻轻抱住你）", "早安呀"]);

        let inline_action = parse_reply_and_split("（小声）早安呀（笑）", &cfg);
        assert!(!inline_action.is_silent);
        assert_eq!(inline_action.bubbles, vec!["（小声）早安呀（笑）"]);

        let explain = parse_reply_and_split("[SILENT]\n我解释一下这个词的意思", &cfg);
        assert!(!explain.is_silent);
        assert_eq!(explain.bubbles.len(), 2);

        // 普通对话末尾粘带 NO_REPLY：仅剥除尾行令牌，保留正文
        let trailing = parse_reply_and_split("整理好啦～\n\nNO_REPLY", &cfg);
        assert!(!trailing.is_silent);
        assert_eq!(trailing.bubbles, vec!["整理好啦～"]);

        let trailing_multi = parse_reply_and_split("第一条\n\n第二条\nNO_REPLY", &cfg);
        assert!(!trailing_multi.is_silent);
        assert_eq!(trailing_multi.bubbles, vec!["第一条", "第二条"]);

        // 心跳模式下：首行孤立令牌后的非括号说明也判静默
        let hb_silent = parse_reply_and_split_with_mode("[SILENT]\n现在太晚了先不打扰", &cfg, true);
        assert!(hb_silent.is_silent);
        assert!(hb_silent.bubbles.is_empty());

        // 心跳模式下：正常无令牌的问候照常发送
        let hb_speak = parse_reply_and_split_with_mode("突然想到你了，晚饭吃了吗？", &cfg, true);
        assert!(!hb_speak.is_silent);
        assert_eq!(hb_speak.bubbles, vec!["突然想到你了，晚饭吃了吗？"]);
    }

    #[test]
    fn extracts_audio_and_span_audio_tags_without_leaking_html() {
        let cfg = CompanionSection::default();

        let only_span = parse_reply_and_split(r#"<span audio="outputs/tts/demo.wav"></span>"#, &cfg);
        assert!(!only_span.is_silent);
        assert!(only_span.bubbles.is_empty());
        assert_eq!(only_span.audio_files, vec!["outputs/tts/demo.wav"]);

        let mixed = parse_reply_and_split(
            "晚安啦～\n\n<audio src=\"outputs/tts/a.wav\"/>\n<audio>outputs/tts/b.ogg</audio>\n<span audio='outputs/tts/c.mp3'>备注</span>",
            &cfg,
        );
        assert_eq!(mixed.bubbles, vec!["晚安啦～"]);
        assert_eq!(
            mixed.audio_files,
            vec!["outputs/tts/a.wav", "outputs/tts/c.mp3", "outputs/tts/b.ogg"]
        );
    }

    #[test]
    fn bubble_max_count_zero_splits_all_without_tail_merge() {
        let mut cfg = CompanionSection::default();
        cfg.bubble_max_count = 0;
        let raw = "哈？\n\n（耳朵红）\n\n……你还真说得出口\n\n行吧\n\n等着\n\n来了\n\n看吧\n\n满意了没";
        let parsed = parse_reply_and_split(raw, &cfg);
        assert_eq!(parsed.bubbles.len(), 8);
        assert_eq!(parsed.bubbles[7], "满意了没");

        // bubble_max_count = 1 显式关闭拆分
        cfg.bubble_max_count = 1;
        let single = parse_reply_and_split(raw, &cfg);
        assert_eq!(single.bubbles.len(), 1);

        // bubble_max_count = 4 保留既有上限合并语义
        cfg.bubble_max_count = 4;
        let capped = parse_reply_and_split(raw, &cfg);
        assert_eq!(capped.bubbles.len(), 4);
        assert!(capped.bubbles[3].contains("满意了没"));
    }

    #[test]
    fn remaining_bubbles_after_stream_never_swallows_post_tool_replies() {
        // 单步或已合并的多步：精确跳过前缀已流式发出的 3 条
        let all: Vec<String> = ["哈？", "（耳朵红）", "等着", "来了", "看吧"]
            .into_iter()
            .map(String::from)
            .collect();
        let streamed: Vec<String> = ["哈？", "（耳朵红）", "等着"]
            .into_iter()
            .map(String::from)
            .collect();
        assert_eq!(
            remaining_bubbles_after_stream(&all, &streamed),
            vec!["来了".to_string(), "看吧".to_string()]
        );

        // 多步工具调用且未合并首步过渡文本：绝不能按数量 skip 吞掉新回复
        let post_tool: Vec<String> = ["查到了", "今天下雨", "记得带伞"]
            .into_iter()
            .map(String::from)
            .collect();
        let pre_tool_streamed: Vec<String> = ["嗯", "我查一下"]
            .into_iter()
            .map(String::from)
            .collect();
        assert_eq!(
            remaining_bubbles_after_stream(&post_tool, &pre_tool_streamed),
            post_tool
        );

        // 首句发送超时失败但第 2/3 句已成功发出：只补发未成功的第 1 句与第 4 句，绝不重复重发第 2/3 句
        let four: Vec<String> = ["第一句", "第二句", "第三句", "第四句"]
            .into_iter()
            .map(String::from)
            .collect();
        let sent_23: Vec<String> = ["第二句", "第三句"]
            .into_iter()
            .map(String::from)
            .collect();
        assert_eq!(
            remaining_bubbles_after_stream(&four, &sent_23),
            vec!["第一句".to_string(), "第四句".to_string()]
        );
    }
}
