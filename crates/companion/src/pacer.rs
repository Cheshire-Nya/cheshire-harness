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
    pub images: Vec<ImageSegment>,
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

/// 解析 `<voice>` 与 `<image>` 富媒体标签，并将剩余文字按自然段落/短句切分为气泡。
/// 若正文包含代码块（```），保留代码块完整不撕裂；若回复 `[SILENT]` 则静默抑制。
pub fn parse_reply_and_split(raw: &str, cfg: &CompanionSection) -> ParsedReply {
    let mut voices = Vec::new();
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

    // 提取 <image path="..."/> 与 <image>path</image>
    let re_img = image_self_closing_regex();
    for caps in re_img.captures_iter(&after_voice) {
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
    let after_img1 = re_img.replace_all(&after_voice, "").to_string();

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

    let is_silent = cleaned.eq_ignore_ascii_case("[SILENT]")
        || cleaned.eq_ignore_ascii_case("NO_REPLY")
        || cleaned.eq_ignore_ascii_case("HEARTBEAT_OK");
    if cleaned.is_empty() || is_silent {
        return ParsedReply {
            bubbles: Vec::new(),
            voices: if is_silent { Vec::new() } else { voices },
            images: if is_silent { Vec::new() } else { images },
        };
    }

    if !cfg.bubble_split || cleaned.contains("```") || cfg.bubble_max_count <= 1 {
        return ParsedReply {
            bubbles: vec![cleaned],
            voices,
            images,
        };
    }

    let raw_parts: Vec<String> = cleaned
        .split("\n\n")
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToString::to_string)
        .collect();

    let mut bubbles = if raw_parts.len() > 1 {
        raw_parts
    } else {
        let lines: Vec<String> = cleaned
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
            vec![cleaned]
        }
    };

    let max_n = cfg.bubble_max_count.max(1);
    if bubbles.len() > max_n {
        let tail = bubbles.split_off(max_n - 1).join("\n");
        bubbles.push(tail);
    }

    ParsedReply {
        bubbles,
        voices,
        images,
    }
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
    }
}
