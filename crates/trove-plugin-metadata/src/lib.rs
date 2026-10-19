//! Pure title extraction shared by provider plugins.

/// Maximum title length in Unicode scalar values, independent of UTF-8 byte width.
pub const MAX_TITLE_CHARS: usize = 240;

/// Collapse whitespace, remove other control characters, and bound a display title.
///
/// Empty titles return `None` so callers can choose a provider-specific fallback.
/// Punctuation, site suffixes and Unicode text are preserved. This is not filename
/// sanitization and must not replace an upstream file's name or stable identity.
pub fn normalize_title(value: &str) -> Option<String> {
    let mut title = String::new();
    let mut length = 0;
    let mut space = false;
    for ch in value.chars() {
        if ch.is_whitespace() {
            space = !title.is_empty();
            continue;
        }
        if ch.is_control() {
            continue;
        }
        if length + usize::from(space) >= MAX_TITLE_CHARS {
            break;
        }
        if space {
            title.push(' ');
            length += 1;
            space = false;
        }
        title.push(ch);
        length += 1;
    }
    (!title.is_empty()).then_some(title)
}

/// Use the first nonempty line of a plain-text body as a bounded title.
pub fn title_from_text(value: &str) -> Option<String> {
    value
        .split(['\n', '\r', '\u{0085}', '\u{2028}', '\u{2029}'])
        .find_map(normalize_title)
}

/// Extract the first nonempty line from an HTML body, decoding entities and
/// treating paragraphs and explicit line breaks as line boundaries.
#[cfg(feature = "html")]
pub fn title_from_html(value: &str) -> Option<String> {
    let html = scraper::Html::parse_fragment(value);
    let mut text = String::new();
    let mut pending = vec![(html.tree.root(), false)];
    while let Some((node, closing)) = pending.pop() {
        match node.value() {
            scraper::Node::Text(value) => text.push_str(value),
            scraper::Node::Element(element)
                if matches!(element.name(), "script" | "style" | "template" | "noscript") => {}
            value => {
                let line_break = value.as_element().is_some_and(|element| {
                    matches!(
                        element.name(),
                        "br" | "p"
                            | "div"
                            | "li"
                            | "blockquote"
                            | "pre"
                            | "h1"
                            | "h2"
                            | "h3"
                            | "h4"
                            | "h5"
                            | "h6"
                            | "tr"
                    )
                });
                if line_break {
                    text.push('\n');
                }
                if !closing {
                    if line_break {
                        pending.push((node, true));
                    }
                    pending.extend(node.children().rev().map(|child| (child, false)));
                }
            }
        }
    }
    title_from_text(&text)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn title_normalizes_whitespace_and_controls_without_stripping_suffixes() {
        assert_eq!(
            normalize_title("\0  春日\t🌸\u{00a0}片段\n - Example | 官方 \u{0007} "),
            Some("春日 🌸 片段 - Example | 官方".into())
        );
        assert_eq!(normalize_title(" \t\r\n\0\u{0007}"), None);
    }

    #[test]
    fn title_bounds_unicode_characters_and_does_not_leave_trailing_space() {
        let title = normalize_title(&"🌸".repeat(MAX_TITLE_CHARS + 1)).unwrap();
        assert_eq!(title, "🌸".repeat(MAX_TITLE_CHARS));
        let prefix = "中".repeat(MAX_TITLE_CHARS - 1);
        assert_eq!(normalize_title(&format!("{prefix} 尾")), Some(prefix));
    }

    #[test]
    fn text_title_uses_first_nonempty_unicode_line() {
        assert_eq!(
            title_from_text("\r\n \0\u{2028}  第一行\t🌸  \u{2029}第二行"),
            Some("第一行 🌸".into())
        );
        assert_eq!(title_from_text("\r\n\u{0085}\u{2028}\u{2029}"), None);
    }

    #[cfg(feature = "html")]
    #[test]
    fn html_title_decodes_entities_preserves_inline_text_and_paragraphs() {
        assert_eq!(
            title_from_html("<p> 春日 <b>🌸</b>&nbsp;&amp; hel<i>lo</i></p><p>第二段</p>"),
            Some("春日 🌸 & hello".into())
        );
        assert_eq!(
            title_from_html("<p><br></p>首行<br>后文"),
            Some("首行".into())
        );
    }

    #[cfg(feature = "html")]
    #[test]
    fn html_title_ignores_noncontent_and_handles_malformed_markup() {
        assert_eq!(
            title_from_html("<script>wrong</script><style>wrong</style><p><b>正文 &amp; 标题"),
            Some("正文 & 标题".into())
        );
        assert_eq!(
            title_from_html("<p>&nbsp;</p><!-- empty --><script>wrong</script>"),
            None
        );
    }
}
