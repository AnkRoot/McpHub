pub(crate) fn truncate_chars(value: &str, max_chars: usize) -> String {
    let Some((cut_at, _)) = value.char_indices().nth(max_chars) else {
        return value.to_string();
    };
    let mut truncated = value[..cut_at].to_string();
    truncated.push('…');
    truncated
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn truncate_chars_preserves_short_or_exact_length_input() {
        assert_eq!(truncate_chars("abc", 3), "abc");
        assert_eq!(truncate_chars("", 0), "");
    }

    #[test]
    fn truncate_chars_truncates_on_character_boundary() {
        assert_eq!(truncate_chars("abcdef", 3), "abc…");
        assert_eq!(truncate_chars("你好世界", 2), "你好…");
    }

    #[test]
    fn truncate_chars_supports_zero_character_limit() {
        assert_eq!(truncate_chars("abc", 0), "…");
    }
}
