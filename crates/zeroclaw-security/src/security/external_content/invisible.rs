//! Invisible format characters that untrusted content can use to hide text.
//!
//! A model reads characters that a person reviewing the same text never sees: bidi
//! controls reorder what is shown, and the tag block (U+E0000–U+E007F) can spell out a
//! whole ASCII instruction with nothing displayed. They are format characters (`Cf`), so
//! `char::is_control` matches none of them.

/// Whether `c` is an invisible format character that untrusted content should not carry:
/// the soft hyphen, the Arabic letter mark, the Mongolian vowel separator, zero-width
/// characters and directional marks, the line and paragraph separators, bidi embeddings,
/// overrides and isolates, the word joiner and invisible operators, the byte-order mark,
/// the interlinear annotation controls, and the tag block.
pub(super) fn is_invisible_format_char(c: char) -> bool {
    matches!(
        c,
        '\u{00AD}'
            | '\u{061C}'
            | '\u{180E}'
            | '\u{200B}'..='\u{200F}'
            | '\u{2028}'..='\u{202E}'
            | '\u{2060}'..='\u{206F}'
            | '\u{FEFF}'
            | '\u{FFF9}'..='\u{FFFB}'
            | '\u{E0000}'..='\u{E007F}'
    )
}
