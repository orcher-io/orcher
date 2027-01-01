//! Text as Postgres can keep it.
//!
//! Postgres keeps no NUL character in `text` or `jsonb`: a value with one is
//! refused, whatever else it holds. Text a worker reports to be read (a
//! failure's message, say) may carry one, taken from whatever the workflow
//! was given, so [`text`] replaces each NUL with U+FFFD, the replacement
//! character. Data is never changed: [`json_holds_nul`] tells of a payload
//! that could not be kept as it is, for it to be refused instead.

use serde_json::Value;
use std::borrow::Cow;

/// `text` as Postgres can keep it: borrowed as it is when it holds no NUL.
pub fn text(text: &str) -> Cow<'_, str> {
    if text.contains('\0') {
        Cow::Owned(text.replace('\0', "\u{FFFD}"))
    } else {
        Cow::Borrowed(text)
    }
}

/// Whether a string in `value`, or a key, holds a NUL.
pub fn holds_nul(value: &Value) -> bool {
    match value {
        Value::String(s) => s.contains('\0'),
        Value::Array(items) => items.iter().any(holds_nul),
        Value::Object(map) => map
            .iter()
            .any(|(key, value)| key.contains('\0') || holds_nul(value)),
        Value::Null | Value::Bool(_) | Value::Number(_) => false,
    }
}

/// Whether `payload`, read as JSON as the engine reads it to keep it, holds a
/// NUL that `jsonb` would refuse. A payload that is not JSON is kept as bytes.
pub fn json_holds_nul(payload: &[u8]) -> bool {
    // A NUL in a JSON string is always written `\u0000`; most payloads have
    // none, and are not parsed.
    const ESCAPED: &[u8] = b"\\u0000";
    payload.windows(ESCAPED.len()).any(|w| w == ESCAPED)
        && serde_json::from_slice::<Value>(payload).is_ok_and(|value| holds_nul(&value))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn text_without_nul_is_borrowed_and_with_it_replaced() {
        assert!(matches!(text("plain"), Cow::Borrowed("plain")));
        assert_eq!(text("a\0b\0"), "a\u{FFFD}b\u{FFFD}");
    }

    #[test]
    fn a_payload_holding_a_nul_as_json_is_told_apart() {
        assert!(json_holds_nul(br#"{"x":"a\u0000b"}"#));
        assert!(json_holds_nul(br#"{"k\u0000":1}"#));
        // An escaped backslash before it: text, not a NUL.
        assert!(!json_holds_nul(br#"{"x":"a\\u0000b"}"#));
        // Not JSON: kept as bytes.
        assert!(!json_holds_nul(b"a\0b\\u0000"));
        assert!(!json_holds_nul(br#"{"x":1}"#));
    }
}
