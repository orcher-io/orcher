//! Text as Postgres can keep it.
//!
//! Postgres keeps no NUL character in `text` or `jsonb`: a value with one is
//! refused, whatever else it holds. Text from workers and callers may carry
//! one (a handler that echoes its input, say), so what is stored has each
//! NUL replaced with U+FFFD, the replacement character, first. Nothing else
//! changes.

use serde_json::Value;
use std::borrow::Cow;

/// What stands in for a NUL.
pub const REPLACEMENT: char = '\u{FFFD}';

/// `text` as Postgres can keep it: borrowed as it is when it holds no NUL.
pub fn text(text: &str) -> Cow<'_, str> {
    if text.contains('\0') {
        Cow::Owned(text.replace('\0', "\u{FFFD}"))
    } else {
        Cow::Borrowed(text)
    }
}

/// `value` as Postgres can keep it in `jsonb`, keys included: borrowed as it
/// is when no string in it holds a NUL.
pub fn json(value: &Value) -> Cow<'_, Value> {
    if holds_nul(value) {
        let mut owned = value.clone();
        replace_nul(&mut owned);
        Cow::Owned(owned)
    } else {
        Cow::Borrowed(value)
    }
}

fn holds_nul(value: &Value) -> bool {
    match value {
        Value::String(s) => s.contains('\0'),
        Value::Array(items) => items.iter().any(holds_nul),
        Value::Object(map) => map
            .iter()
            .any(|(key, value)| key.contains('\0') || holds_nul(value)),
        Value::Null | Value::Bool(_) | Value::Number(_) => false,
    }
}

fn replace_nul(value: &mut Value) {
    match value {
        Value::String(s) => {
            if s.contains('\0') {
                *s = s.replace('\0', "\u{FFFD}");
            }
        }
        Value::Array(items) => items.iter_mut().for_each(replace_nul),
        Value::Object(map) => {
            if map.keys().any(|key| key.contains('\0')) {
                let entries = std::mem::take(map);
                for (key, mut value) in entries {
                    replace_nul(&mut value);
                    // Two keys that differ only there become one: the later
                    // stands, as a repeated key would in JSON text.
                    map.insert(key.replace('\0', "\u{FFFD}"), value);
                }
            } else {
                map.values_mut().for_each(replace_nul);
            }
        }
        Value::Null | Value::Bool(_) | Value::Number(_) => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn text_without_nul_is_borrowed_and_with_it_replaced() {
        assert!(matches!(text("plain"), Cow::Borrowed("plain")));
        assert_eq!(text("a\0b\0"), "a\u{FFFD}b\u{FFFD}");
    }

    #[test]
    fn every_string_in_a_value_is_replaced_keys_included() {
        let clean = json!({"a": [1, "b", {"c": null}]});
        assert!(matches!(json(&clean), Cow::Borrowed(_)));
        let dirty = json!({"failure": {"message": "x\0y"}, "k\0": ["\0", 2, true]});
        assert_eq!(
            json(&dirty).into_owned(),
            json!({"failure": {"message": "x\u{FFFD}y"}, "k\u{FFFD}": ["\u{FFFD}", 2, true]})
        );
    }
}
