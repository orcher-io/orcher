//! A task's headers as the engine keeps them.
//!
//! A workflow sets headers on the tasks it schedules
//! (`ScheduleTaskCommandAttributes.headers`), and the worker that runs the task
//! is handed them (`PollTaskExecutionResponse.headers`). Between the two they
//! live in `task_executions.headers` and in the task's dispatch payload, both
//! JSON, as an object of base64 strings: header values are bytes, which JSON
//! can't hold as they are. Retries copy the column, so every attempt carries
//! the headers its first one did.

use base64::engine::general_purpose::STANDARD;
use base64::Engine as _;
use serde_json::{Map, Value};
use std::collections::HashMap;

/// `headers` as stored, or `None` for none (the column's default, `{}`).
pub fn to_stored(headers: &HashMap<String, Vec<u8>>) -> Option<Value> {
    if headers.is_empty() {
        return None;
    }
    let object: Map<String, Value> = headers
        .iter()
        .map(|(name, value)| (name.clone(), Value::String(STANDARD.encode(value))))
        .collect();
    Some(Value::Object(object))
}

/// The headers `stored` holds. A value that isn't base64 text is left out
/// rather than handed to the worker garbled.
pub fn from_stored(stored: Option<&Value>) -> HashMap<String, Vec<u8>> {
    let Some(Value::Object(object)) = stored else {
        return HashMap::new();
    };
    object
        .iter()
        .filter_map(|(name, value)| {
            let bytes = STANDARD.decode(value.as_str()?).ok()?;
            Some((name.clone(), bytes))
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Any bytes come back as they went in.
    #[test]
    fn headers_round_trip() {
        let headers = HashMap::from([
            ("trace".to_string(), b"abc".to_vec()),
            ("binary".to_string(), vec![0, 159, 255]),
            ("empty".to_string(), vec![]),
        ]);
        let stored = to_stored(&headers).unwrap();
        assert_eq!(stored["trace"], "YWJj");
        assert_eq!(from_stored(Some(&stored)), headers);
    }

    /// No headers are stored as the column's default, and the default and a
    /// missing or null value read back as none.
    #[test]
    fn no_headers() {
        assert_eq!(to_stored(&HashMap::new()), None);
        assert!(from_stored(Some(&serde_json::json!({}))).is_empty());
        assert!(from_stored(Some(&Value::Null)).is_empty());
        assert!(from_stored(None).is_empty());
    }

    /// A value that isn't base64 text is left out.
    #[test]
    fn unreadable_values_are_left_out() {
        let stored = serde_json::json!({"ok": "YWJj", "number": 1, "bad": "%%%"});
        assert_eq!(
            from_stored(Some(&stored)),
            HashMap::from([("ok".to_string(), b"abc".to_vec())])
        );
    }
}
