//! What the journal shows of a task for an agent view: the model call a task
//! describes (its `orcher.llm` header) and what an attempt reports it used
//! ([`TaskUsage`]).
//!
//! Both are stored as plain JSON on the task's events, next to the payloads,
//! which stay as the worker's data converter wrote them. A dashboard reads
//! them from the journal without decoding any payload.

use std::collections::HashMap;

use orcher_proto::orcher::v1::TaskUsage;
use serde_json::Value;

/// The task header that describes the model call a task makes, as JSON: for
/// example `{"kind":"llm","provider":"anthropic","model":"...",
/// "tool_name":"...","parent_step_id":"..."}`. SDKs write it unconverted.
pub const LLM_HEADER: &str = "orcher.llm";

/// The largest `orcher.llm` header the journal shows. A larger one still
/// reaches the worker; it is only left out of the TaskScheduled event.
pub const MAX_LLM_HEADER_BYTES: usize = 4 * 1024;

/// The longest `TaskUsage.finish_reason` a task may report. Providers name
/// their reasons with short words, such as "stop" or "tool_calls".
pub const MAX_FINISH_REASON_BYTES: usize = 128;

/// The key of the `orcher.llm` header's JSON on a TaskScheduled event.
pub const LLM_FIELD: &str = "llm";

/// The key of a [`TaskUsage`] on a TaskCompleted or TaskFailed event.
pub const USAGE_FIELD: &str = "usage";

/// The `orcher.llm` header of a task, when it holds a JSON object no larger
/// than [`MAX_LLM_HEADER_BYTES`]. Anything else is not shown.
pub fn llm_from_headers(headers: &HashMap<String, Vec<u8>>) -> Option<Value> {
    let raw = headers.get(LLM_HEADER)?;
    if raw.len() > MAX_LLM_HEADER_BYTES {
        return None;
    }
    match serde_json::from_slice::<Value>(raw) {
        Ok(value @ Value::Object(_)) => Some(value),
        _ => None,
    }
}

/// The currency a cost without one was reported in: `cost_micro_usd`, the
/// deprecated field, is always US dollars.
const LEGACY_CURRENCY: &str = "USD";

/// The cost of a reported [`TaskUsage`] and its currency: `cost_micros` with
/// `currency`, or else the deprecated `cost_micro_usd` in US dollars.
#[allow(deprecated)]
fn cost(usage: &TaskUsage) -> (u64, &str) {
    if usage.cost_micros == 0 && usage.cost_micro_usd > 0 {
        (usage.cost_micro_usd, LEGACY_CURRENCY)
    } else {
        (usage.cost_micros, usage.currency.as_str())
    }
}

/// Whether `currency` is written as an ISO 4217 code: three upper-case
/// ASCII letters.
fn is_currency_code(currency: &str) -> bool {
    currency.len() == 3 && currency.bytes().all(|b| b.is_ascii_uppercase())
}

/// Why a reported [`TaskUsage`] cannot be stored, if it cannot.
pub fn check_usage(usage: &TaskUsage) -> Result<(), String> {
    if usage.finish_reason.len() > MAX_FINISH_REASON_BYTES {
        return Err(format!(
            "usage.finish_reason is {} bytes; at most {MAX_FINISH_REASON_BYTES} are allowed",
            usage.finish_reason.len()
        ));
    }
    let (cost_micros, currency) = cost(usage);
    if cost_micros > 0 && currency.is_empty() {
        return Err(
            "usage.cost_micros is set without usage.currency; give its ISO 4217 code, such as \"USD\""
                .to_string(),
        );
    }
    if !currency.is_empty() && !is_currency_code(currency) {
        return Err(format!(
            "usage.currency {currency:?} is not an ISO 4217 code: three upper-case letters, such as \"USD\""
        ));
    }
    Ok(())
}

/// A reported [`TaskUsage`] as its event stores it. Every field is written,
/// 0 or empty meaning not known, so a reader finds the same shape always.
pub fn usage_to_json(usage: &TaskUsage) -> Value {
    let (cost_micros, currency) = cost(usage);
    serde_json::json!({
        "input_tokens": usage.input_tokens,
        "output_tokens": usage.output_tokens,
        "finish_reason": usage.finish_reason,
        "cost_micros": cost_micros,
        "currency": currency,
    })
}

/// The [`TaskUsage`] stored on an event's attributes, if it has one.
pub fn usage_from_attributes(attrs: &Value) -> Option<TaskUsage> {
    let usage = attrs.get(USAGE_FIELD)?.as_object()?;
    let number = |key: &str| usage.get(key).and_then(Value::as_u64).unwrap_or(0);
    let text = |key: &str| {
        usage
            .get(key)
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string()
    };
    // An entry written before costs had a currency holds US dollars.
    let (cost_micros, currency) = match number("cost_micros") {
        0 if number("cost_micro_usd") > 0 => {
            (number("cost_micro_usd"), LEGACY_CURRENCY.to_string())
        }
        cost_micros => (cost_micros, text("currency")),
    };
    Some(TaskUsage {
        input_tokens: number("input_tokens"),
        output_tokens: number("output_tokens"),
        finish_reason: text("finish_reason"),
        cost_micros,
        currency,
        ..Default::default()
    })
}

/// The headers a TaskScheduled event gives back: the `orcher.llm` header, if
/// the event shows one.
pub fn headers_from_attributes(attrs: &Value) -> HashMap<String, Vec<u8>> {
    attrs
        .get(LLM_FIELD)
        .filter(|llm| llm.is_object())
        .map(|llm| HashMap::from([(LLM_HEADER.to_string(), llm.to_string().into_bytes())]))
        .unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn header(value: &[u8]) -> HashMap<String, Vec<u8>> {
        HashMap::from([(LLM_HEADER.to_string(), value.to_vec())])
    }

    /// A JSON object header is shown as it was written.
    #[test]
    fn an_llm_header_is_shown_as_json() {
        let llm = llm_from_headers(&header(
            br#"{"kind":"llm","provider":"anthropic","model":"m","parent_step_id":"s1"}"#,
        ))
        .expect("shown");
        assert_eq!(llm["provider"], "anthropic");
        assert_eq!(llm["parent_step_id"], "s1");
    }

    /// No header, one that is not a JSON object, and one too large are all
    /// left out, never shown half.
    #[test]
    fn other_llm_headers_are_left_out() {
        assert_eq!(llm_from_headers(&HashMap::new()), None);
        assert_eq!(llm_from_headers(&header(b"not json")), None);
        assert_eq!(llm_from_headers(&header(br#""a string""#)), None);
        assert_eq!(llm_from_headers(&header(b"[1,2]")), None);
        let large = format!(r#"{{"model":"{}"}}"#, "m".repeat(MAX_LLM_HEADER_BYTES));
        assert_eq!(llm_from_headers(&header(large.as_bytes())), None);
    }

    /// A stored usage reads back as reported.
    #[test]
    fn usage_round_trips() {
        let usage = TaskUsage {
            input_tokens: 1200,
            output_tokens: 345,
            finish_reason: "tool_calls".into(),
            cost_micros: 4567,
            currency: "EUR".into(),
            ..Default::default()
        };
        let attrs = serde_json::json!({ USAGE_FIELD: usage_to_json(&usage) });
        assert_eq!(attrs[USAGE_FIELD]["currency"], "EUR");
        assert_eq!(usage_from_attributes(&attrs), Some(usage));
        assert_eq!(usage_from_attributes(&serde_json::json!({})), None);
    }

    /// A cost in the deprecated field is US dollars, stored and read back
    /// as `cost_micros` with "USD"; so is an entry written with it.
    #[test]
    #[allow(deprecated)]
    fn a_cost_in_micro_usd_is_read_as_usd() {
        let usage = TaskUsage {
            cost_micro_usd: 9,
            ..Default::default()
        };
        assert!(check_usage(&usage).is_ok());
        let stored = usage_to_json(&usage);
        assert_eq!(stored["cost_micros"], 9);
        assert_eq!(stored["currency"], "USD");

        let old_entry = serde_json::json!({ USAGE_FIELD: {"cost_micro_usd": 9} });
        let read = usage_from_attributes(&old_entry).expect("read");
        assert_eq!((read.cost_micros, read.currency.as_str()), (9, "USD"));
    }

    /// A cost needs its currency, written as an ISO 4217 code.
    #[test]
    fn a_cost_needs_a_currency_code() {
        let cost = |currency: &str| TaskUsage {
            cost_micros: 10,
            currency: currency.into(),
            ..Default::default()
        };
        assert!(check_usage(&cost("USD")).is_ok());
        let refusal = check_usage(&cost("")).expect_err("no currency");
        assert!(refusal.contains("currency"), "{refusal}");
        for wrong in ["usd", "US", "USDT", "U$D"] {
            assert!(check_usage(&cost(wrong)).is_err(), "{wrong}");
        }
        // A currency with no cost is no harm.
        assert!(check_usage(&TaskUsage {
            currency: "EUR".into(),
            ..Default::default()
        })
        .is_ok());
    }

    /// A finish reason past the limit is refused with the limit named.
    #[test]
    fn a_long_finish_reason_is_refused() {
        let mut usage = TaskUsage {
            finish_reason: "s".repeat(MAX_FINISH_REASON_BYTES),
            ..Default::default()
        };
        assert!(check_usage(&usage).is_ok());
        usage.finish_reason.push('s');
        let refusal = check_usage(&usage).expect_err("refused");
        assert!(refusal.contains("128"), "{refusal}");
    }

    /// The event gives the header back as the worker would read it.
    #[test]
    fn headers_come_back_from_the_event() {
        let attrs = serde_json::json!({ LLM_FIELD: {"model": "m"} });
        let headers = headers_from_attributes(&attrs);
        let llm: Value = serde_json::from_slice(&headers[LLM_HEADER]).unwrap();
        assert_eq!(llm["model"], "m");
        assert!(headers_from_attributes(&serde_json::json!({})).is_empty());
    }
}
