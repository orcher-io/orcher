//! The settings a namespace keeps in its `data` that the engine reads:
//! rate limits ([`rate_limits`](super::rate_limits)), fairness caps
//! ([`handout_gate`](super::handout_gate)) and start quotas
//! ([`admission`](super::admission)).
//!
//! The engine ignores a value it can't read, so a typo there used to leave
//! the limit off without a word. [`check`] is what an update runs on each
//! setting it writes: a name under one of the engine's prefixes must be one
//! it reads, with a value it takes. Every other key is the namespace's own
//! data and is kept as given.

use super::admission::{MAX_OPEN_RUNS_SETTING, MAX_STARTS_PER_SECOND_SETTING, OVER_LIMIT_SETTING};
use super::handout_gate::{MAX_IN_FLIGHT_SETTING, MAX_PER_SECOND_SETTING};
use super::rate_limits::SETTING_PREFIX as RATE_LIMIT_PREFIX;

/// The prefixes of the settings the engine reads.
const ENGINE_PREFIXES: &[&str] = &[RATE_LIMIT_PREFIX, "fairness.", "quota."];

/// The lowest start rate a namespace may set: one start a day. A lower one
/// would space starts further apart than the engine keeps track of.
pub const MIN_STARTS_PER_SECOND: f64 = 1.0 / 86_400.0;

/// What a setting's value must be.
enum Takes {
    /// A whole number more than 0.
    Count,
    /// A finite number more than 0.
    Rate,
    /// A start rate: a finite number of starts per second, at least
    /// [`MIN_STARTS_PER_SECOND`].
    StartRate,
    /// `delay` or `refuse`.
    OverLimit,
}

/// Whether the setting `name` may be set to `value`; the reason it may not
/// otherwise.
pub fn check(name: &str, value: &str) -> Result<(), String> {
    let Some(takes) = takes(name)? else {
        return Ok(());
    };
    let value = value.trim();
    let taken = match takes {
        Takes::Count => value.parse::<u32>().is_ok_and(|v| v > 0),
        Takes::Rate => value.parse::<f64>().is_ok_and(|v| v.is_finite() && v > 0.0),
        Takes::StartRate => value
            .parse::<f64>()
            .is_ok_and(|v| v.is_finite() && v >= MIN_STARTS_PER_SECOND),
        Takes::OverLimit => {
            value.eq_ignore_ascii_case("delay") || value.eq_ignore_ascii_case("refuse")
        }
    };
    if taken {
        return Ok(());
    }
    Err(match takes {
        Takes::Count => format!("{name} must be a whole number more than 0, not {value:?}"),
        Takes::Rate => format!("{name} must be a number more than 0, not {value:?}"),
        Takes::StartRate => format!(
            "{name} must be a number of starts per second of at least 1/86400 (one a day), \
             not {value:?}"
        ),
        Takes::OverLimit => format!("{name} must be delay or refuse, not {value:?}"),
    })
}

/// What `name` takes, `None` for a key of the namespace's own, or why it is
/// no setting the engine reads.
fn takes(name: &str) -> Result<Option<Takes>, String> {
    if !ENGINE_PREFIXES
        .iter()
        .any(|prefix| name.starts_with(prefix))
    {
        return Ok(None);
    }
    if let Some(rest) = name.strip_prefix(RATE_LIMIT_PREFIX) {
        return match rest.rsplit_once('.') {
            Some((key, "max_in_flight")) if !key.is_empty() => Ok(Some(Takes::Count)),
            Some((key, "requests_per_minute" | "tokens_per_minute")) if !key.is_empty() => {
                Ok(Some(Takes::Rate))
            }
            _ => Err(format!(
                "{name} is no rate limit: name one as rate_limit.<key>.requests_per_minute, \
                 .tokens_per_minute or .max_in_flight"
            )),
        };
    }
    match name {
        MAX_IN_FLIGHT_SETTING | MAX_OPEN_RUNS_SETTING => Ok(Some(Takes::Count)),
        MAX_PER_SECOND_SETTING => Ok(Some(Takes::Rate)),
        MAX_STARTS_PER_SECOND_SETTING => Ok(Some(Takes::StartRate)),
        OVER_LIMIT_SETTING => Ok(Some(Takes::OverLimit)),
        _ => Err(format!(
            "{name} is no setting the engine reads: the fairness and quota settings are \
             {MAX_IN_FLIGHT_SETTING}, {MAX_PER_SECOND_SETTING}, \
             {MAX_STARTS_PER_SECOND_SETTING}, {MAX_OPEN_RUNS_SETTING} and {OVER_LIMIT_SETTING}"
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A start rate below one a day is refused; one a day and up is taken.
    #[test]
    fn a_start_rate_is_at_least_one_a_day() {
        for low in ["1e-15", "1e-20", "0.00001", "0"] {
            assert!(check(MAX_STARTS_PER_SECOND_SETTING, low).is_err(), "{low}");
        }
        for taken in ["0.0000116", "0.5", "20", "1e6"] {
            assert_eq!(
                check(MAX_STARTS_PER_SECOND_SETTING, taken),
                Ok(()),
                "{taken}"
            );
        }
    }

    #[test]
    fn the_engines_settings_take_only_values_it_reads() {
        for (name, value) in [
            ("rate_limit.openai/gpt-4.1.max_in_flight", "3"),
            ("rate_limit.openai/gpt-4.1.requests_per_minute", "500"),
            ("rate_limit.openai/gpt-4.1.tokens_per_minute", "1.5e5"),
            ("fairness.max_in_flight_per_key", " 10 "),
            ("fairness.max_handouts_per_second_per_key", "0.5"),
            ("quota.max_starts_per_second", "20"),
            ("quota.max_open_runs", "1000"),
            ("quota.over_limit", "Refuse"),
            ("team", "anything at all"),
        ] {
            assert_eq!(check(name, value), Ok(()), "{name}={value}");
        }
        for (name, value) in [
            ("rate_limit.openai/gpt-4.1.max_in_flight", "0"),
            ("rate_limit.openai/gpt-4.1.max_in_flight", "2.5"),
            ("rate_limit.openai/gpt-4.1.requests_per_minute", "-1"),
            ("rate_limit.openai/gpt-4.1.tokens_per_minute", "inf"),
            ("rate_limit.openai/gpt-4.1.max_inflight", "3"),
            ("rate_limit.max_in_flight", "3"),
            ("fairness.max_in_flight", "3"),
            ("quota.max_open_runs", "lots"),
            ("quota.over_limit", "drop"),
        ] {
            assert!(check(name, value).is_err(), "{name}={value} was taken");
        }
    }
}
