//! Rate limits that tasks count against, such as a model provider's.
//!
//! A task may name a rate-limit key (`ScheduleTask.rate_limit`), such as
//! `openai/gpt-4o`, that every run of its namespace shares, and how much of
//! the key's token limit it is expected to use. The namespace's settings give
//! each key its limits:
//!
//! - `rate_limit.<key>.requests_per_minute`: tasks handed out a minute.
//! - `rate_limit.<key>.tokens_per_minute`: the tasks' costs a minute, as
//!   expected when handed out and corrected by what they report using.
//! - `rate_limit.<key>.max_in_flight`: tasks running at once.
//!
//! A key with none set is not limited. A key the service behind it refused
//! over its own limit is paused on every engine until the time the service
//! gave ([`pause`]).
//!
//! The key and cost travel in the task's metadata under `rate_limit`, which
//! every attempt keeps, and are copied to the row's own columns (V112) for the
//! count of what each key has running.

use crate::OrcherResult;
use orcher_common::error::OrcherError;
use serde_json::Value as JsonValue;
use std::collections::BTreeMap;
use uuid::Uuid;

/// The prefix of a rate-limit setting's name in a namespace's settings.
pub const SETTING_PREFIX: &str = "rate_limit.";

/// The metadata field a task's rate limit travels in.
pub const METADATA_FIELD: &str = "rate_limit";

/// The limits a namespace sets on one key.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct KeyLimits {
    /// Tasks handed out a minute.
    pub requests_per_minute: Option<f64>,
    /// The tasks' costs a minute.
    pub tokens_per_minute: Option<f64>,
    /// Tasks running at once.
    pub max_in_flight: Option<u32>,
}

impl KeyLimits {
    /// Whether any limit is set.
    pub fn is_set(&self) -> bool {
        *self != Self::default()
    }
}

/// A task's rate limit: the key it counts against, and the cost it is
/// expected to use.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RateLimitUse {
    /// The key, such as `openai/gpt-4o`.
    pub key: String,
    /// The tokens it is expected to use; 0 for none known.
    pub cost: u64,
}

impl RateLimitUse {
    /// The metadata that carries it.
    pub fn to_metadata(&self) -> JsonValue {
        serde_json::json!({ METADATA_FIELD: { "key": self.key, "cost": self.cost } })
    }

    /// The rate limit a task's metadata carries, if any.
    pub fn of_metadata(metadata: &JsonValue) -> Option<Self> {
        let limit = metadata.get(METADATA_FIELD)?;
        let key = limit.get("key")?.as_str()?.trim();
        (!key.is_empty()).then(|| Self {
            key: key.to_string(),
            cost: limit.get("cost").and_then(JsonValue::as_u64).unwrap_or(0),
        })
    }
}

/// The name of one setting and its key: `rate_limit.<key>.<limit>`, where the
/// key may itself hold dots (`gpt-4.1`).
fn parse_setting(name: &str) -> Option<(&str, &str)> {
    let rest = name.strip_prefix(SETTING_PREFIX)?;
    let (key, limit) = rest.rsplit_once('.')?;
    (!key.is_empty()).then_some((key, limit))
}

/// Applies one setting's value to `limits`; an unknown limit, or a value that
/// is not a positive number, is ignored.
fn apply(limits: &mut KeyLimits, limit: &str, value: &str) {
    let value = value.trim();
    match limit {
        "requests_per_minute" => {
            limits.requests_per_minute = value
                .parse::<f64>()
                .ok()
                .filter(|v| v.is_finite() && *v > 0.0)
        }
        "tokens_per_minute" => {
            limits.tokens_per_minute = value
                .parse::<f64>()
                .ok()
                .filter(|v| v.is_finite() && *v > 0.0)
        }
        "max_in_flight" => limits.max_in_flight = value.parse::<u32>().ok().filter(|v| *v > 0),
        _ => {}
    }
}

/// A namespace's key, by organization, namespace and key.
pub type KeyScope = (Option<Uuid>, String, String);

/// Every key some namespace limits, with its limits.
pub async fn namespace_rate_limits(
    pool: &sqlx::PgPool,
) -> OrcherResult<Vec<(KeyScope, KeyLimits)>> {
    let rows: Vec<(Option<Uuid>, String, String, String)> = sqlx::query_as(
        r#"
        SELECT n.organization_id, n.name::text, s.key, s.value
        FROM namespaces n, jsonb_each_text(n.data) s
        WHERE n.deleted_at IS NULL AND n.data IS NOT NULL
          AND jsonb_typeof(n.data) = 'object'
          AND s.key LIKE 'rate\_limit.%'
        "#,
    )
    .fetch_all(pool)
    .await
    .map_err(|e| OrcherError::internal(format!("Failed to read the rate limits: {e}")))?;
    Ok(limits_of(rows))
}

fn limits_of(rows: Vec<(Option<Uuid>, String, String, String)>) -> Vec<(KeyScope, KeyLimits)> {
    let mut limits: BTreeMap<KeyScope, KeyLimits> = BTreeMap::new();
    for (organization, namespace, name, value) in rows {
        if let Some((key, limit)) = parse_setting(&name) {
            apply(
                limits
                    .entry((organization, namespace, key.to_string()))
                    .or_default(),
                limit,
                &value,
            );
        }
    }
    limits.into_iter().filter(|(_, l)| l.is_set()).collect()
}

/// Pauses `key` for `for_how_long` from now, unless it is paused longer
/// already.
pub async fn pause(
    pool: &sqlx::PgPool,
    organization_id: Option<Uuid>,
    namespace: &str,
    key: &str,
    for_how_long: std::time::Duration,
) -> OrcherResult<()> {
    sqlx::query(
        r#"
        INSERT INTO rate_limit_pauses (organization_id, namespace, rate_limit_key, paused_until)
        VALUES ($1, $2, $3, NOW() + make_interval(secs => $4))
        ON CONFLICT (COALESCE(organization_id, '00000000-0000-0000-0000-000000000000'::uuid),
                     namespace, rate_limit_key)
        DO UPDATE SET paused_until = GREATEST(rate_limit_pauses.paused_until,
                                              EXCLUDED.paused_until)
        "#,
    )
    .bind(organization_id)
    .bind(namespace)
    .bind(key)
    .bind(for_how_long.as_secs_f64())
    .execute(pool)
    .await
    .map_err(|e| OrcherError::internal(format!("Failed to pause the rate limit {key}: {e}")))?;
    Ok(())
}

/// The keys paused now, and for how much longer.
pub async fn paused_keys(
    pool: &sqlx::PgPool,
) -> OrcherResult<Vec<(KeyScope, std::time::Duration)>> {
    let rows: Vec<(Option<Uuid>, String, String, f64)> = sqlx::query_as(
        r#"
        SELECT organization_id, namespace, rate_limit_key,
               EXTRACT(EPOCH FROM (paused_until - NOW()))::float8
        FROM rate_limit_pauses
        WHERE paused_until > NOW()
        "#,
    )
    .fetch_all(pool)
    .await
    .map_err(|e| OrcherError::internal(format!("Failed to read the paused rate limits: {e}")))?;
    Ok(rows
        .into_iter()
        .map(|(o, n, k, secs)| ((o, n, k), std::time::Duration::from_secs_f64(secs.max(0.0))))
        .collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn settings_name_a_key_and_its_limit() {
        assert_eq!(
            parse_setting("rate_limit.openai/gpt-4.1.tokens_per_minute"),
            Some(("openai/gpt-4.1", "tokens_per_minute"))
        );
        assert_eq!(parse_setting("rate_limit..max_in_flight"), None);
        assert_eq!(parse_setting("fairness.max_in_flight_per_key"), None);
    }

    #[test]
    fn a_key_gathers_its_limits_and_ignores_bad_values() {
        let row = |name: &str, value: &str| {
            (
                None,
                "default".to_string(),
                name.to_string(),
                value.to_string(),
            )
        };
        let limits = limits_of(vec![
            row("rate_limit.m.requests_per_minute", "500"),
            row("rate_limit.m.tokens_per_minute", "30000"),
            row("rate_limit.m.max_in_flight", "0"),
            row("rate_limit.off.requests_per_minute", "-1"),
            row("rate_limit.m.unknown", "5"),
        ]);
        assert_eq!(
            limits,
            vec![(
                (None, "default".to_string(), "m".to_string()),
                KeyLimits {
                    requests_per_minute: Some(500.0),
                    tokens_per_minute: Some(30000.0),
                    max_in_flight: None,
                }
            )]
        );
    }

    #[test]
    fn metadata_carries_the_key_and_cost() {
        let used = RateLimitUse {
            key: "openai/gpt-4o".into(),
            cost: 1200,
        };
        assert_eq!(RateLimitUse::of_metadata(&used.to_metadata()), Some(used));
        assert_eq!(RateLimitUse::of_metadata(&serde_json::json!({})), None);
        assert_eq!(
            RateLimitUse::of_metadata(&serde_json::json!({"rate_limit": {"key": " "}})),
            None
        );
    }
}
