//! Quotas at admission (#12, fairness step 4): the limits a namespace puts on
//! starting runs, as its settings store them.
//!
//! A namespace may cap how many runs start a second and how many of its runs
//! are open at once, each in its `data`. A start over either limit is delayed
//! by default: over the rate it is given the next free slot as a start delay;
//! over the open-run cap it is written held, awaiting its start with no due
//! time (`awaiting_start` with `start_after` unset), and released oldest
//! first as the namespace's open runs make room. With
//! [`OVER_LIMIT_SETTING`] set to `refuse`, a top-level start over a limit is
//! refused instead, with the time to retry after. A child start is always
//! delayed: refusing it would fail its parent for a limit its parent cannot
//! wait out.

use crate::OrcherResult;
use orcher_common::error::OrcherError;
use uuid::Uuid;

/// The namespace setting for how many runs may start a second. Unset: no
/// limit.
pub const MAX_STARTS_PER_SECOND_SETTING: &str = "quota.max_starts_per_second";

/// The namespace setting for how many of its runs may be open at once, not
/// counting those still awaiting their start. Unset: no limit.
pub const MAX_OPEN_RUNS_SETTING: &str = "quota.max_open_runs";

/// The namespace setting for what happens to a start over a limit: `delay`
/// (the default) or `refuse`.
pub const OVER_LIMIT_SETTING: &str = "quota.over_limit";

/// The limits a namespace puts on starting runs.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct NamespaceQuotas {
    /// Runs started a second.
    pub max_starts_per_second: Option<f64>,
    /// Runs open at once, not counting those awaiting their start.
    pub max_open_runs: Option<u32>,
    /// Whether a top-level start over a limit is refused rather than delayed.
    pub refuse: bool,
}

impl NamespaceQuotas {
    /// Whether any limit is set.
    pub fn limits(&self) -> bool {
        self.max_starts_per_second.is_some() || self.max_open_runs.is_some()
    }
}

/// A namespace's three settings as stored, by organization and name.
type QuotaRow = (
    Option<Uuid>,
    String,
    Option<String>,
    Option<String>,
    Option<String>,
);

/// Every namespace that limits its starts, as `(organization, namespace,
/// quotas)`. A limit that is not a positive number is no limit; an
/// over-limit setting other than `refuse` delays.
pub async fn namespace_quotas(
    pool: &sqlx::PgPool,
) -> OrcherResult<Vec<(Option<Uuid>, String, NamespaceQuotas)>> {
    let rows: Vec<QuotaRow> = sqlx::query_as(
        r#"
        SELECT organization_id, name::text, data->>$1, data->>$2, data->>$3
        FROM namespaces
        WHERE deleted_at IS NULL AND (data ? $1 OR data ? $2)
        "#,
    )
    .bind(MAX_STARTS_PER_SECOND_SETTING)
    .bind(MAX_OPEN_RUNS_SETTING)
    .bind(OVER_LIMIT_SETTING)
    .fetch_all(pool)
    .await
    .map_err(|e| OrcherError::internal(format!("Failed to read the namespaces' quotas: {e}")))?;
    Ok(rows
        .into_iter()
        .filter_map(|(organization, namespace, rate, open, over)| {
            let quotas = NamespaceQuotas {
                max_starts_per_second: rate
                    .and_then(|v| v.trim().parse::<f64>().ok())
                    .filter(|v| v.is_finite() && *v > 0.0),
                max_open_runs: open
                    .and_then(|v| v.trim().parse::<u32>().ok())
                    .filter(|v| *v > 0),
                refuse: over.is_some_and(|v| v.trim().eq_ignore_ascii_case("refuse")),
            };
            quotas.limits().then_some((organization, namespace, quotas))
        })
        .collect())
}
