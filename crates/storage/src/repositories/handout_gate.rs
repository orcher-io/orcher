//! The fairness gate every claim consults (#12).
//!
//! Work reaches a worker by a claim of a queue (a run's activation, a ready
//! task, an actor operation) or by direct handout with a completion. Each
//! path asks one gate, kept by the engine, which keys may be handed no more
//! work now (their in-flight cap or handout rate is spent), and tells it what
//! it handed out. The claims here take it as a [`HandoutGate`]; the engine's
//! implementation is `orcher_core::fairness::FairnessGate`.
//!
//! A claim on a key's turn ([`crate::repositories::fair_turns`]) leaves the
//! blocked keys out of the turns. A claim in the queue's plain order, made
//! when one key has ready work or none of the keys tried had any, excludes
//! them in its statement and reads past their rows; with no caps set
//! nothing is blocked and the statement reads as before.

use std::fmt::Debug;
use std::sync::{Arc, OnceLock};
use uuid::Uuid;

/// The SQL expression for the key a row's work is counted under: its own,
/// else its organization's, else the empty key. `alias` qualifies the
/// columns, with its dot (`"t."`), or is empty.
pub fn effective_key_sql(alias: &str) -> String {
    format!("COALESCE({alias}fairness_key, {alias}organization_id::text, '')")
}

/// The key a row's work is counted under, as [`effective_key_sql`] reads it.
pub fn effective_key(key: Option<&str>, organization_id: Option<Uuid>) -> String {
    match key {
        Some(key) => key.to_string(),
        None => organization_id.map(|o| o.to_string()).unwrap_or_default(),
    }
}

/// What every claim asks before it hands work out, and tells after.
pub trait HandoutGate: Send + Sync + Debug {
    /// The keys in `organization_id`'s `namespace` that may be handed no
    /// more work now. Empty when nothing is capped.
    fn blocked(&self, organization_id: Option<Uuid>, namespace: &str) -> Vec<String>;

    /// The blocked keys in every namespace of `organization_id` (every
    /// organization's for `None`), as `(organization, namespace, key)`: for
    /// a claim by id, which learns the namespace only from the row it
    /// claims. A key blocks only its own organization's work.
    fn blocked_anywhere(
        &self,
        organization_id: Option<Uuid>,
    ) -> Vec<(Option<Uuid>, String, String)>;

    /// One piece of work of `key`, at `weight`, was handed out.
    fn handed_out(&self, organization_id: Option<Uuid>, namespace: &str, key: &str, weight: f32);

    /// Whether a piece of work of `key`, at `weight`, claimed by a path that
    /// can put it back, may be handed out; it is counted when the answer is
    /// yes. The check and the count are one step, so of claims racing for a
    /// key's last place only one is told yes; the others put their work back.
    fn admit(
        &self,
        organization_id: Option<Uuid>,
        namespace: &str,
        key: &str,
        weight: f32,
    ) -> bool {
        self.handed_out(organization_id, namespace, key, weight);
        true
    }

    /// Takes back a yes from [`Self::admit`] for work put back after all.
    fn take_back(&self, _organization_id: Option<Uuid>, _namespace: &str, _key: &str) {}

    /// Whether `organization_id`'s `namespace` caps the work its keys may
    /// have out at once (for `None`, whether any of the organization's
    /// namespaces do, every organization's for `None`): a claim there must
    /// [`admit`](Self::admit) what it takes before it keeps it.
    fn holds_places(&self, _organization_id: Option<Uuid>, _namespace: Option<&str>) -> bool {
        false
    }

    /// The rate-limit keys in `organization_id`'s `namespace` whose tasks may
    /// be handed out no more now (a limit is spent, or the service behind the
    /// key refused it). Empty when no key is limited.
    fn blocked_rate_limits(&self, _organization_id: Option<Uuid>, _namespace: &str) -> Vec<String> {
        Vec::new()
    }

    /// Whether a task claimed against the rate-limit `key`, expected to cost
    /// `cost`, may be handed out; it is counted when the answer is yes. The
    /// check and the count are one step, so of claims racing for a key's
    /// last place only one is told yes; the others put their task back.
    fn rate_limit_admit(
        &self,
        _organization_id: Option<Uuid>,
        _namespace: &str,
        _key: &str,
        _cost: u64,
    ) -> bool {
        true
    }
}

/// A store's gate, set once the engine has built it; none means every key is
/// open, as in a store built for a test or a tool.
#[derive(Debug, Clone, Default)]
pub struct GateSlot(Arc<OnceLock<Arc<dyn HandoutGate>>>);

impl GateSlot {
    /// Consult `gate` from now on. A second gate is ignored.
    pub fn set(&self, gate: Arc<dyn HandoutGate>) {
        let _ = self.0.set(gate);
    }

    /// The blocked keys, or none without a gate.
    pub fn blocked(&self, organization_id: Option<Uuid>, namespace: &str) -> Vec<String> {
        self.0
            .get()
            .map(|gate| gate.blocked(organization_id, namespace))
            .unwrap_or_default()
    }

    /// The blocked keys anywhere in the organization, or none without a gate.
    pub fn blocked_anywhere(
        &self,
        organization_id: Option<Uuid>,
    ) -> Vec<(Option<Uuid>, String, String)> {
        self.0
            .get()
            .map(|gate| gate.blocked_anywhere(organization_id))
            .unwrap_or_default()
    }

    /// The blocked rate-limit keys, or none without a gate.
    pub fn blocked_rate_limits(
        &self,
        organization_id: Option<Uuid>,
        namespace: &str,
    ) -> Vec<String> {
        self.0
            .get()
            .map(|gate| gate.blocked_rate_limits(organization_id, namespace))
            .unwrap_or_default()
    }

    /// Whether the gate, if there is one, lets a task claimed against a rate
    /// limit be handed out, counting it if so; yes without a gate.
    pub fn rate_limit_admit(
        &self,
        organization_id: Option<Uuid>,
        namespace: &str,
        key: &str,
        cost: u64,
    ) -> bool {
        self.0
            .get()
            .is_none_or(|gate| gate.rate_limit_admit(organization_id, namespace, key, cost))
    }

    /// Whether the gate, if there is one, lets work claimed by a path that
    /// can put it back be handed out, counting it if so; yes without a gate.
    pub fn admit(
        &self,
        organization_id: Option<Uuid>,
        namespace: &str,
        key: &str,
        weight: Option<f32>,
    ) -> bool {
        self.0.get().is_none_or(|gate| {
            gate.admit(
                organization_id,
                namespace,
                key,
                weight.filter(|w| *w > 0.0).unwrap_or(1.0),
            )
        })
    }

    /// Whether claims in the namespace (any namespace, for `None`) must
    /// admit what they take; never without a gate.
    pub fn holds_places(&self, organization_id: Option<Uuid>, namespace: Option<&str>) -> bool {
        self.0
            .get()
            .is_some_and(|gate| gate.holds_places(organization_id, namespace))
    }

    /// Takes back a yes from [`Self::admit`], if there is a gate.
    pub fn take_back(&self, organization_id: Option<Uuid>, namespace: &str, key: &str) {
        if let Some(gate) = self.0.get() {
            gate.take_back(organization_id, namespace, key);
        }
    }

    /// Tell the gate, if there is one, of a handout.
    pub fn handed_out(
        &self,
        organization_id: Option<Uuid>,
        namespace: &str,
        key: &str,
        weight: Option<f32>,
    ) {
        if let Some(gate) = self.0.get() {
            gate.handed_out(
                organization_id,
                namespace,
                key,
                weight.filter(|w| *w > 0.0).unwrap_or(1.0),
            );
        }
    }
}

/// The namespace setting for how much work of one key may be out with
/// workers at once, at weight 1. Unset: no cap.
pub const MAX_IN_FLIGHT_SETTING: &str = "fairness.max_in_flight_per_key";

/// The namespace setting for how many pieces of work of one key may be
/// handed out a second, at weight 1. Unset: no cap.
pub const MAX_PER_SECOND_SETTING: &str = "fairness.max_handouts_per_second_per_key";

/// The caps a namespace sets on each of its fairness keys.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct NamespaceCaps {
    /// Work of one key out with workers at once, at weight 1.
    pub max_in_flight: Option<u32>,
    /// Handouts of one key a second, at weight 1.
    pub max_per_second: Option<f64>,
}

/// A namespace's two settings as stored, by organization and name.
type CapsRow = (Option<Uuid>, String, Option<String>, Option<String>);

/// Every namespace that caps its keys, as `(organization, namespace, caps)`,
/// from the settings in its `data`. A setting that is not a positive number
/// is no cap.
pub async fn namespace_caps(
    pool: &sqlx::PgPool,
) -> crate::OrcherResult<Vec<(Option<Uuid>, String, NamespaceCaps)>> {
    let rows: Vec<CapsRow> = sqlx::query_as(
        r#"
        SELECT organization_id, name::text, data->>$1, data->>$2
        FROM namespaces
        WHERE deleted_at IS NULL AND (data ? $1 OR data ? $2)
        "#,
    )
    .bind(MAX_IN_FLIGHT_SETTING)
    .bind(MAX_PER_SECOND_SETTING)
    .fetch_all(pool)
    .await
    .map_err(|e| {
        orcher_common::error::OrcherError::internal(format!(
            "Failed to read the namespaces' fairness caps: {e}"
        ))
    })?;
    Ok(rows
        .into_iter()
        .filter_map(|(organization, namespace, in_flight, per_second)| {
            let caps = NamespaceCaps {
                max_in_flight: in_flight
                    .and_then(|v| v.trim().parse::<u32>().ok())
                    .filter(|v| *v > 0),
                max_per_second: per_second
                    .and_then(|v| v.trim().parse::<f64>().ok())
                    .filter(|v| v.is_finite() && *v > 0.0),
            };
            (caps != NamespaceCaps::default()).then_some((organization, namespace, caps))
        })
        .collect())
}
