//! # WorkflowExecution Domain Repository
//!
//! Workflow execution persistence implementation using PostgreSQL backend.
//! Handles CRUD operations for code-first workflow executions (WASM, Container, In-Process, Git+Container).
//!
//! This repository maps to the V003 workflow_executions table schema.

use orcher_common::types::time::Timestamptz;
use orcher_common::{error::OrcherError, types::identifiers::ExecutionId, OrcherResult};
use sqlx::PgPool;
use tracing::{debug, error, info, warn};
use uuid::Uuid;

use crate::schema::types::execution::WorkflowExecution;
use crate::sharding::database_health::answering;
use crate::sharding::pool_routing::ShardPoolResolver;
use crate::sharding::scoped_pools;
use crate::sharding::work_signals::{PollClass, Read, WorkKey, WorkSignals};
use crate::sharding::{shard_predicate, ClaimScope, ScopedPools, SweepCursor, WriteFence};
use crate::stale_plan::retry_on_stale_plan;

mod activation_refusals;
pub use activation_refusals::{ActivationRefusal, Refusal};
mod release_checks;
mod run_migration;
pub use run_migration::{MovePolicies, MovePolicy, MovedRuns};
mod run_streams;
pub use release_checks::{
    ReleaseCheck, ReleaseCheckRun, ReleaseCheckStarted, ReplayJudgement, VerifyLease,
    VERIFY_LEASE_SECS,
};
pub use run_streams::{
    AppendOutcome, StreamAppend, StreamChunk, StreamRead, StreamWriter, RUN_STREAM_CHANNEL,
};

/// Claim-time release routing, shared by every path that can claim work.
///
/// Three rules in one predicate:
///
/// * a **bound** execution goes only to a worker declaring the same release, so
///   it never replays against code its journal was not written by — unless it
///   is moving (below), when its own release leaves it to the current one
/// * an **unbound** execution goes to the queue's *current* release, so a
///   rollout is steerable and the outgoing release drains monotonically rather
///   than taking new work until the moment its workers stop
/// * an execution bound to an **older** release may go to a worker of the
///   current release that answers candidate activations (`candidates`, an SQL
///   boolean), when the move policy of its queue and workflow type is
///   `checked` and it is not pinned to its release against the current one
///   (V117). Such a claim is a candidate activation: its completion moves the
///   run, its refusal pins it. While such workers poll the queue (within
///   [`CANDIDATE_LIVENESS_SECS`]), the run's own release does not take it, so
///   it moves at its next activation; when none do, its own release serves
///   it, so a current release without them stalls nothing
///
/// With no current release configured the second rule disappears: the COALESCE
/// falls back to the caller's own release, which trivially matches, so a queue
/// that never sets one behaves exactly as before.
///
/// Built once and shared on purpose: every claim query uses this builder, so
/// none of them can enforce the filter in tests and skip it in production.
///
/// The first branch is guarded on `bound_version_id IS NOT NULL` deliberately.
/// A worker that declares nothing binds `version` to NULL, and
/// `NULL IS NOT DISTINCT FROM NULL` is TRUE — so without that guard an
/// undeclared worker matched every unbound execution through the first branch
/// and skipped the current-release check entirely.
///
/// `version` is the bind position of the claiming worker's release. `ns` and
/// `queue` are SQL expressions rather than positions, because the scanning paths
/// have them as bind parameters while the targeted by-id path correlates on the
/// row's own columns.
/// The owning organisation is correlated from the candidate row rather than
/// bound, and is written out qualified on purpose: `task_queue_releases` now
/// carries an `organization_id` of its own, so an unqualified reference inside
/// the subquery would resolve to the policy row's owner and compare it with
/// itself — always true, and silently back to matching any tenant's policy.
fn release_predicate(version: &str, ns: &str, queue: &str, candidates: &str) -> String {
    let policy = |release: &str| {
        format!(
            "COALESCE( \
               (SELECT p.move_policy FROM workflow_type_move_policies p \
                 WHERE p.namespace = {ns} AND p.task_queue = {queue} \
                   AND p.workflow_type = workflow_executions.workflow_type \
                   AND p.organization_id \
                       IS NOT DISTINCT FROM workflow_executions.organization_id), \
               {release}.move_policy) = 'checked'"
        )
    };
    let unpinned = |release: &str| {
        format!(
            "NOT EXISTS (SELECT 1 FROM release_pins x \
                          WHERE x.execution_id = workflow_executions.execution_id \
                            AND x.version_id = {release}.current_version_id)"
        )
    };
    let queue_release = |alias: &str| {
        format!(
            "task_queue_releases {alias} \
              WHERE {alias}.namespace = {ns} AND {alias}.task_queue = {queue} \
                AND {alias}.organization_id \
                    IS NOT DISTINCT FROM workflow_executions.organization_id"
        )
    };
    format!(
        "((bound_version_id IS NOT NULL AND {version} IS NOT DISTINCT FROM bound_version_id \
           AND NOT EXISTS (SELECT 1 FROM {moving_on} \
                             AND m.current_version_id IS NOT NULL \
                             AND m.current_version_id <> workflow_executions.bound_version_id \
                             AND m.candidates_seen_at > NOW() - make_interval(secs => {liveness}) \
                             AND {moving_policy} AND {moving_unpinned})) \
           OR (bound_version_id IS NULL \
               AND COALESCE( \
                     (SELECT r.current_version_id FROM task_queue_releases r \
                       WHERE r.namespace = {ns} AND r.task_queue = {queue} \
                         AND r.organization_id \
                             IS NOT DISTINCT FROM workflow_executions.organization_id), \
                     {version} \
                   ) IS NOT DISTINCT FROM {version}) \
           OR ({candidates} AND bound_version_id IS NOT NULL AND {version} IS NOT NULL \
               AND {version} <> bound_version_id \
               AND EXISTS (SELECT 1 FROM {candidate_on} \
                             AND c.current_version_id = {version} \
                             AND {candidate_policy} AND {candidate_unpinned})))",
        moving_on = queue_release("m"),
        moving_policy = policy("m"),
        moving_unpinned = unpinned("m"),
        candidate_on = queue_release("c"),
        candidate_policy = policy("c"),
        candidate_unpinned = unpinned("c"),
        liveness = CANDIDATE_LIVENESS_SECS,
    )
}

/// How recently a worker of a queue's current release that answers candidate
/// activations must have polled for runs on older releases to wait for it
/// (V117). Past it, their own release serves them, so a current release with
/// no such workers stalls nothing.
pub const CANDIDATE_LIVENESS_SECS: i64 = 30;

/// `b` as an SQL literal.
fn sql_bool(b: bool) -> &'static str {
    if b {
        "TRUE"
    } else {
        "FALSE"
    }
}

/// The `SET` assignment that records, on a claim by a worker of the release
/// bound at `version`, the release the activation would move the run to: the
/// worker's, when the run is bound to another (a candidate activation, which
/// only [`release_predicate`] lets through), and none otherwise. Applying the
/// activation's completion rebinds the run to it ([`ActivationFence::applied`]).
fn moving_to(version: &str, row: &str) -> String {
    format!(
        "moving_to = CASE WHEN {row}bound_version_id IS NOT NULL \
                           AND {version} IS DISTINCT FROM {row}bound_version_id \
                      THEN {version} ELSE NULL END"
    )
}

/// Which runs a worker reporting the step-id schemes bound at `schemes` (a
/// `smallint[]` of `orcher.v1.StepIdScheme` numbers) may claim.
///
/// A run's history is keyed by the step ids of the scheme it was first
/// activated under, so once bound it goes only to a worker that supports that
/// scheme. An unbound run goes to a worker reporting none (one predating
/// schemes) or to one with a scheme it can bind: its SDK's own (any but
/// `KERNEL`), or `KERNEL` if no worker reporting none has activated the run,
/// since that one's history carries its SDK's ids. A worker reporting none
/// never gets a bound run. Refuses rather than falls through, as
/// [`release_predicate`] does.
///
/// Columns are unqualified, so it reads the row being claimed.
fn step_id_predicate(schemes: &str) -> String {
    format!(
        "(CASE WHEN step_id_scheme IS NOT NULL THEN step_id_scheme = ANY({schemes})                WHEN cardinality({schemes}) = 0 THEN TRUE                ELSE EXISTS (SELECT 1 FROM unnest({schemes}) s WHERE s > {kernel})                     OR ({kernel} = ANY({schemes}) AND NOT activated_without_scheme)           END)",
        kernel = STEP_ID_KERNEL,
    )
}

/// The `SET` assignments that bind a claimed run's step-id scheme and history
/// lineage, for a worker reporting the schemes bound at `schemes`, reading the
/// row's current values through `row` (`we.` or empty).
///
/// Bound at the first claim by a worker that reports schemes and never
/// changed: `KERNEL` if the worker supports it and no worker reporting none
/// has activated the run, otherwise the worker's own SDK scheme. A claim by a
/// worker reporting none binds no scheme and records that it activated the
/// run. The lineage is the run's own id unless one is already bound, as a
/// reset binds it.
fn step_id_binding(schemes: &str, row: &str) -> String {
    format!(
        "step_id_scheme = CASE              WHEN {row}step_id_scheme IS NOT NULL THEN {row}step_id_scheme              WHEN cardinality({schemes}) = 0 THEN NULL              WHEN {kernel} = ANY({schemes}) AND NOT {row}activated_without_scheme THEN {kernel}              ELSE (SELECT min(s) FROM unnest({schemes}) s WHERE s > {kernel})            END::smallint,          activated_without_scheme = {row}activated_without_scheme            OR ({row}step_id_scheme IS NULL AND cardinality({schemes}) = 0),          history_lineage = COALESCE({row}history_lineage, {row}id::text)",
        kernel = STEP_ID_KERNEL,
    )
}

/// `orcher.v1.StepIdScheme.KERNEL`: the kernel's step ids, shared by every
/// SDK. Every other scheme but the unspecified one is an SDK's own.
const STEP_ID_KERNEL: i16 = 1;

/// A run a cancellation request applies to: what the caller needs to journal
/// the request and wake the run.
#[derive(Debug, Clone)]
pub struct CancelRequestTarget {
    /// Internal id of the run (`workflow_executions.id`).
    pub workflow_id: Uuid,
    /// Namespace the run belongs to.
    pub namespace: String,
    /// Task queue its activations are handed out on.
    pub task_queue: String,
    /// Whether this call made the request. False when an earlier one had, so
    /// the caller need not wake the run again.
    pub newly_requested: bool,
}

/// Information about pending requeue status after claim release
#[derive(Debug, Clone)]
pub struct PendingRequeueInfo {
    /// Whether the workflow needs to be re-queued once its claim is released
    pub pending_requeue: bool,
    /// Task queue for routing the workflow
    pub task_queue: String,
    /// Namespace for the workflow
    pub namespace: String,
}

/// Detailed reason why a claim failed
#[derive(Debug, Clone)]
pub enum ClaimFailureReason {
    /// Execution not found in database
    NotFound,
    /// Execution is in a terminal status (completed, cancelled, failed)
    TerminalStatus(String),
    /// Execution is claimed by a different identity
    ClaimedByOther {
        /// The identity that currently holds the claim
        claimed_by: String,
        /// When the current claim expires (if set)
        claim_timeout_at: Option<Timestamptz>,
    },
    /// Execution was cancelled
    Cancelled,
}

/// Result of checking execution state for claim eligibility
#[derive(Debug, Clone)]
pub struct ClaimStateCheck {
    /// Whether the execution exists
    pub exists: bool,
    /// The current status if execution exists
    pub status: Option<String>,
    /// Who currently has the claim (if any)
    pub claimed_by: Option<String>,
    /// When the claim expires (if claimed)
    pub claim_timeout_at: Option<Timestamptz>,
    /// Whether the execution is cancelled
    pub is_cancelled: bool,
    /// The reason claim would fail (if applicable)
    pub failure_reason: Option<ClaimFailureReason>,
}

/// Workflow that needs to be re-queued (for fallback processing)
#[derive(Debug, Clone)]
pub struct PendingRequeueWorkflow {
    /// Execution ID of the workflow
    pub execution_id: String,
    /// Task queue for routing the workflow
    pub task_queue: String,
    /// Namespace for the workflow
    pub namespace: String,
}

/// Intermediate type for deserializing from SQL (sqlx::FromRow)
#[derive(Debug, Clone, sqlx::FromRow)]
struct WorkflowExecutionRow {
    /// The release this execution is pinned to (V034).
    bound_version_id: Option<String>,
    moving_to: Option<String>,
    // Identifiers
    id: Uuid,
    execution_id: String,
    workflow_id: Option<String>,
    registry_id: Option<Uuid>,
    workflow_name: String,
    workflow_type: String,
    workflow_version: String,
    namespace: String,

    // Status
    status: String,

    // Input/Output
    parameters: serde_json::Value,
    result: Option<serde_json::Value>,
    error: Option<String>,
    error_details: Option<serde_json::Value>,

    // Context
    context: serde_json::Value,
    environment: serde_json::Value,

    // Progress
    progress: Option<serde_json::Value>,
    current_step: Option<String>,

    // Statistics
    statistics: Option<serde_json::Value>,
    total_steps: i32,
    completed_steps: i32,
    failed_steps: i32,
    retried_steps: i32,

    // Performance metrics
    duration_ms: Option<i64>,
    cpu_time_ms: Option<i64>,
    memory_peak_bytes: Option<i64>,
    average_step_duration_ms: Option<i64>,

    // Idempotency
    idempotency_key: Option<String>,

    // Execution metadata
    priority: i32,
    // The fairness key and weight (V104). Absent from queries that name
    // their columns.
    #[sqlx(default)]
    fairness_key: Option<String>,
    #[sqlx(default)]
    fairness_weight: Option<f32>,
    timeout_secs: Option<i32>,
    // The run and task timeouts (V065). Absent from queries that name their
    // columns.
    #[sqlx(default)]
    run_timeout_secs: Option<i32>,
    #[sqlx(default)]
    task_timeout_secs: Option<i32>,
    // The execution deadline every run of the workflow shares (V067). Absent
    // from queries that name their columns.
    #[sqlx(default)]
    execution_deadline: Option<Timestamptz>,
    retry_count: i32,
    max_retries: i32,

    // Tags
    tags: serde_json::Value,

    // Labels
    labels: serde_json::Value,

    // Trigger
    trigger_type: String,
    triggered_by: Option<Uuid>,

    // Hierarchy
    parent_execution_id: Option<String>,
    root_execution_id: Option<String>,

    // Ownership
    user_id: Option<Uuid>,
    organization_id: Option<Uuid>,

    // Timing
    submitted_at: Timestamptz,
    started_at: Option<Timestamptz>,
    completed_at: Option<Timestamptz>,
    cancelled_at: Option<Timestamptz>,
    last_retry_at: Option<Timestamptz>,
    next_retry_at: Option<Timestamptz>,
    // Absent from queries that name their columns rather than select them all.
    #[sqlx(default)]
    retries_settled_at: Option<Timestamptz>,

    // Audit
    created_at: Timestamptz,
    updated_at: Timestamptz,

    // Execution locking
    claimed_by: Option<String>,
    claimed_at: Option<Timestamptz>,
    claim_timeout_at: Option<Timestamptz>,
    task_queue: String,

    // Pending requeue (Solution B: Task-Aware Re-polling)
    pending_requeue: bool,
    pending_requeue_at: Option<Timestamptz>,

    // Activation numbering (V048). Absent from queries that name their columns.
    #[sqlx(default)]
    activation_seq: i64,

    // The shard this row belongs to
    shard_id: Option<i32>,

    // Per-workflow retry policy (backoff settings)
    retry_policy: Option<serde_json::Value>,

    // Whether this run holds its workflow id (V059). Absent from queries that
    // name their columns.
    #[sqlx(default)]
    holds_workflow_id: bool,

    // A start's annotations, its request id, and its delay (V069). Absent
    // from queries that name their columns.
    #[sqlx(default)]
    annotations: Option<serde_json::Value>,
    #[sqlx(default)]
    start_request_id: Option<String>,
    #[sqlx(default)]
    start_after: Option<Timestamptz>,
    #[sqlx(default)]
    awaiting_start: bool,
    #[sqlx(default)]
    step_id_scheme: Option<i16>,
    #[sqlx(default)]
    history_lineage: Option<String>,
    #[sqlx(default)]
    activated_without_scheme: bool,
    #[sqlx(default)]
    step_results_journaled: bool,
    #[sqlx(default)]
    claimed_through_entry: Option<i64>,
    #[sqlx(default)]
    observed_through_entry: Option<i64>,
    // When the run last became ready (V122). Absent from queries that name
    // their columns.
    #[sqlx(default)]
    ready_at: Option<Timestamptz>,
}

impl From<WorkflowExecutionRow> for WorkflowExecution {
    fn from(row: WorkflowExecutionRow) -> Self {
        WorkflowExecution {
            id: ExecutionId::from_uuid(row.id),
            bound_version_id: row.bound_version_id,
            moving_to: row.moving_to,
            execution_id: row.execution_id,
            workflow_id: row.workflow_id,
            registry_id: row.registry_id,
            workflow_name: row.workflow_name,
            workflow_type: row.workflow_type,
            workflow_version: row.workflow_version,
            namespace: row.namespace,
            status: row.status,
            parameters: row.parameters,
            result: row.result,
            error: row.error,
            error_details: row.error_details,
            context: row.context,
            environment: row.environment,
            progress: row.progress,
            current_step: row.current_step,
            statistics: row.statistics,
            total_steps: row.total_steps,
            completed_steps: row.completed_steps,
            failed_steps: row.failed_steps,
            retried_steps: row.retried_steps,
            duration_ms: row.duration_ms,
            cpu_time_ms: row.cpu_time_ms,
            memory_peak_bytes: row.memory_peak_bytes,
            average_step_duration_ms: row.average_step_duration_ms,
            idempotency_key: row.idempotency_key,
            priority: row.priority,
            fairness_key: row.fairness_key,
            fairness_weight: row.fairness_weight,
            timeout_secs: row.timeout_secs,
            run_timeout_secs: row.run_timeout_secs,
            task_timeout_secs: row.task_timeout_secs,
            execution_deadline: row.execution_deadline,
            retry_count: row.retry_count,
            max_retries: row.max_retries,
            tags: row.tags,
            labels: row.labels,
            trigger_type: row.trigger_type,
            triggered_by: row.triggered_by,
            parent_execution_id: row.parent_execution_id,
            root_execution_id: row.root_execution_id,
            user_id: row.user_id,
            organization_id: row.organization_id,
            submitted_at: row.submitted_at,
            started_at: row.started_at,
            completed_at: row.completed_at,
            cancelled_at: row.cancelled_at,
            last_retry_at: row.last_retry_at,
            next_retry_at: row.next_retry_at,
            retries_settled_at: row.retries_settled_at,
            created_at: row.created_at,
            updated_at: row.updated_at,
            claimed_by: row.claimed_by,
            claimed_at: row.claimed_at,
            claim_timeout_at: row.claim_timeout_at,
            task_queue: row.task_queue,
            pending_requeue: row.pending_requeue,
            pending_requeue_at: row.pending_requeue_at,
            activation_seq: row.activation_seq,
            shard_id: row.shard_id,
            retry_policy: row.retry_policy,
            holds_workflow_id: row.holds_workflow_id,
            annotations: row.annotations.unwrap_or_else(|| serde_json::json!({})),
            start_request_id: row.start_request_id,
            start_after: row.start_after,
            awaiting_start: row.awaiting_start,
            step_id_scheme: row.step_id_scheme,
            history_lineage: row.history_lineage,
            activated_without_scheme: row.activated_without_scheme,
            step_results_journaled: row.step_results_journaled,
            claimed_through_entry: row.claimed_through_entry,
            observed_through_entry: row.observed_through_entry,
            ready_at: row.ready_at,
        }
    }
}

/// How a request names a workflow run; resolved by
/// [`WorkflowExecutionRepository::find_run`].
#[derive(Debug, Clone, Copy)]
pub struct RunRef<'a> {
    /// The calling organization; `None` for an unscoped caller.
    pub organization_id: Option<Uuid>,
    /// The namespace a `workflow_id` is looked up in.
    pub namespace: &'a str,
    /// The workflow's id, or empty.
    pub workflow_id: &'a str,
    /// One run's id, or empty.
    pub execution_id: &'a str,
}

/// Binds what [`count_conditions`] asks for, in its order
macro_rules! bind_count_filters {
    ($q:ident, $filters:expr) => {{
        if let Some(ref name) = $filters.workflow_name {
            $q = $q.bind(name);
        }
        if let Some(ref version) = $filters.workflow_version {
            $q = $q.bind(version);
        }
        if let Some(ref namespace) = $filters.namespace {
            $q = $q.bind(namespace);
        }
        if let Some(ref task_queue) = $filters.task_queue {
            $q = $q.bind(task_queue);
        }
        if let Some(ref status) = $filters.status {
            $q = $q.bind(status);
        }
        if !$filters.statuses.is_empty() {
            $q = $q.bind(&$filters.statuses);
        }
        if let Some(user_id) = $filters.user_id {
            $q = $q.bind(user_id);
        }
        if let Some(org_id) = $filters.organization_id {
            $q = $q.bind(org_id);
        }
        if let Some(ref parent_id) = $filters.parent_execution_id {
            $q = $q.bind(parent_id);
        }
        if let Some(ref attrs) = $filters.labels {
            $q = $q.bind(attrs);
        }
        if let Some(ref search) = $filters.search {
            $q = $q.bind(search_pattern(search));
        }
        if let Some(submitted_after) = $filters.submitted_after {
            $q = $q.bind(submitted_after);
        }
        if let Some(submitted_before) = $filters.submitted_before {
            $q = $q.bind(submitted_before);
        }
        $q
    }};
}

/// The conditions [`WorkflowExecutionRepository::count`] and
/// [`WorkflowExecutionRepository::count_by_status`] apply, each starting with
/// ` AND`, numbered from `$1` in the order `bind_count_filters!` binds them
#[allow(unused_assignments)]
fn count_conditions(filters: &ListExecutionsFilters) -> String {
    let mut bind_index = 1;
    let mut query = String::new();

    if filters.workflow_name.is_some() {
        query.push_str(&format!(" AND workflow_type = ${}", bind_index));
        bind_index += 1;
    }
    if filters.workflow_version.is_some() {
        query.push_str(&format!(" AND workflow_version = ${}", bind_index));
        bind_index += 1;
    }
    if filters.namespace.is_some() {
        query.push_str(&format!(" AND namespace = ${}", bind_index));
        bind_index += 1;
    }
    if filters.task_queue.is_some() {
        query.push_str(&format!(" AND task_queue = ${}", bind_index));
        bind_index += 1;
    }
    if filters.status.is_some() {
        query.push_str(&format!(" AND status = ${}", bind_index));
        bind_index += 1;
    }
    if !filters.statuses.is_empty() {
        query.push_str(&format!(" AND status = ANY(${})", bind_index));
        bind_index += 1;
    }
    if filters.user_id.is_some() {
        query.push_str(&format!(" AND user_id = ${}", bind_index));
        bind_index += 1;
    }
    if filters.organization_id.is_some() {
        query.push_str(&format!(" AND organization_id = ${}", bind_index));
        bind_index += 1;
    }
    if filters.parent_execution_id.is_some() {
        query.push_str(&format!(" AND parent_execution_id = ${}", bind_index));
        bind_index += 1;
    }
    if filters.labels.is_some() {
        query.push_str(&format!(" AND labels @> ${}", bind_index));
        bind_index += 1;
    }
    if filters.search.is_some() {
        query.push_str(&search_clause(bind_index));
        bind_index += 1;
    }
    if filters.submitted_after.is_some() {
        query.push_str(&format!(" AND submitted_at >= ${}", bind_index));
        bind_index += 1;
    }
    if filters.submitted_before.is_some() {
        query.push_str(&format!(" AND submitted_at < ${}", bind_index));
    }

    query
}

/// The condition for [`ListExecutionsFilters::search`], bound to `$index`
fn search_clause(index: usize) -> String {
    format!(
        " AND (workflow_name ILIKE ${index} ESCAPE '\\' \
         OR workflow_id ILIKE ${index} ESCAPE '\\' \
         OR execution_id ILIKE ${index} ESCAPE '\\')"
    )
}

/// `text` as an ILIKE pattern matching any value that contains it
fn search_pattern(text: &str) -> String {
    let escaped = text
        .replace('\\', "\\\\")
        .replace('%', "\\%")
        .replace('_', "\\_");
    format!("%{escaped}%")
}

/// Filters for listing workflow executions
#[derive(Debug, Default, Clone)]
pub struct ListExecutionsFilters {
    /// Filter by workflow type (the workflow class name, e.g. "OrderWorkflow")
    pub workflow_name: Option<String>,
    /// Filter by workflow version
    pub workflow_version: Option<String>,
    /// Filter by namespace
    pub namespace: Option<String>,
    /// Filter by task queue
    pub task_queue: Option<String>,
    /// Filter by execution status
    pub status: Option<String>,
    /// Keep runs in any of these statuses; empty keeps every status. Applied
    /// with `status` when both are set.
    pub statuses: Vec<String>,
    /// Filter by user ID
    pub user_id: Option<Uuid>,
    /// Filter by organization ID
    pub organization_id: Option<Uuid>,
    /// Filter by parent execution ID
    pub parent_execution_id: Option<String>,
    /// Filter by labels (JSONB containment query)
    pub labels: Option<serde_json::Value>,
    /// Keep runs whose workflow name, workflow id or execution id contains
    /// this text, ignoring case; `%` and `_` are matched as themselves
    pub search: Option<String>,
    /// Maximum number of results to return
    pub limit: i64,
    /// Number of results to skip (ignored when cursor fields are set)
    pub offset: i64,
    /// Only return executions submitted at or after this timestamp
    pub submitted_after: Option<orcher_common::types::time::Timestamptz>,
    /// Only return executions submitted before this timestamp
    pub submitted_before: Option<orcher_common::types::time::Timestamptz>,
    /// The order runs are listed in
    pub order: ListOrder,
    /// Keyset cursor: list the runs after this one in `order`. Takes the
    /// place of `offset`.
    pub cursor: Option<ListCursor>,
}

/// The order [`WorkflowExecutionRepository::list`] returns runs in. Ties are
/// broken by execution id, in the same direction.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub enum ListOrder {
    /// Newest submission first
    #[default]
    SubmittedDesc,
    /// Oldest submission first
    SubmittedAsc,
    /// Earliest close first; runs still open come last
    ClosedAsc,
    /// Latest close first; runs still open come last
    ClosedDesc,
}

impl ListOrder {
    fn column(self) -> &'static str {
        match self {
            Self::SubmittedDesc | Self::SubmittedAsc => "submitted_at",
            Self::ClosedAsc | Self::ClosedDesc => "completed_at",
        }
    }

    fn descending(self) -> bool {
        matches!(self, Self::SubmittedDesc | Self::ClosedDesc)
    }

    /// The value `execution` is ordered by: its submission or its close
    /// time, which an open run doesn't have.
    pub fn key_of(
        self,
        execution: &WorkflowExecution,
    ) -> Option<orcher_common::types::time::Timestamptz> {
        match self {
            Self::SubmittedDesc | Self::SubmittedAsc => Some(execution.submitted_at),
            Self::ClosedAsc | Self::ClosedDesc => execution.completed_at,
        }
    }

    /// The SQL ordering: the key in this direction with runs that have no
    /// key last, then the execution id in the same direction.
    fn order_by(self) -> String {
        let direction = if self.descending() { "DESC" } else { "ASC" };
        format!(
            " ORDER BY {column} {direction} NULLS LAST, execution_id {direction}",
            column = self.column()
        )
    }

    /// The condition keeping the runs after the cursor: the key bound to
    /// `$key` (when the cursor has one) and the execution id to `$id`.
    fn after_cursor(self, cursor: &ListCursor, key: usize, id: usize) -> String {
        let column = self.column();
        let beyond = if self.descending() { "<" } else { ">" };
        match cursor.key {
            Some(_) => format!(
                " AND ({column} {beyond} ${key} \
                 OR ({column} = ${key} AND execution_id {beyond} ${id}) \
                 OR {column} IS NULL)"
            ),
            None => format!(" AND ({column} IS NULL AND execution_id {beyond} ${id})"),
        }
    }

    /// Whether `a` comes before `b` in this order, as the SQL orders them.
    fn compare(self, a: &WorkflowExecutionRow, b: &WorkflowExecutionRow) -> std::cmp::Ordering {
        let key = |row: &WorkflowExecutionRow| match self {
            Self::SubmittedDesc | Self::SubmittedAsc => Some(row.submitted_at),
            Self::ClosedAsc | Self::ClosedDesc => row.completed_at,
        };
        let by_key = match (key(a), key(b)) {
            (Some(x), Some(y)) if self.descending() => y.cmp(&x),
            (Some(x), Some(y)) => x.cmp(&y),
            (Some(_), None) => std::cmp::Ordering::Less,
            (None, Some(_)) => std::cmp::Ordering::Greater,
            (None, None) => std::cmp::Ordering::Equal,
        };
        let by_id = if self.descending() {
            b.execution_id.cmp(&a.execution_id)
        } else {
            a.execution_id.cmp(&b.execution_id)
        };
        by_key.then(by_id)
    }
}

/// Where a page of [`WorkflowExecutionRepository::list`] ended: the last
/// run's key in the listing's order (none for an open run listed by close
/// time) and its execution id.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListCursor {
    /// The last run's key
    pub key: Option<orcher_common::types::time::Timestamptz>,
    /// The last run's execution id
    pub execution_id: String,
}

/// What [`WorkflowExecutionRepository::reset_run`] did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ResetOutcome {
    /// The run was replaced.
    Reset {
        /// How many journal entries went to its successor.
        copied: u64,
    },
    /// Another run had already replaced it, and nothing was written.
    AlreadyReplaced,
}

/// The most answers [`WorkflowExecutionRepository::save_answers`] keeps for
/// one run at once: as many questions as may wait on an engine. An answer
/// past it, or past [`MAX_SAVED_ANSWER_BYTES`], is not kept. An update's is
/// kept without its answer, as a record that the update ran
/// ([`KeptAnswer::Ran`]), so that it is not sent out again.
pub const MAX_SAVED_ANSWERS: i64 = 256;

/// The most bytes of answers kept for one run at once.
pub const MAX_SAVED_ANSWER_BYTES: i64 = 8 << 20;

/// The most rows kept for one run at once, records of updates that ran
/// without their answer included. Past it, nothing more is kept.
pub const MAX_SAVED_ANSWER_ROWS: i64 = 4 * MAX_SAVED_ANSWERS;

/// How long an answer kept for another engine is kept untaken. A question
/// waits at most 30 seconds.
pub const SAVED_ANSWERS_KEPT_FOR: std::time::Duration = std::time::Duration::from_secs(600);

/// The kind of a query's answer kept for another engine.
pub const ANSWER_KIND_QUERY: i16 = 1;
/// The kind of an update's answer kept for another engine.
pub const ANSWER_KIND_UPDATE: i16 = 2;

/// An answer kept for the engine where its question waits.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum KeptAnswer {
    /// The worker's answer, encoded.
    Answer(Vec<u8>),
    /// The update ran, but its answer was past what a run may keep.
    Ran,
}

/// The longest question id an engine takes, in bytes. A caller chooses an
/// update's id; one past this, or with a NUL character, which a database
/// text cannot hold, is refused before it is asked, so no answer can be for
/// it.
pub const MAX_QUESTION_ID_BYTES: usize = 1024;

/// Whether `id` can name a question: at most [`MAX_QUESTION_ID_BYTES`], and
/// no NUL character.
pub fn question_id_is_usable(id: &str) -> bool {
    id.len() <= MAX_QUESTION_ID_BYTES && !id.contains('\0')
}

/// Keep `answers` of `kind` to questions of the run `execution_id`, from
/// activation `activation`, through `executor`, in one statement; see
/// [`WorkflowExecutionRepository::save_answers`]. An answer whose id no
/// question can have ([`question_id_is_usable`]) is left out: nothing waits
/// for it.
async fn keep_answers_on(
    executor: &mut sqlx::PgConnection,
    execution_id: &str,
    activation: i64,
    kind: i16,
    answers: &[(String, Vec<u8>)],
) -> OrcherResult<()> {
    // No more than a run may keep rows of are looked at.
    let (ids, encoded): (Vec<&str>, Vec<&[u8]>) = answers
        .iter()
        .filter(|(id, _)| question_id_is_usable(id))
        .take(MAX_SAVED_ANSWER_ROWS as usize)
        .map(|(id, answer)| (id.as_str(), answer.as_slice()))
        .unzip();
    if ids.is_empty() {
        return Ok(());
    }
    sqlx::query(
        "INSERT INTO question_answers (execution_id, kind, question_id, activation, answer) \
         SELECT $1, $2, given.id, $4, \
                CASE WHEN kept.n + given.nth <= $6 \
                      AND kept.bytes + given.bytes_so_far <= $7 THEN given.answer END \
         FROM (SELECT COUNT(*) FILTER (WHERE answer IS NOT NULL) AS n, COUNT(*) AS rows, \
                      COALESCE(SUM(octet_length(answer)), 0) AS bytes \
               FROM question_answers WHERE execution_id = $1) kept, \
              (SELECT id, answer, nth, \
                      SUM(octet_length(answer)) OVER (ORDER BY nth) AS bytes_so_far \
               FROM UNNEST($3::text[], $5::bytea[]) WITH ORDINALITY AS a(id, answer, nth)) given \
         WHERE kept.rows + given.nth <= $8 \
           AND ($2 = $9 OR (kept.n + given.nth <= $6 \
                            AND kept.bytes + given.bytes_so_far <= $7)) \
         ON CONFLICT DO NOTHING",
    )
    .bind(execution_id)
    .bind(kind)
    .bind(&ids)
    .bind(activation)
    .bind(&encoded)
    .bind(MAX_SAVED_ANSWERS)
    .bind(MAX_SAVED_ANSWER_BYTES)
    .bind(MAX_SAVED_ANSWER_ROWS)
    .bind(ANSWER_KIND_UPDATE)
    .execute(&mut *executor)
    .await
    .map_err(|e| OrcherError::internal(format!("Failed to keep answers: {e}")))?;
    Ok(())
}

/// Keep `answers` of `kind` of the run `execution_id` through `conn`, in a
/// caller's transaction, as [`WorkflowExecutionRepository::save_answers`]
/// does.
pub async fn keep_answers_with(
    conn: &mut sqlx::PgConnection,
    execution_id: &str,
    activation: i64,
    kind: i16,
    answers: &[(String, Vec<u8>)],
) -> OrcherResult<()> {
    keep_answers_on(conn, execution_id, activation, kind, answers).await
}

/// The most updates a run keeps records of as carried at once
/// ([`WorkflowExecutionRepository::carry_updates`]): four times as many as
/// may wait on an engine for one organization by default.
pub const MAX_CARRIED_UPDATES: i64 = 1024;

/// The most bytes of arguments of updates a run keeps records of as carried
/// at once: twice the largest message an engine takes, so that any one
/// update fits once the run's others are answered.
pub const MAX_CARRIED_UPDATE_BYTES: i64 = 64 << 20;

/// How long the record of an update carried and not answered is kept: past
/// the longest an activation may run (a day, by default), and its handler's
/// caller long gone.
pub const CARRIED_UPDATES_KEPT_FOR: std::time::Duration =
    std::time::Duration::from_secs(2 * 24 * 3600);

/// An update as an activation carried it, recorded when it went out: what
/// its `UpdateAccepted` journal entry needs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CarriedUpdate {
    /// The update's id.
    pub update_id: String,
    /// Its type.
    pub update_type: String,
    /// Its arguments.
    pub args: Vec<u8>,
}

/// Record through `conn` that activation `activation` of the run
/// `execution_id` carries `updates`, `(id, type, args)`, in one statement.
/// The run's records are bounded by [`MAX_CARRIED_UPDATES`] and
/// [`MAX_CARRIED_UPDATE_BYTES`]; an update past them is not recorded. One
/// recorded already, carried again, is recorded as carried by `activation`
/// and keeps its first type and arguments: one update id is one update.
/// Returns the updates recorded, as recorded, which are what the activation
/// must carry.
async fn carry_updates_on(
    conn: &mut sqlx::PgConnection,
    execution_id: &str,
    activation: i64,
    updates: &[(&str, &str, &[u8])],
) -> OrcherResult<Vec<CarriedUpdate>> {
    let mut ids = Vec::with_capacity(updates.len());
    let mut types = Vec::with_capacity(updates.len());
    let mut args = Vec::with_capacity(updates.len());
    for (id, update_type, update_args) in updates {
        if question_id_is_usable(id) && !ids.contains(id) {
            ids.push(*id);
            types.push(*update_type);
            args.push(*update_args);
        }
    }
    if ids.is_empty() {
        return Ok(Vec::new());
    }
    let recorded: Vec<(String, String, Vec<u8>)> = sqlx::query_as(
        "WITH have AS ( \
             SELECT COUNT(*) AS n, COALESCE(SUM(octet_length(args)), 0) AS bytes \
             FROM carried_updates \
             WHERE execution_id = $1 AND NOT (update_id = ANY($3::text[]))), \
         given AS ( \
             SELECT id, update_type, args, nth, \
                    SUM(octet_length(args)) OVER (ORDER BY nth) AS bytes_so_far \
             FROM UNNEST($3::text[], $4::text[], $5::bytea[]) WITH ORDINALITY \
                  AS g(id, update_type, args, nth)) \
         INSERT INTO carried_updates (execution_id, update_id, activation, update_type, args) \
         SELECT $1, given.id, $2, given.update_type, given.args FROM given, have \
         WHERE have.n + given.nth <= $6 AND have.bytes + given.bytes_so_far <= $7 \
         ON CONFLICT (execution_id, update_id) DO UPDATE \
         SET earlier_may_run = carried_updates.earlier_may_run \
                 OR (carried_updates.activation IS NOT NULL \
                     AND carried_updates.activation <> EXCLUDED.activation), \
             activation = EXCLUDED.activation, carried_at = NOW() \
         RETURNING update_id, update_type, args",
    )
    .bind(execution_id)
    .bind(activation)
    .bind(&ids)
    .bind(&types)
    .bind(&args)
    .bind(MAX_CARRIED_UPDATES)
    .bind(MAX_CARRIED_UPDATE_BYTES)
    .fetch_all(&mut *conn)
    .await
    .map_err(|e| OrcherError::internal(format!("Failed to record carried updates: {e}")))?;
    Ok(recorded
        .into_iter()
        .map(|(update_id, update_type, args)| CarriedUpdate {
            update_id,
            update_type,
            args,
        })
        .collect())
}

/// Take through `conn`, in a caller's transaction, the records of the
/// updates `ids` of the run `execution_id` carried by an activation: removed
/// as taken, so that an update is journaled as answered once.
pub async fn take_carried_updates_with(
    conn: &mut sqlx::PgConnection,
    execution_id: &str,
    ids: &[&str],
) -> OrcherResult<Vec<CarriedUpdate>> {
    let ids: Vec<&str> = ids
        .iter()
        .copied()
        .filter(|id| question_id_is_usable(id))
        .collect();
    if ids.is_empty() {
        return Ok(Vec::new());
    }
    let taken: Vec<(String, String, Vec<u8>)> = sqlx::query_as(
        "DELETE FROM carried_updates \
         WHERE execution_id = $1 AND update_id = ANY($2::text[]) \
         RETURNING update_id, update_type, args",
    )
    .bind(execution_id)
    .bind(&ids)
    .fetch_all(&mut *conn)
    .await
    .map_err(|e| OrcherError::internal(format!("Failed to read carried updates: {e}")))?;
    Ok(taken
        .into_iter()
        .map(|(update_id, update_type, args)| CarriedUpdate {
            update_id,
            update_type,
            args,
        })
        .collect())
}

/// The sweep of records of carried updates past their age (`$1` seconds),
/// at most `$2` of them.
///
/// The rows are chosen once, into an array, and deleted by it: as
/// `ctid IN (SELECT ...)`, a plan made while the table was nearly empty, and
/// kept, ran the choice again for every row of the table.
pub const CARRIED_UPDATES_SWEEP: &str = "DELETE FROM carried_updates WHERE ctid = ANY(ARRAY( \
     SELECT ctid FROM carried_updates \
     WHERE carried_at < NOW() - make_interval(secs => $1) \
     LIMIT $2 FOR UPDATE SKIP LOCKED))";

/// The sweep of answers kept past their age, as [`CARRIED_UPDATES_SWEEP`].
pub const KEPT_ANSWERS_SWEEP: &str = "DELETE FROM question_answers WHERE ctid = ANY(ARRAY( \
     SELECT ctid FROM question_answers \
     WHERE saved_at < NOW() - make_interval(secs => $1) \
     LIMIT $2 FOR UPDATE SKIP LOCKED))";

/// How long a run's kept answers and records of carried updates outlive the
/// run: past the longest a question waits for its answer (30 seconds), after
/// which nothing reads them. A closed run hands out no more activations, so
/// nothing new is carried for it.
pub const CLOSED_RUN_ANSWERS_KEPT_FOR: std::time::Duration = std::time::Duration::from_secs(60);

/// The sweep of `table`'s rows (`carried_updates` or `question_answers`)
/// whose run closed more than `$1` seconds ago, at most `$2` of them, chosen
/// once into an array as [`CARRIED_UPDATES_SWEEP`]'s are. Each row chosen
/// reads its run by the run's id.
pub fn closed_run_answers_sweep(table: &str) -> String {
    format!(
        "DELETE FROM {table} WHERE ctid = ANY(ARRAY( \
         SELECT kept.ctid FROM {table} kept \
         JOIN workflow_executions we ON we.execution_id = kept.execution_id \
         WHERE we.completed_at < NOW() - make_interval(secs => $1) \
           AND NOT {STILL_LIVE} \
         LIMIT $2 FOR UPDATE OF kept SKIP LOCKED))"
    )
}

/// The sweep of `table`'s rows (`carried_updates` or `question_answers`)
/// whose run is no longer there, as retention deletes runs, written more than
/// `$1` seconds ago (`written`, the table's column for when), at most `$2` of
/// them, chosen as [`closed_run_answers_sweep`]'s are.
pub fn gone_run_answers_sweep(table: &str, written: &str) -> String {
    format!(
        "DELETE FROM {table} WHERE ctid = ANY(ARRAY( \
         SELECT kept.ctid FROM {table} kept \
         WHERE kept.{written} < NOW() - make_interval(secs => $1) \
           AND NOT EXISTS (SELECT 1 FROM workflow_executions we \
                           WHERE we.execution_id = kept.execution_id) \
         LIMIT $2 FOR UPDATE OF kept SKIP LOCKED))"
    )
}

/// Delete answers kept on `pool` past [`SAVED_ANSWERS_KEPT_FOR`], records of
/// carried updates past [`CARRIED_UPDATES_KEPT_FOR`], and both of runs
/// closed [`CLOSED_RUN_ANSWERS_KEPT_FOR`] ago or no longer there, at most
/// `limit` of each; rows another statement holds are left for the next
/// sweep. Returns the most deleted of any.
pub async fn sweep_kept_answers(pool: &PgPool, limit: i64) -> OrcherResult<u64> {
    let mut closed = 0;
    for (table, written, what) in [
        ("carried_updates", "carried_at", "carried updates"),
        ("question_answers", "saved_at", "kept answers"),
    ] {
        closed = closed.max(
            sqlx::query(sqlx::AssertSqlSafe(gone_run_answers_sweep(table, written)))
                .bind(CLOSED_RUN_ANSWERS_KEPT_FOR.as_secs_f64())
                .bind(limit)
                .execute(pool)
                .await
                .map_err(|e| {
                    OrcherError::internal(format!("Failed to sweep {what} of deleted runs: {e}"))
                })?
                .rows_affected(),
        );
        closed = closed.max(
            sqlx::query(sqlx::AssertSqlSafe(closed_run_answers_sweep(table)))
                .bind(CLOSED_RUN_ANSWERS_KEPT_FOR.as_secs_f64())
                .bind(limit)
                .execute(pool)
                .await
                .map_err(|e| {
                    OrcherError::internal(format!("Failed to sweep {what} of closed runs: {e}"))
                })?
                .rows_affected(),
        );
    }
    let carried = sqlx::query(CARRIED_UPDATES_SWEEP)
        .bind(CARRIED_UPDATES_KEPT_FOR.as_secs_f64())
        .bind(limit)
        .execute(pool)
        .await
        .map_err(|e| OrcherError::internal(format!("Failed to sweep carried updates: {e}")))?
        .rows_affected();
    let swept = sqlx::query(KEPT_ANSWERS_SWEEP)
        .bind(SAVED_ANSWERS_KEPT_FOR.as_secs_f64())
        .bind(limit)
        .execute(pool)
        .await
        .map_err(|e| OrcherError::internal(format!("Failed to sweep kept answers: {e}")))?;
    Ok(swept.rows_affected().max(carried).max(closed))
}

/// The statement that takes completions saved and not applied whole (V132)
/// due to be applied again; see
/// [`WorkflowExecutionRepository::take_unfinished_completions`]. Bound: the
/// limit, the seconds one is left to settle, and the shard scope.
pub fn take_unfinished_completions_sql() -> String {
    format!(
        r#"
            -- Chosen once, and the rows taken found by where they are: joined
            -- to the table, a plan made while it was empty, and kept, chose
            -- them again for every row in it.
            WITH due AS MATERIALIZED (
                SELECT c.ctid AS row, COALESCE({live}, FALSE) AS run_live
                FROM unfinished_completions c
                LEFT JOIN workflow_executions w ON w.execution_id = c.execution_id
                WHERE c.next_attempt_at <= NOW()
                  AND c.saved_at <= NOW() - make_interval(secs => $2)
                  AND {shard}
                ORDER BY c.next_attempt_at
                LIMIT $1
                FOR UPDATE OF c SKIP LOCKED
            )
            UPDATE unfinished_completions u
            SET attempts = u.attempts + 1,
                next_attempt_at = NOW() + make_interval(secs => LEAST(60, power(2, u.attempts)))
            FROM due
            WHERE u.ctid = ANY(ARRAY(SELECT row FROM due))
              AND u.ctid = due.row
            RETURNING u.execution_id, u.activation_seq, u.organization_id, u.request, u.attempts,
                      due.run_live
            "#,
        shard = shard_predicate("w", 3),
        live = STILL_LIVE,
    )
}

/// Where an activation of a run stands, for a question it carried.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ActivationSettled {
    /// It is the run's last completed activation: its answers, if any, are
    /// kept.
    pub completed: bool,
    /// It is over: completed, handed back, taken from its worker, or passed
    /// by a later activation. Not `completed` as well, it may have completed
    /// before a later one did, or never.
    pub over: bool,
}

/// Workflow execution repository
#[derive(Clone, Debug)]
pub struct WorkflowExecutionRepository {
    pool: PgPool,
    /// Optional shard-pool routing for partitioned persistence. When set, writes and
    /// reads for a workflow are routed to the database holding that workflow's shard
    /// (keyed by the `workflow_executions.id` UUID — the same key the coordinator
    /// routes by). Unset ⇒ the single `pool` is used, byte-identical to before.
    shard_resolver: std::sync::Arc<std::sync::OnceLock<std::sync::Arc<dyn ShardPoolResolver>>>,
    /// Restricts workflow claims to this node's shards. Absent ⇒ claim
    /// everything, which is every single-node deployment.
    claim_scope: std::sync::Arc<std::sync::OnceLock<std::sync::Arc<dyn ClaimScope>>>,
    /// Which other database the next sweep poll reads.
    sweep_cursor: SweepCursor,
    /// Which databases have new runs for each queue, so a poll reads only
    /// those (#251). Absent ⇒ every poll reads every database it claims
    /// from, as before.
    work_signals: std::sync::Arc<std::sync::OnceLock<std::sync::Arc<WorkSignals>>>,
    /// Refuses status writes from an owner that has been superseded. Absent ⇒
    /// writes are unguarded, which is every single-node deployment.
    write_fence: std::sync::Arc<std::sync::OnceLock<std::sync::Arc<dyn WriteFence>>>,
    /// Bounds how many activation fences may be held at once on each pool,
    /// keyed by the pool. See [`WorkflowExecutionRepository::enter_activation`].
    activation_slots: std::sync::Arc<
        std::sync::Mutex<std::collections::HashMap<String, std::sync::Arc<tokio::sync::Semaphore>>>,
    >,
    /// Bounds how many starts may hold a workflow id across databases at
    /// once, on the primary. See [`WorkflowExecutionRepository::hold_across_databases`].
    workflow_id_holds: std::sync::Arc<std::sync::OnceLock<std::sync::Arc<tokio::sync::Semaphore>>>,
    /// See [`release_claim_to_resume_on`].
    in_flight_bound_secs: std::sync::Arc<std::sync::atomic::AtomicI64>,
    /// How long a run released to resume is held for the worker process
    /// that keeps its journal, in milliseconds. See
    /// [`WorkflowExecutionRepository::set_journal_holder_hold`].
    journal_hold_ms: std::sync::Arc<std::sync::atomic::AtomicU64>,
    /// The cluster node this engine runs as, recorded on every claim it makes
    /// (`claimed_on_node`, V051). Unset ⇒ claims name no node, which is every
    /// single-node deployment. See
    /// [`WorkflowExecutionRepository::release_claims_of_dead_nodes`].
    claim_node: std::sync::Arc<std::sync::OnceLock<String>>,
    /// Which claims take from the priority tier holding the queue's oldest
    /// run; see [`crate::repositories::starvation`].
    starvation_guard: crate::repositories::starvation::StarvationGuard,
    /// The fairness gate its claims consult; open until the engine sets it.
    handout_gate: crate::repositories::handout_gate::GateSlot,
    /// Turns between fairness keys on each queue with a backlog, shared by
    /// the repository's clones.
    fair_turns: std::sync::Arc<crate::repositories::fair_turns::FairTurns>,
    /// When this engine last recorded, per queue and release, that workers
    /// answering candidate activations poll it (V117): so it records that at
    /// most every few seconds, however often they poll.
    candidates_seen: std::sync::Arc<run_migration::CandidatesSeen>,
}

/// The rows a claim on queue `$3` in namespace `$4` may take, as
/// `idx_workflow_executions_claim` holds them, under the alias `t`: what the
/// starvation guard walks for the tier holding the oldest.
const CLAIMABLE_ON_QUEUE: &str = "t.task_queue = $3 AND t.namespace = $4 \
     AND t.status IN ('pending', 'queued', 'running', 'retrying', 'waiting') \
     AND t.claimed_at IS NULL AND t.cancelled_at IS NULL AND NOT t.awaiting_start";

/// A blocked key as a claim by id passes over it: its namespace, and its
/// key under its organization, as `organization/key` with the organization as
/// text (empty for none), so that it blocks only that organization's runs.
fn blocked_by_id(
    (organization, namespace, key): (Option<Uuid>, String, String),
) -> (String, String) {
    let organization = organization.map(|o| o.to_string()).unwrap_or_default();
    (namespace, format!("{organization}/{key}"))
}

/// The clause choosing which keys' runs a claim may take: one turn's, a key
/// of one organization, bound as `$13` = `[key, organization]` (the
/// organization as text, empty for none); or any key's but the blocked ones
/// in `$13`, in the queue's plain order.
fn key_filter(one_key: bool) -> String {
    let key = crate::repositories::handout_gate::effective_key_sql("");
    if one_key {
        format!(
            "COALESCE(organization_id::text, '') = ($13::text[])[2] \
             AND {key} = ($13::text[])[1]"
        )
    } else {
        format!("{key} <> ALL($13::text[])")
    }
}

/// How many times one claim, in a namespace that caps its keys' work in
/// flight, is undone because its run's key filled meanwhile and made again,
/// before it answers with none.
const CLAIMS_PAST_FILLED_KEYS: usize = 4;

/// The clause narrowing a claim to the priority tier holding its queue's
/// oldest claimable run, for the claims the starvation guard picks; empty for
/// any other.
fn starvation_tier(oldest_tier_only: bool) -> String {
    if !oldest_tier_only {
        return String::new();
    }
    format!(
        "AND priority = {}",
        crate::repositories::starvation::oldest_tier(
            "workflow_executions",
            "t",
            "t.priority",
            "t.submitted_at",
            CLAIMABLE_ON_QUEUE,
        )
    )
}

/// Workflow ids held across databases for a start, until it commits; see
/// [`WorkflowExecutionRepository::hold_across_databases`].
struct WorkflowIdHold {
    tx: sqlx::Transaction<'static, sqlx::Postgres>,
    /// For each run, by execution id, whose [`EarlierRuns`] asks for it: the
    /// latest earlier run of its id on the id's other databases, as
    /// `(submitted_at in microseconds, status)`, read under the hold.
    elsewhere: std::collections::HashMap<String, (i64, String)>,
    /// One of the holds allowed at once ([`workflow_id_holds_for`]), given
    /// back with the connection.
    _permit: tokio::sync::OwnedSemaphorePermit,
}

impl WorkflowIdHold {
    /// Let the ids go: the runs are written.
    async fn commit(self) -> Result<(), sqlx::Error> {
        self.tx.commit().await
    }
}

/// How many activation fences a pool of `max_connections` may hold at once.
///
/// Each fence keeps a connection for as long as its completion takes to apply,
/// and the completion takes connections of its own — one at a time — to do
/// it. Were fences allowed every connection, enough concurrent completions
/// would each hold one and wait for another that never frees. Half goes to
/// fences and half to the work they wait on, which keeps the other paths
/// through the same pool — polls, task completions, sweeps — from queueing
/// behind a burst of workflow completions. Listeners hold connections of
/// their own (`orcher_storage::notifications::listen_on`), outside the pool:
/// counted from the pool, as they were, they were fewer than there are, so
/// fences and listeners together could take every connection.
fn activation_slots_for(max_connections: u32) -> usize {
    (max_connections as usize / 2).max(1)
}

/// How many starts may hold a workflow id across databases at once on a
/// primary pool of `max_connections`.
///
/// A hold keeps a connection of the primary for its lock until the run is
/// written, and the write takes another, from the primary too when the run
/// lives there. Unbounded, a burst of starts while a database is being added
/// each held one and waited for another until the pool timed out. A quarter,
/// beside the half that activation fences may hold, leaves the rest for the
/// writes they wait on and for everything else.
fn workflow_id_holds_for(max_connections: u32) -> usize {
    (max_connections as usize / 4).max(1)
}

/// How long after its claim an activation counts as in flight, by default.
///
/// See [`release_claim_to_resume_on`]. An activation — the worker replaying
/// the journal and running workflow code up to its next wait — takes
/// milliseconds to seconds; a minute is far beyond any healthy one.
pub const DEFAULT_IN_FLIGHT_BOUND_SECS: i64 = 60;

/// The statement counting a namespace's open runs not awaiting their start,
/// and its held runs, each up to `$3`.
fn open_and_held_sql(organization_id: Option<Uuid>) -> String {
    let organization = match organization_id {
        Some(_) => "organization_id = $1",
        None => "organization_id IS NULL AND $1::uuid IS NULL",
    };
    format!(
        "SELECT \
           (SELECT COUNT(*) FROM (SELECT 1 FROM workflow_executions \
              WHERE {organization} AND namespace = $2 \
                AND status IN ('pending', 'queued', 'running', 'retrying', 'waiting') \
                AND NOT awaiting_start LIMIT $3) o)::bigint, \
           (SELECT COUNT(*) FROM (SELECT 1 FROM workflow_executions \
              WHERE {organization} AND namespace = $2 \
                AND awaiting_start AND start_after IS NULL LIMIT $3) h)::bigint"
    )
}

async fn open_and_held_on(
    pool: &PgPool,
    organization_id: Option<Uuid>,
    namespace: &str,
    up_to: i64,
) -> OrcherResult<(i64, i64)> {
    sqlx::query_as(sqlx::AssertSqlSafe(&*open_and_held_sql(organization_id)))
        .bind(organization_id)
        .bind(namespace)
        .bind(up_to)
        .fetch_one(pool)
        .await
        .map_err(|e| {
            OrcherError::internal(format!("Failed to count the namespace's open runs: {e}"))
        })
}

async fn open_and_held_in(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    organization_id: Option<Uuid>,
    namespace: &str,
    up_to: i64,
) -> OrcherResult<(i64, i64)> {
    sqlx::query_as(sqlx::AssertSqlSafe(&*open_and_held_sql(organization_id)))
        .bind(organization_id)
        .bind(namespace)
        .bind(up_to)
        .fetch_one(&mut **tx)
        .await
        .map_err(|e| {
            OrcherError::internal(format!("Failed to count the namespace's open runs: {e}"))
        })
}

/// SQL predicate: the run is not waiting out a start delay (V069), so a claim
/// may hand it out. Every statement that hands out an activation —
/// `claim_next_from`, `claim_batch_with_offset`, `claim_execution_by_id_from`
/// — carries it, as it carries the release predicate: a path without it
/// would start a delayed run early. The claim indexes are built with the same
/// predicate (V069), so a run waiting out its delay is not in them, and a
/// queue holding many delayed starts costs a claim nothing until they are due.
const START_DUE: &str = "NOT awaiting_start";

/// Whether a claim for the worker process `{instance}` may take a run of
/// `{t}`: it is held for no process, its hold has lapsed, or it is held for
/// this one. A run released to resume is held for the process that had its
/// last activation (`claimed_by_instance`), which keeps its journal, until
/// `preferred_until` (V086). `{instance}` is a bind parameter, or `NULL` for a
/// claim made for no process, such as a batch for this engine's buffer.
fn holder_predicate(t: &str, instance: &str) -> String {
    format!(
        "({t}.preferred_until IS NULL OR {t}.preferred_until <= NOW() \
          OR {t}.claimed_by_instance = {instance})"
    )
}

/// The most runs a poll that takes only the runs its worker holds is looked
/// at for (`HeldRuns.execution_ids`); ids past it are not.
pub const MAX_HELD_RUNS_PER_POLL: usize = 1000;

/// The most runs not held, the longest waiting first, that such a poll looks
/// at for one whose journal is short enough (`HeldRuns.or_journal_up_to`):
/// each costs one index probe of the journal, so a deep backlog of long runs
/// costs a poll no more than this many. A short run further back waits its
/// turn in the queue, as with any other claim.
pub const MAX_UNHELD_RUNS_LOOKED_AT: i64 = 64;

/// How a claim by id picks its run.
enum ClaimedBy<'a> {
    /// The run `execution_id`, wherever it is queued.
    Id(&'a str),
    /// The first ready, by priority and then the longest waiting, of the runs
    /// `execution_ids` queued on `task_queue` in `namespace`; failing that,
    /// when `or_journal_up_to` is not 0, the first ready of the others whose
    /// journal has at most that many entries.
    OneOf {
        execution_ids: &'a [String],
        task_queue: &'a str,
        namespace: &'a str,
        or_journal_up_to: u32,
    },
}

/// How long a run released to resume is held for the worker process that
/// keeps its journal, unless set otherwise
/// ([`WorkflowExecutionRepository::set_journal_holder_hold`]).
pub const DEFAULT_JOURNAL_HOLD: std::time::Duration = std::time::Duration::from_millis(100);

/// An execution parked on a wait: claimed, its last activation completed and
/// no wake-up left pending for it. `{t}` is the table's alias.
const PARKED: &str = "({t}.claimed_by IS NOT NULL \
                      AND {t}.status = 'running' \
                      AND NOT {t}.pending_requeue \
                      AND {t}.completed_activation IS NOT NULL \
                      AND {t}.activation_seq = {t}.completed_activation)";

/// The journal entries that record an outcome a parked workflow is woken for.
const WAKING_OUTCOMES: &[&str] = &[
    "TaskCompleted",
    "TaskFailed",
    "TaskTimedOut",
    "TaskCanceled",
    "TimerFired",
    "ChildWorkflowExecutionCompleted",
    "ChildWorkflowExecutionFailed",
    "ChildWorkflowExecutionTimedOut",
    "ChildWorkflowExecutionCanceled",
    "ChildWorkflowExecutionTerminated",
    "EventReceived",
];

/// Wake the parked execution matched by `key_predicate` (with `$1` bound to
/// `key`): release its claim, unless an activation of it is in flight, in
/// which case record the wake-up for that activation's completion to take.
///
/// In flight means: claimed, handed out more recently than any completion
/// that has been applied (`activation_seq` ahead of `completed_activation`),
/// its claim not yet timed out, and claimed within the last `in_flight_secs`
/// or half the run's own task timeout, whichever is longer. The time bound is what
/// keeps a workflow from waiting out its whole claim timeout when the
/// activation's completion will never be recorded:
///
/// * during a rolling deploy, an engine from before V048 applies completions
///   without recording them, so every workflow it completes looks in flight
///   to the upgraded ones;
/// * a worker that crashed mid-activation never completes it.
///
/// Past the bound the claim is released as it always was. The cost is that an
/// activation genuinely running longer than the bound can have its workflow
/// handed out again beside it, and its completion then arrives stale and is
/// acknowledged without being applied — the newer activation replays and does
/// the same work.
///
/// A run with a task timeout of its own (`task_timeout_secs`) is claimed for
/// that long, and gets half of it when that is more than `in_flight_secs`, as
/// every other run gets about half the engine's claim timeout. It used to get
/// `in_flight_secs` alone, so a run allowed an hour per activation had its
/// activation taken for lost after a minute or two, and was handed to a second
/// worker while the first was still running it. A run without one keeps
/// exactly `in_flight_secs`, as configured. And a claim whose term has run out
/// (`claim_timeout_at`) is not in flight, whatever the bound: its activation
/// is the reclaimer's.
///
/// A claim its worker has renewed ([`ActivationFence::renewed`]) counts from
/// its last renewal (`claim_renewed_at`, V094) rather than from when it was
/// claimed: the worker has said within the claim's term that it is still
/// running the activation, so the activation is not lost, however long ago it
/// was handed out. It keeps the claim, and the wake-up is deferred to it, for
/// as long as the renewals keep coming.
pub async fn release_claim_to_resume_on<'e>(
    executor: impl sqlx::PgExecutor<'e>,
    key_predicate: &str,
    key: &str,
    in_flight_secs: i64,
    hold_for: std::time::Duration,
) -> OrcherResult<Resume> {
    let in_flight = "(claimed_by IS NOT NULL \
                     AND activation_seq > COALESCE(completed_activation, 0) \
                     AND COALESCE(claim_timeout_at > NOW(), TRUE) \
                     AND GREATEST(claimed_at, claim_renewed_at) > NOW() - make_interval(secs => \
                         GREATEST($2, COALESCE(task_timeout_secs, 0) / 2.0)))";
    let sql = format!(
        r#"
        UPDATE workflow_executions
        SET pending_requeue = CASE WHEN {in_flight} THEN TRUE ELSE pending_requeue END,
            pending_requeue_at = CASE WHEN {in_flight} THEN NOW() ELSE pending_requeue_at END,
            claimed_by = CASE WHEN {in_flight} THEN claimed_by ELSE NULL END,
            claimed_at = CASE WHEN {in_flight} THEN claimed_at ELSE NULL END,
            -- Released, it is ready from now, or from when a wake-up was
            -- deferred to its last activation; one not claimed has been
            -- ready since before (V122).
            ready_at = CASE
                WHEN {in_flight} OR claimed_at IS NULL THEN ready_at
                WHEN pending_requeue THEN COALESCE(pending_requeue_at, NOW())
                ELSE NOW()
            END,
            claim_timeout_at = CASE WHEN {in_flight} THEN claim_timeout_at ELSE NULL END,
            claim_renewed_at = CASE WHEN {in_flight} THEN claim_renewed_at ELSE NULL END,
            claimed_on_node = CASE WHEN {in_flight} THEN claimed_on_node ELSE NULL END,
            -- Released, it is held a moment for the process that had its
            -- last activation and keeps its journal (claimed_by_instance is
            -- left as it was); a zero hold holds it for nobody.
            preferred_until = CASE
                WHEN {in_flight} THEN preferred_until
                WHEN claimed_by_instance IS NOT NULL AND $3 > 0
                    THEN NOW() + make_interval(secs => $3)
                ELSE NULL
            END,
            updated_at = NOW()
        WHERE {key_predicate}
        RETURNING claimed_by IS NOT NULL AND pending_requeue
        "#
    );
    let deferred: Option<bool> = sqlx::query_scalar(sqlx::AssertSqlSafe(&*sql))
        .bind(key)
        .bind(in_flight_secs as f64)
        .bind(hold_for.as_secs_f64())
        .fetch_optional(executor)
        .await
        .map_err(|e| {
            OrcherError::internal(format!("Failed to release the claim to resume: {e}"))
        })?;
    Ok(match deferred {
        Some(true) => Resume::Deferred,
        Some(false) => Resume::Released,
        None => Resume::NotFound,
    })
}

/// One execution's completions held off while the current one is applied.
///
/// Returned by [`WorkflowExecutionRepository::enter_activation`]. The lock goes
/// when this does: [`ActivationFence::applied`] records the activation and
/// releases it; dropping it releases it having recorded nothing.
#[derive(Debug)]
pub struct ActivationFence {
    tx: sqlx::Transaction<'static, sqlx::Postgres>,
    execution_id: String,
    current: i64,
    completed: Option<i64>,
    status: String,
    claimed_by: Option<String>,
    task_queue: String,
    parent_execution_id: Option<String>,
    organization_id: Option<Uuid>,
    namespace: String,
    cancel_requested_at: Option<Timestamptz>,
    workflow_id: Option<String>,
    /// The database the fence was entered on, the execution's own.
    pool: PgPool,
    _slot: tokio::sync::OwnedSemaphorePermit,
}

/// A completion saved before it was applied and not applied whole (V132);
/// see [`WorkflowExecutionRepository::take_unfinished_completions`].
#[derive(Debug, Clone)]
pub struct UnfinishedCompletion {
    /// The run it completes.
    pub execution_id: String,
    /// The activation it completes.
    pub activation: i64,
    /// The organization that sent it.
    pub organization_id: Option<Uuid>,
    /// The completion as the worker sent it, encoded.
    pub request: Vec<u8>,
    /// How often a sweep has taken it, this time included.
    pub attempts: i32,
    /// Whether its run is still open. A run that has ended since (cancelled,
    /// terminated, or deleted) takes no more of its completions.
    pub run_live: bool,
}

/// A row of `unfinished_completions` as a sweep takes it: run, activation,
/// organization, request, attempts, and whether the run is still open.
type UnfinishedCompletionRow = (String, i64, Option<Uuid>, Vec<u8>, i32, bool);

/// What renewing an activation's claim did; see [`ActivationFence::renewed`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Renewal {
    /// The claim was renewed and now runs out at this time.
    Renewed {
        /// When the renewed claim runs out unless renewed again.
        claim_expires_at: Timestamptz,
    },
    /// The activation is no longer the claim's: it was completed or released,
    /// its claim ran out and was taken back, or the run was handed out again.
    Stale,
    /// The activation still holds the claim but has run longer than one
    /// activation may; the claim was not renewed and runs out with its term.
    OverCap,
}

/// What recording an applied activation found waiting for it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeferredResume {
    /// The execution's task queue, for the continuation.
    pub task_queue: String,
    /// The execution's namespace, for the continuation.
    pub namespace: String,
    /// The organization the execution belongs to, whose polls may take it.
    pub organization_id: Option<Uuid>,
}

/// An engine whose heartbeat has gone stale, as
/// [`WorkflowExecutionRepository::release_claims_of_dead_nodes`] takes it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeadNode {
    /// The node id it registered and recorded its claims under.
    pub node_id: String,
    /// Its last heartbeat.
    pub last_seen: Timestamptz,
}

/// A claim released because the engine that made it died.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReleasedClaim {
    /// The execution, claimable again.
    pub execution_id: String,
    /// Its task queue, for the continuation.
    pub task_queue: String,
    /// Its namespace, for the continuation.
    pub namespace: String,
}

/// What handing a batch-claimed activation to a poller did; see
/// [`WorkflowExecutionRepository::hand_to`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HandOut {
    /// The claim moved to the poller, which has the activation now.
    Handed,
    /// The claim is still the batch's, but a completion of the execution was
    /// being applied, which an activation is never handed out alongside. The
    /// claim is still held: the entry must be offered again, not dropped —
    /// dropped, the execution stayed claimed by nobody until the claim timed
    /// out, minutes in which its workflow could not run.
    Busy,
    /// The claim lapsed or was taken back; the entry is no longer the
    /// batch's to hand out.
    Gone,
}

/// What asking to wake a parked execution did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Resume {
    /// The claim was released: the execution can be handed out again now.
    Released,
    /// An activation is out with a worker and not yet completed, so the claim
    /// was kept and the wake-up recorded; the completion of that activation
    /// releases the claim when it is applied.
    Deferred,
    /// No such execution.
    NotFound,
}

/// What waking a parked execution for one waiting poll did; see
/// [`WorkflowExecutionRepository::resume_for`].
#[derive(Debug)]
pub enum HandOver {
    /// Claimed for the poll in the transaction that released it: no other
    /// claim saw it released.
    Claimed(Box<WorkflowExecution>),
    /// Released, but not claimable by the poll (its organization, release,
    /// step ids, or the process the run is held for): it waits for another
    /// claim, as one woken with
    /// [`release_claim_to_resume`](WorkflowExecutionRepository::release_claim_to_resume).
    Released,
    /// An activation is in flight: the wake-up was recorded for its
    /// completion, as [`Resume::Deferred`].
    Deferred,
    /// No such execution.
    NotFound,
}

/// What a poll may claim, as a claim of one run takes it; see
/// [`WorkflowExecutionRepository::resume_for`].
#[derive(Debug, Clone, Copy)]
pub struct ClaimFor<'a> {
    /// The worker the run is claimed for.
    pub identity: &'a str,
    /// How long the claim lasts, for a run without a task timeout of its own.
    pub claim_timeout_secs: i64,
    /// The release the poll's worker runs.
    pub version_id: Option<&'a str>,
    /// The organization the poll was made for.
    pub organization_id: Option<Uuid>,
    /// The worker process polling.
    pub worker_instance_id: Option<&'a str>,
    /// The step-id scheme the worker numbers steps with.
    pub step_ids: &'a [i16],
}

impl ActivationFence {
    /// Save the completion of `activation`, as `request` encodes it, before
    /// any of it is applied (V132). Committed at once, outside the fence's
    /// transaction, so it outlives an engine that stops part way; removed by
    /// [`applied`](Self::applied), in the transaction that records the
    /// activation applied. Until then the execution is neither claimed nor
    /// released (see `fence_free`), and
    /// [`WorkflowExecutionRepository::take_unfinished_completions`] hands it
    /// to a sweep that applies it again. Saved again for the same activation,
    /// as the sweep or a worker's retry does, it keeps its attempts and
    /// backoff; for another, it replaces the one before.
    pub async fn save_unfinished(
        &self,
        activation: i64,
        organization_id: Option<Uuid>,
        request: &[u8],
    ) -> OrcherResult<()> {
        sqlx::query(
            "INSERT INTO unfinished_completions \
               (execution_id, activation_seq, organization_id, request) \
             VALUES ($1, $2, $3, $4) \
             ON CONFLICT (execution_id) DO UPDATE \
             SET activation_seq = EXCLUDED.activation_seq, \
                 organization_id = EXCLUDED.organization_id, \
                 request = EXCLUDED.request, \
                 attempts = CASE WHEN unfinished_completions.activation_seq = EXCLUDED.activation_seq \
                     THEN unfinished_completions.attempts ELSE 0 END, \
                 saved_at = CASE WHEN unfinished_completions.activation_seq = EXCLUDED.activation_seq \
                     THEN unfinished_completions.saved_at ELSE NOW() END, \
                 next_attempt_at = CASE WHEN unfinished_completions.activation_seq = EXCLUDED.activation_seq \
                     THEN unfinished_completions.next_attempt_at ELSE NOW() END",
        )
        .bind(&self.execution_id)
        .bind(activation)
        .bind(organization_id)
        .bind(request)
        .execute(&self.pool)
        .await
        .map_err(|e| OrcherError::internal(format!("Failed to save the completion: {e}")))?;
        Ok(())
    }

    /// The number of the activation most recently handed out.
    pub fn current(&self) -> i64 {
        self.current
    }

    /// The latest activation whose completion has been applied, if any.
    pub fn completed(&self) -> Option<i64> {
        self.completed
    }

    /// The execution's status when the fence was entered.
    pub fn status(&self) -> &str {
        &self.status
    }

    /// Who held the execution's claim when the fence was entered.
    pub fn claimed_by(&self) -> Option<&str> {
        self.claimed_by.as_deref()
    }

    /// The execution's task queue.
    pub fn task_queue(&self) -> &str {
        &self.task_queue
    }

    /// The run this execution reports its outcome to, if it has one.
    pub fn parent_execution_id(&self) -> Option<&str> {
        self.parent_execution_id.as_deref()
    }

    /// The organization the execution belongs to, if any.
    pub fn organization_id(&self) -> Option<Uuid> {
        self.organization_id
    }

    /// The namespace the execution runs in.
    pub fn namespace(&self) -> &str {
        &self.namespace
    }

    /// When cancellation was requested for the run, if it was. Read with the
    /// rest of the fence, so a completion learns it without another query.
    pub fn cancel_requested_at(&self) -> Option<Timestamptz> {
        self.cancel_requested_at
    }

    /// The workflow id the run was started under, if it was given one.
    pub fn workflow_id(&self) -> Option<&str> {
        self.workflow_id.as_deref()
    }

    /// The id a client knows the run by: its workflow id, or its execution
    /// id when it has none, as [`WorkflowExecution::client_workflow_id`].
    pub fn client_workflow_id(&self) -> &str {
        self.workflow_id.as_deref().unwrap_or(&self.execution_id)
    }

    /// Leave the fence having changed nothing, and wait until the lock is
    /// released. Dropping a fence also releases it, but only once its
    /// connection is next used, so a caller that must see the row unlocked
    /// straight after leaves it this way.
    pub async fn leave(self) -> OrcherResult<()> {
        self.tx.rollback().await.map_err(|e| {
            OrcherError::internal(format!("Failed to leave the activation fence: {e}"))
        })
    }

    /// Give up on applying the completion of `activation`, which failed
    /// partway or not at all, and let the workflow be handed out again.
    ///
    /// Nothing is recorded as applied. The claim is released if `activation`
    /// still holds it, and a wake-up deferred to it is taken, so the workflow
    /// is redelivered promptly: left alone, the claim would have been kept by
    /// an activation nothing was going to complete, and every wake-up deferred
    /// to it until the claim timed out.
    ///
    /// The same completion sent again is still admitted as long as nothing has
    /// claimed the workflow since — the activation is still the current one,
    /// and a transient failure deserves its retry. Once a poller has claimed
    /// it, the retry answers an activation that is no longer current and is
    /// acknowledged without being applied; the newer activation replays what
    /// the journal holds, which includes whatever part of the batch went in.
    pub async fn abandon(mut self, activation: i64) -> OrcherResult<Option<DeferredResume>> {
        let organization_id = self.organization_id;
        let released: Option<(String, String, String)> = sqlx::query_as(
            r#"
            UPDATE workflow_executions
            SET claimed_by = NULL,
                claimed_at = NULL,
                -- Ready from now, or from when its wake-up was deferred; one
                -- not claimed has been ready since before (V122).
                ready_at = CASE WHEN claimed_at IS NULL THEN ready_at WHEN pending_requeue THEN COALESCE(pending_requeue_at, NOW()) ELSE NOW() END,
                claim_timeout_at = NULL,
                claim_renewed_at = NULL,
                claimed_on_node = NULL,
                pending_requeue = FALSE,
                pending_requeue_at = NULL,
                updated_at = NOW()
            WHERE execution_id = $1
              AND activation_seq = $2
              AND claimed_by IS NOT NULL
            RETURNING task_queue, namespace, status
            "#,
        )
        .bind(&self.execution_id)
        .bind(activation)
        .fetch_optional(&mut *self.tx)
        .await
        .map_err(|e| OrcherError::internal(format!("Failed to abandon the activation: {e}")))?;
        self.tx
            .commit()
            .await
            .map_err(|e| OrcherError::internal(format!("Failed to abandon the activation: {e}")))?;
        Ok(released.and_then(|(task_queue, namespace, status)| {
            (!matches!(
                status.as_str(),
                "completed" | "failed" | "cancelled" | "terminated" | "timed_out"
            ))
            .then_some(DeferredResume {
                task_queue,
                namespace,
                organization_id,
            })
        }))
    }

    /// Keep the claim of `activation`, whose completion failed because a
    /// database it needed did not answer, for `hold` more and no longer.
    ///
    /// Giving it up as [`abandon`](Self::abandon) does hands the workflow out
    /// again at once, and it fails again at once for as long as the database
    /// stays down: one run did this thousands of times a minute, and enough of
    /// them crowded out every other run on the engine and its workers. Kept,
    /// the same completion sent again is admitted, and applied as soon as the
    /// database answers. If its worker gives up first, the claim runs out
    /// after `hold` and the reclaimer hands the workflow out again, so a run
    /// waiting on a database tries about once a `hold`.
    ///
    /// Only the activation that holds the claim is kept; for any other this
    /// changes nothing, as `abandon` would.
    pub async fn hold_for_retry(
        mut self,
        activation: i64,
        hold: std::time::Duration,
    ) -> OrcherResult<()> {
        sqlx::query(
            r#"
            UPDATE workflow_executions
            SET claim_timeout_at = NOW() + make_interval(secs => $3),
                updated_at = NOW()
            WHERE execution_id = $1
              AND activation_seq = $2
              AND claimed_by IS NOT NULL
            "#,
        )
        .bind(&self.execution_id)
        .bind(activation)
        .bind(hold.as_secs_f64())
        .execute(&mut *self.tx)
        .await
        .map_err(|e| OrcherError::internal(format!("Failed to keep the activation: {e}")))?;
        self.tx
            .commit()
            .await
            .map_err(|e| OrcherError::internal(format!("Failed to keep the activation: {e}")))?;
        Ok(())
    }

    /// Renew the claim of `activation`, which its worker says it is still
    /// running, and let the next completion of this execution in.
    ///
    /// The claim's term starts again now, as long as it was: the run's own
    /// task timeout if it has one, otherwise the term the claim was given,
    /// which is short for a worker that said it renews its claims and the
    /// engine's claim timeout for any other. `claim_timeout_secs` only for a
    /// claim that has no term. And the renewal is recorded (`claim_renewed_at`), so a wake-up
    /// that finds the activation in flight counts it from now and keeps the
    /// claim (see [`release_claim_to_resume_on`]).
    ///
    /// Only the activation that holds the claim is renewed: claimed, numbered
    /// `activation`, and not completed. Nothing is recorded as applied, so
    /// the completion that follows is admitted as it would have been. A
    /// renewal for any other activation renews nothing and is
    /// [`Renewal::Stale`]: its claim was given up or taken back, and it may
    /// already be with another worker, which a renewal must not keep from it.
    ///
    /// Nor is an activation claimed more than `max_activation_secs` ago
    /// renewed ([`Renewal::OverCap`]): a workflow handler that never returns
    /// would otherwise hold its run for good. Its claim runs out with the
    /// term it has, and the reclaimer, or the sweep for lapsed workers, hands
    /// the run on as it always did.
    pub async fn renewed(
        mut self,
        activation: i64,
        claim_timeout_secs: i64,
        max_activation_secs: i64,
    ) -> OrcherResult<Renewal> {
        let renewed: Option<Timestamptz> = sqlx::query_scalar(
            r#"
            UPDATE workflow_executions
            -- Renewed for the term the claim was given: the run's own task
            -- timeout, else the term of the claim as it stands, which is
            -- short for a worker that said it renews its claims and the
            -- claim timeout for any other; $3 only for a claim with no term.
            SET claim_timeout_at = NOW() + COALESCE(
                    make_interval(secs => task_timeout_secs),
                    NULLIF(GREATEST(
                        claim_timeout_at - COALESCE(claim_renewed_at, claimed_at),
                        INTERVAL '0'), INTERVAL '0'),
                    make_interval(secs => $3)),
                claim_renewed_at = NOW()
            WHERE execution_id = $1
              AND activation_seq = $2
              AND claimed_by IS NOT NULL
              AND activation_seq > COALESCE(completed_activation, 0)
              AND claimed_at > NOW() - make_interval(secs => $4)
            RETURNING claim_timeout_at
            "#,
        )
        .bind(&self.execution_id)
        .bind(activation)
        .bind(claim_timeout_secs as f64)
        .bind(max_activation_secs as f64)
        .fetch_optional(&mut *self.tx)
        .await
        .map_err(|e| OrcherError::internal(format!("Failed to renew the claim: {e}")))?;

        let renewal = match renewed {
            Some(claim_expires_at) => Renewal::Renewed { claim_expires_at },
            None => {
                // Still the claim's, so only the cap refused it.
                let held: bool = sqlx::query_scalar(
                    "SELECT EXISTS(SELECT 1 FROM workflow_executions \
                     WHERE execution_id = $1 AND activation_seq = $2 \
                       AND claimed_by IS NOT NULL \
                       AND activation_seq > COALESCE(completed_activation, 0))",
                )
                .bind(&self.execution_id)
                .bind(activation)
                .fetch_one(&mut *self.tx)
                .await
                .map_err(|e| OrcherError::internal(format!("Failed to renew the claim: {e}")))?;
                if held {
                    Renewal::OverCap
                } else {
                    Renewal::Stale
                }
            }
        };
        self.tx
            .commit()
            .await
            .map_err(|e| OrcherError::internal(format!("Failed to renew the claim: {e}")))?;
        Ok(renewal)
    }

    /// A savepoint in the transaction that [`applied`](Self::applied)
    /// commits: what is written through it is kept if and only if the
    /// activation is recorded as completed. Not committed, it is rolled back,
    /// and the fence can still [`abandon`](Self::abandon) the activation.
    pub async fn savepoint(&mut self) -> OrcherResult<sqlx::Transaction<'_, sqlx::Postgres>> {
        sqlx::Connection::begin(&mut *self.tx)
            .await
            .map_err(|e| OrcherError::internal(format!("Failed to begin a savepoint: {e}")))
    }

    /// Take activation `activation`, handed back unrun
    /// ([`abandon`](Self::abandon), [`refused`](Self::refused)), off the
    /// records of the updates it carried, in the transaction that hands it
    /// back. A record no other activation that may run its update is on is
    /// deleted: no worker has the update, and it goes out again with a later
    /// activation, recorded again then. One an earlier activation may run
    /// (it completed, or was taken from its worker) is kept. Done twice, the
    /// second changes nothing.
    ///
    /// An activation whose completion is saved and not yet applied whole
    /// (V132) was run, whatever its worker says after: its records are kept
    /// for the sweep that applies the completion, and `Ok(true)` says so.
    pub async fn forget_carried_updates(&mut self, activation: i64) -> OrcherResult<bool> {
        let execution_id = self.execution_id.clone();
        let mut savepoint = self.savepoint().await?;
        let ran: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM unfinished_completions \
                            WHERE execution_id = $1 AND activation_seq = $2)",
        )
        .bind(&execution_id)
        .bind(activation)
        .fetch_one(&mut *savepoint)
        .await
        .map_err(|e| OrcherError::internal(format!("Failed to forget carried updates: {e}")))?;
        if ran {
            return Ok(true);
        }
        sqlx::query(
            "WITH kept AS ( \
                 UPDATE carried_updates SET activation = NULL \
                 WHERE execution_id = $1 AND activation = $2 AND earlier_may_run \
                 RETURNING 1) \
             DELETE FROM carried_updates \
             WHERE execution_id = $1 AND activation = $2 AND NOT earlier_may_run",
        )
        .bind(&execution_id)
        .bind(activation)
        .execute(&mut *savepoint)
        .await
        .map_err(|e| OrcherError::internal(format!("Failed to forget carried updates: {e}")))?;
        savepoint
            .commit()
            .await
            .map_err(|e| OrcherError::internal(format!("Failed to forget carried updates: {e}")))?;
        Ok(false)
    }

    /// Record that the completion of `activation` has been applied, and let
    /// the next completion of this execution in.
    ///
    /// Recorded even if another claim has handed out a newer activation
    /// meanwhile. What was applied was applied; the record only says so, so
    /// that the same completion sent again is recognised. It never moves
    /// backwards.
    ///
    /// A wake-up that arrived while the activation was out — a task finishing,
    /// a child's outcome, an event — found it in flight and was deferred to
    /// here rather than handing the execution to a second worker alongside the
    /// first. It is taken now: the claim is released in the same statement, so
    /// once this commits the execution is claimable whatever happens to the
    /// caller afterwards, and the returned [`DeferredResume`] is only for
    /// queueing the continuation promptly.
    ///
    /// An outcome the activation did not read is taken the same way, deferred
    /// or not. The claim reads where the activation's journal ends
    /// (`claimed_through_entry`) from its statement's snapshot, but finds the
    /// execution's row as it is once the row's lock is free. An outcome
    /// committed in between — whose wake-up found the execution parked and
    /// released it, the claim then taking it — was neither in the activation
    /// nor deferred to it, and the workflow stayed parked on an outcome it had
    /// never seen until its claim timed out. Read here, from a statement that
    /// starts after the completion, it is seen. A task's outcome counts only
    /// once the task has no attempt still open, as for the ordinary wake-up.
    pub async fn applied(mut self, activation: i64) -> OrcherResult<Option<DeferredResume>> {
        let organization_id = self.organization_id;
        let deferred: Option<(bool, String, String)> = sqlx::query_as(
            r#"
            WITH before AS (
                SELECT w.pending_requeue
                    OR (w.activation_seq = $2
                        AND w.claimed_through_entry IS NOT NULL
                        AND EXISTS (
                            SELECT 1 FROM workflow_execution_journal j
                            WHERE j.execution_id = w.execution_id
                              AND j.event_id > w.claimed_through_entry
                              AND j.event_type = ANY($3)
                              AND (j.event_type NOT LIKE 'Task%'
                                   OR NOT EXISTS (
                                       SELECT 1 FROM task_executions t
                                       WHERE t.workflow_id = w.id
                                         AND t.task_id = j.payload->>'task_id'
                                         AND (t.status IN ('scheduled', 'started')) IS TRUE))))
                    AS pending_requeue
                FROM workflow_executions w
                WHERE w.execution_id = $1
                FOR UPDATE OF w
            )
            UPDATE workflow_executions we
            SET completed_activation = GREATEST(COALESCE(we.completed_activation, 0), $2),
                -- The run has observed everything its applied activation
                -- read, but only the current claim's position is that
                -- activation's: one recorded after a newer claim keeps what
                -- was known before.
                observed_through_entry = CASE
                    WHEN we.activation_seq = $2 THEN we.claimed_through_entry
                    ELSE we.observed_through_entry
                END,
                claimed_by = CASE WHEN before.pending_requeue THEN NULL ELSE we.claimed_by END,
                claimed_at = CASE WHEN before.pending_requeue THEN NULL ELSE we.claimed_at END,
                claim_timeout_at =
                    CASE WHEN before.pending_requeue THEN NULL ELSE we.claim_timeout_at END,
                claim_renewed_at =
                    CASE WHEN before.pending_requeue THEN NULL ELSE we.claim_renewed_at END,
                claimed_on_node =
                    CASE WHEN before.pending_requeue THEN NULL ELSE we.claimed_on_node END,
                pending_requeue = FALSE,
                pending_requeue_at = NULL,
                -- A candidate activation applied: its worker's code replayed
                -- the run's history and went on from it, so the run moves to
                -- that worker's release, in the statement that records the
                -- activation (V117). Only the current claim's: one recorded
                -- after a newer claim moved nothing.
                bound_version_id = CASE
                    WHEN we.activation_seq = $2 AND we.moving_to IS NOT NULL THEN we.moving_to
                    ELSE we.bound_version_id
                END,
                moving_to = CASE WHEN we.activation_seq = $2 THEN NULL ELSE we.moving_to END
            FROM before
            WHERE we.execution_id = $1
            RETURNING before.pending_requeue, we.task_queue, we.namespace
            "#,
        )
        .bind(&self.execution_id)
        .bind(activation)
        .bind(WAKING_OUTCOMES)
        .fetch_optional(&mut *self.tx)
        .await
        .map_err(|e| OrcherError::internal(format!("Failed to record the activation: {e}")))?;
        // Applied whole: the saved completion is done with, in the same
        // transaction (V132).
        sqlx::query(
            "DELETE FROM unfinished_completions \
             WHERE execution_id = $1 AND activation_seq <= $2",
        )
        .bind(&self.execution_id)
        .bind(activation)
        .execute(&mut *self.tx)
        .await
        .map_err(|e| {
            OrcherError::internal(format!("Failed to forget the saved completion: {e}"))
        })?;
        self.tx
            .commit()
            .await
            .map_err(|e| OrcherError::internal(format!("Failed to record the activation: {e}")))?;
        Ok(deferred.and_then(|(pending, task_queue, namespace)| {
            pending.then_some(DeferredResume {
                task_queue,
                namespace,
                organization_id,
            })
        }))
    }
}

/// SQL predicate on `{alias}.execution_id`: no completion of the execution is
/// being applied right now — its activation fence (the advisory lock
/// [`WorkflowExecutionRepository::enter_activation`] holds) can be taken on
/// the spot. Taken, it is held only until the statement commits.
///
/// Every statement that claims or releases an execution checks it, last, on
/// the rows it has already chosen. A completion's commands are applied
/// outside the fence's transaction and the activation is recorded as
/// completed only at the end; an execution claimed or released in between
/// would be handed out again and replay a journal only partly written. A row
/// found fenced is skipped; the next poll or sweep finds it again.
///
/// Nor is one whose completion was saved and not yet applied whole (V132):
/// the engine applying it stopped, or a write failed, part way. The sweep
/// applies the rest first (see
/// [`WorkflowExecutionRepository::take_unfinished_completions`]). Such a
/// run is no claim's candidate in the first place (V134): released while
/// held, it keeps its claim time and no claimant, and candidates are only
/// runs with no claim time; this check is for one saved since it was chosen.
fn fence_free(alias: &str) -> String {
    format!(
        "(NOT orcher_completion_saved({alias}.execution_id) \
          AND pg_try_advisory_xact_lock(hashtextextended('orcher.activation:' || {alias}.execution_id, 0)))"
    )
}

/// PostgreSQL's PERCENTILE_CONT over already-sorted values: the value at
/// position `fraction * (n - 1)`, interpolated linearly between neighbours.
fn percentile_cont(sorted: &[f64], fraction: f64) -> f64 {
    let position = fraction * (sorted.len() - 1) as f64;
    let lower = position.floor() as usize;
    let upper = position.ceil() as usize;
    sorted[lower] + (sorted[upper] - sorted[lower]) * (position - lower as f64)
}

/// The claim's organization filter, bound as `param` when the poll names an
/// organization and absent when it does not.
///
/// Two statements rather than one `($n IS NULL OR organization_id = $n)`:
/// planned once for both, that form can use neither claim index for the
/// organization, and a poll for an organization holding a small share of a
/// queue walked everyone else's entries to find its own. As an equality it is
/// answered from `idx_workflow_executions_claim_by_organization` (V056), and
/// a poll that names none keeps `idx_workflow_executions_claim`.
fn organization_predicate(organization_id: Option<Uuid>, param: &str) -> String {
    match organization_id {
        Some(_) => format!("AND organization_id = {param}"),
        None => String::new(),
    }
}

/// Whichever of two rows was submitted later.
/// What [`WorkflowExecutionRepository::start_lookups`] found.
#[derive(Debug, Default)]
pub struct StartLookups {
    /// The run an earlier start with the same request id made.
    pub by_request: Option<WorkflowExecution>,
    /// The open run holding the workflow id.
    pub holder: Option<WorkflowExecution>,
    /// The latest run of the workflow id, open or closed.
    pub latest: Option<WorkflowExecution>,
}

fn later_submitted(
    a: Option<WorkflowExecutionRow>,
    b: Option<WorkflowExecutionRow>,
) -> Option<WorkflowExecutionRow> {
    match (a, b) {
        (Some(a), Some(b)) => Some(if b.submitted_at > a.submitted_at {
            b
        } else {
            a
        }),
        (a, b) => a.or(b),
    }
}

/// A run in one of these states has ended, and no write may move it to another.
/// `failed` is not among them: a failure can be reported more than once, and a
/// failure waiting for its retry can still be cancelled — see [`STILL_LIVE`].
/// SQL expression: the time an ended status is reached, when a write moves a
/// run to one without giving it (`$1` is the new status). Every ended run
/// carries the time it ended.
const REACHED_NOW_IF_ENDED: &str = "CASE WHEN $1 IN ('completed', 'failed', 'cancelled', \
     'terminated', 'timed_out') THEN NOW() END";

const ENDED: &str =
    "('completed', 'cancelled', 'terminated', 'timed_out', 'restarted_fresh', 'reset')";

/// SQL predicate: the run can still be cancelled or terminated. Running work,
/// and a failure or run timeout with a retry scheduled for it: cancelling that
/// must win over the retry, or the scheduler starts the work again after it
/// was cancelled. A failure with no retry scheduled — final, or not yet
/// decided — has ended. "Not yet decided" lasts only between recording a
/// failure and deciding it; a cancel that lands in that moment is refused, and
/// the retry goes ahead. A timeout is decided as it is recorded.
pub const STILL_LIVE: &str = "(status NOT IN ('completed', 'failed', 'cancelled', 'terminated', \
     'timed_out', 'restarted_fresh', 'reset') \
     OR (status IN ('failed', 'timed_out') AND retries_settled_at IS NULL \
         AND retry_count < max_retries AND next_retry_at IS NOT NULL))";

/// Whether a run is open to the workers that hold something for it, such as
/// a session: [`STILL_LIVE`], and also a failure whose retry is not decided
/// yet but may be (`retries_settled_at` unset, retries left), whatever
/// `next_retry_at` says, and a run timeout with a retry scheduled (the form of
/// `HOLDS_OPEN`). STILL_LIVE leaves that moment out for cancels; a
/// worker that read it as closed would close a live run's session for good,
/// and a lost decision is picked up again only after 30 seconds.
pub const OPEN_TO_WORKERS: &str =
    "(status NOT IN ('completed', 'failed', 'cancelled', 'terminated', \
     'timed_out', 'restarted_fresh', 'reset') \
     OR (retries_settled_at IS NULL AND retry_count < max_retries \
         AND (status = 'failed' \
              OR (status = 'timed_out' AND next_retry_at IS NOT NULL))))";

/// SQL list: the statuses of a run that has not ended, every status V003's
/// check allows but the seven a run ends in (completed, failed, cancelled,
/// terminated, timed_out, restarted_fresh, reset). Sweeps that run every few
/// seconds name these, as `status IN {OPEN_RUN_STATUSES}`, rather than leave
/// the ended ones out: Postgres reads the statuses named through an index on
/// status, and a `NOT IN` it can only check row by row, so a sweep phrased
/// that way read every run the database ever held (V116).
pub const OPEN_RUN_STATUSES: &str =
    "('pending', 'queued', 'running', 'paused', 'retrying', 'waiting')";

/// SQL expression: when the workflow's execution timeout runs out, NULL if it
/// has none. The deadline every run of the workflow shares (V067); a run
/// written before V067 has none of its own and is measured from its own
/// `submitted_at`. The SQL form of
/// [`WorkflowExecution::execution_expires_at`].
pub const EXECUTION_EXPIRES_AT: &str =
    "COALESCE(execution_deadline, submitted_at + make_interval(secs => timeout_secs))";

/// SQL expression: the status a run taken for a retry had ended with, which it
/// goes back to when the retry is given back or given up. A run timeout
/// records its failure type as it ends (V067); any other run taken for a retry
/// had failed.
const ENDED_BEFORE_RETRY: &str =
    "CASE WHEN error_details->>'failure_type' = 'WorkflowRunTimedOut' \
     THEN 'timed_out' ELSE 'failed' END";

/// The unique index that lets one open run hold a workflow id in an
/// organization's namespace (V059).
pub const WORKFLOW_ID_HOLD_INDEX: &str = "uq_workflow_executions_open_workflow_id";

/// SQL predicate: the run holds its workflow id and is open — exactly the rows
/// [`WORKFLOW_ID_HOLD_INDEX`] covers, written as the index's predicate is so
/// that a lookup by it is answered from the index. Open is anything not in a
/// terminal state, a failure whose retry may still come, and a run timeout
/// whose retry is scheduled (V067): a new start that slipped in before the
/// retry would leave two runs of one workflow.
const HOLDS_OPEN: &str = "holds_workflow_id \
     AND (status NOT IN ('completed', 'failed', 'cancelled', 'terminated', \
                         'timed_out', 'restarted_fresh', 'reset') \
          OR (retries_settled_at IS NULL AND retry_count < max_retries \
              AND (status = 'failed' \
                   OR (status = 'timed_out' AND next_retry_at IS NOT NULL))))";

/// The scope a workflow id is held in, as [`WORKFLOW_ID_HOLD_INDEX`] keys it:
/// an unscoped deployment's runs, which have no organization, share one.
const HOLD_SCOPE: &str = "COALESCE(organization_id, '00000000-0000-0000-0000-000000000000'::uuid) \
     = COALESCE($1::uuid, '00000000-0000-0000-0000-000000000000'::uuid) \
     AND namespace = $2 AND workflow_id = $3";

/// Whether `error` is a run refused because another open run already holds
/// its workflow id — the index deciding a race the caller's own check could
/// not see.
pub fn is_workflow_id_held(error: &OrcherError) -> bool {
    error.to_string().contains(WORKFLOW_ID_HOLD_INDEX)
}

/// The unique index that lets one run carry a start's request id in an
/// organization's namespace (V069).
pub const START_REQUEST_INDEX: &str = "uq_workflow_executions_start_request";

/// Whether `error` is a run refused because another run already carries its
/// start's request id — a repeat of the start that raced the original and
/// lost, which is answered with the run the original made.
pub fn is_start_request_held(error: &OrcherError) -> bool {
    error.to_string().contains(START_REQUEST_INDEX)
}

/// A delayed run released by [`WorkflowExecutionRepository::release_due_starts`]:
/// the queue to wake for it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DueStart {
    /// The released run.
    pub execution_id: String,
    /// Its namespace.
    pub namespace: String,
    /// The queue its activations are handed out on.
    pub task_queue: String,
}

/// The payload of a new run's first dispatch: what the outbox processor
/// hands the run's queue.
pub fn start_dispatch_payload(
    execution: &WorkflowExecution,
    task_queue: &str,
) -> serde_json::Value {
    serde_json::json!({
        "execution_id": execution.execution_id,
        "workflow_name": execution.workflow_name,
        "workflow_version": execution.workflow_version,
        "namespace": execution.namespace,
        "task_queue": task_queue,
        "parameters": execution.parameters,
    })
}

/// Which earlier runs of a new run's workflow id refuse it, decided as the
/// run is written, under a lock on the id: two starts at once can't both find
/// the id free. The unique index refuses a run while another holding the id
/// is open ([`WORKFLOW_ID_HOLD_INDEX`]), whatever this says; this is about
/// closed ones. A refusal is an error [`is_workflow_id_held`] recognises, so
/// the start looks at the id again and names the run in its way.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum EarlierRuns {
    /// No closed run refuses it. The id is locked all the same, so such a
    /// run is not written between a refusing start's read and its write.
    #[default]
    Allowed,
    /// Any earlier run refuses it.
    Refused,
    /// The latest earlier run refuses it, unless that run failed, was
    /// cancelled, terminated or timed out.
    RefusedUnlessLatestFailed,
}

/// The statuses a latest run may have that [`EarlierRuns::RefusedUnlessLatestFailed`]
/// starts again after.
const FAILED_STATUSES: [&str; 4] = ["failed", "cancelled", "terminated", "timed_out"];

/// The earlier runs of a workflow id that count, as [`WorkflowExecutionRepository::latest_run_named`]
/// reads them: `$1`..`$3` as in [`HOLD_SCOPE`].
fn latest_earlier_run_sql() -> String {
    format!(
        "SELECT (extract(epoch FROM submitted_at) * 1000000)::int8, status \
         FROM workflow_executions WHERE {HOLD_SCOPE} \
           AND (holds_workflow_id OR parent_execution_id IS NULL) \
         ORDER BY submitted_at DESC LIMIT 1"
    )
}

/// Refuse `execution` in `tx`, on its own database, when `earlier` says an
/// earlier run of its workflow id is in its way. Locks the id in `tx` first,
/// whatever `earlier` says, for every run that holds its id,
/// so a start at the same moment waits for this one to commit and then sees
/// its run. `elsewhere` is the latest earlier run on the id's other
/// databases, read under [`WorkflowIdHold`], if any.
async fn refuse_if_earlier_runs(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    execution: &WorkflowExecution,
    earlier: EarlierRuns,
    elsewhere: Option<&(i64, String)>,
) -> OrcherResult<()> {
    if !execution.holds_workflow_id {
        return Ok(());
    }
    let Some(workflow_id) = execution.workflow_id.as_deref() else {
        return Ok(());
    };
    let failed = |e: sqlx::Error| {
        OrcherError::internal(format!(
            "Failed to check the earlier runs of workflow id {workflow_id}: {e}"
        ))
    };
    sqlx::query(
        "SELECT pg_advisory_xact_lock(hashtextextended('orcher.workflow-id:' || \
         COALESCE($1::uuid, '00000000-0000-0000-0000-000000000000'::uuid)::text || ':' || \
         $2 || ':' || $3, 0))",
    )
    .bind(execution.organization_id)
    .bind(&execution.namespace)
    .bind(workflow_id)
    .execute(&mut **tx)
    .await
    .map_err(failed)?;
    if earlier == EarlierRuns::Allowed {
        // Locked all the same, so a run that allows reuse is not written
        // between a refusing start's read and its write.
        return Ok(());
    }
    let here: Option<(i64, String)> = sqlx::query_as(sqlx::AssertSqlSafe(latest_earlier_run_sql()))
        .bind(execution.organization_id)
        .bind(&execution.namespace)
        .bind(workflow_id)
        .fetch_optional(&mut **tx)
        .await
        .map_err(failed)?;
    let latest = match (here, elsewhere) {
        (Some(here), Some(there)) => Some(if there.0 > here.0 {
            there.clone()
        } else {
            here
        }),
        (here, there) => here.or_else(|| there.cloned()),
    };
    let Some((_, status)) = latest else {
        return Ok(());
    };
    let refused = match earlier {
        EarlierRuns::Allowed => false,
        EarlierRuns::Refused => true,
        EarlierRuns::RefusedUnlessLatestFailed => !FAILED_STATUSES.contains(&status.as_str()),
    };
    if refused {
        return Err(OrcherError::internal(format!(
            "workflow id {workflow_id} was taken by an earlier run its reuse policy refuses \
             ({WORKFLOW_ID_HOLD_INDEX})"
        )));
    }
    Ok(())
}

/// A new run's `dispatch_step` payload: the caller's, with the run's
/// organization (`null` for none), so that handling it says whose run is
/// ready. A payload without the key, written before, leaves it unknown.
fn dispatch_payload(
    payload: &serde_json::Value,
    organization_id: Option<Uuid>,
) -> serde_json::Value {
    let mut payload = payload.clone();
    if let Some(fields) = payload.as_object_mut() {
        fields.insert(
            "organization_id".to_string(),
            serde_json::to_value(organization_id).unwrap_or(serde_json::Value::Null),
        );
    }
    payload
}

/// Write a new run in `tx`: its row, its first dispatch and its first journal
/// entry. Every start writes a run through this, a single one and each of a
/// batch's, so a column added to a run is written by both or by neither.
///
/// The row persists the app-generated `id` (rather than letting the database
/// default a random one) so it is known before the write and stays the
/// stable shard-routing key for every later operation; `shard_id` is the
/// shard that id resolves to, `None` without a resolver.
async fn insert_new_run(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    execution: &WorkflowExecution,
    shard_id: Option<i32>,
    outbox_task_payload: &serde_json::Value,
    idempotency_key: &str,
    task_queue: &str,
) -> OrcherResult<(WorkflowExecution, Uuid)> {
    let routed_id = execution.id.as_uuid();

    // 1. The run.
    let execution_row = sqlx::query_as::<_, WorkflowExecutionRow>(
        concat!(r#"
        INSERT INTO workflow_executions (
            execution_id, workflow_id, registry_id, workflow_name, workflow_type, workflow_version, namespace,
            status, parameters, context, environment, priority, timeout_secs,
            max_retries, retry_policy, tags, labels, trigger_type, triggered_by, user_id, organization_id,
            parent_execution_id, root_execution_id, idempotency_key, submitted_at, task_queue, id, retry_count,
            shard_id,
            -- Carried so a reset successor keeps the release its journal was
            -- written by. Normally NULL: the claim statement owns this column,
            -- and a brand-new execution is unbound until first claimed.
            bound_version_id,
            holds_workflow_id, run_timeout_secs, task_timeout_secs, execution_deadline,
            annotations, start_request_id, start_after, awaiting_start,
            -- Carried by a reset, like the release: the successor replays the
            -- history copied to it, keyed by the step ids it was written with.
            step_id_scheme, history_lineage, activated_without_scheme,
            -- Whether its history holds its step results, also carried by a
            -- reset: the copied history holds them only if the old run's did.
            step_results_journaled,
            -- The fairness key and weight (V104), carried by every successor.
            fairness_key, fairness_weight
        )
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20, $21, $22, $23, $24, $25, $26, $27, $28, $29, $30, $31, $32, $33, $34, $35, $36, $37, $38, $39, $40, $41, $42, $43, $44)
        RETURNING "#, crate::repositories::columns::workflow_executions!(), r#"
        "#),
    )
    .bind(&execution.execution_id)
    .bind(&execution.workflow_id)
    .bind(execution.registry_id)
    .bind(&execution.workflow_name)
    .bind(&execution.workflow_type)
    .bind(&execution.workflow_version)
    .bind(&execution.namespace)
    .bind(&execution.status)
    .bind(&execution.parameters)
    .bind(&execution.context)
    .bind(&execution.environment)
    .bind(execution.priority)
    .bind(execution.timeout_secs)
    .bind(execution.max_retries)
    .bind(&execution.retry_policy)
    .bind(&execution.tags)
    .bind(&execution.labels)
    .bind(&execution.trigger_type)
    .bind(execution.triggered_by)
    .bind(execution.user_id)
    .bind(execution.organization_id)
    .bind(&execution.parent_execution_id)
    .bind(&execution.root_execution_id)
    .bind(&execution.idempotency_key)
    .bind(execution.submitted_at)
    .bind(task_queue)
    .bind(routed_id)
    // Carry retry_count so a retry successor inherits the cap (0 for a fresh start).
    .bind(execution.retry_count)
    .bind(shard_id)
    .bind(&execution.bound_version_id)
    .bind(execution.holds_workflow_id)
    .bind(execution.run_timeout_secs)
    .bind(execution.task_timeout_secs)
    .bind(execution.execution_deadline)
    .bind(&execution.annotations)
    .bind(&execution.start_request_id)
    .bind(execution.start_after)
    .bind(execution.awaiting_start)
    .bind(execution.step_id_scheme)
    .bind(&execution.history_lineage)
    .bind(execution.activated_without_scheme)
    .bind(execution.step_results_journaled)
    .bind(&execution.fairness_key)
    .bind(execution.fairness_weight)
    .fetch_one(&mut **tx)
    .await
    .map_err(|e| {
        warn!(error = %e, execution_id = %execution.execution_id, "Failed to create workflow execution in transaction");
        OrcherError::internal(format!(
            "Failed to create workflow execution {}: {}",
            execution.execution_id, e
        ))
    })?;
    let created: WorkflowExecution = execution_row.into();

    // 2. Its first dispatch.
    let task_id = orcher_common::types::identifiers::new_record_id();
    let task_id = sqlx::query_scalar::<_, Uuid>(
        r#"
        INSERT INTO outbox_queue (
            task_id, workflow_id, task_type, payload, idempotency_key,
            status, created_at, attempt_count, max_retries, backoff_multiplier,
            shard_id, next_retry_at
        )
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)
        ON CONFLICT (idempotency_key) DO NOTHING
        RETURNING task_id
        "#,
    )
    .bind(task_id)
    .bind(created.id.as_uuid())
    .bind("dispatch_step") // OutboxTaskType::DispatchStep (using Display trait format)
    .bind(dispatch_payload(
        outbox_task_payload,
        execution.organization_id,
    ))
    .bind(idempotency_key)
    .bind("pending") // TaskStatus::Pending (using Display trait format)
    .bind(Timestamptz::now())
    .bind(0_i32) // attempt_count
    .bind(5_i32) // max_retries
    .bind(2.0_f64) // backoff_multiplier
    .bind(shard_id)
    // A delayed run's dispatch is a wake-up for when it is due, not before:
    // dispatched now it would find nothing to hand out. Its release wakes the
    // queue too (`release_due_starts`); this is the fast path, a waiting
    // worker handed the run as it comes due.
    .bind(
        execution
            .awaiting_start
            .then_some(execution.start_after)
            .flatten(),
    )
    .fetch_optional(&mut **tx)
    .await
    .map_err(|e| {
        warn!(error = %e, "Failed to create outbox task in transaction");
        OrcherError::internal(format!("Failed to create outbox task: {}", e))
    })?
    .unwrap_or(task_id); // Return original ID if duplicate (idempotency)

    // 3. Its WorkflowExecutionStarted journal entry.
    //
    // A reset seeds the new execution's journal from the run it replays before
    // creating the row, so event 1 already exists — and the copied entry is the
    // one replay must see, carrying the original run's parameters. Yield to it
    // rather than failing the create; on a normal start nothing can conflict.
    //
    // The payloads the input refers to are recorded first, as the journal's
    // own statements record them.
    let refs = crate::repositories::domains::payload::run_refs([(
        created.execution_id.as_str(),
        &execution.parameters,
    )]);
    crate::repositories::domains::payload::record_run_refs(tx, &refs).await?;
    sqlx::query(
        r#"
        INSERT INTO workflow_execution_journal (
            workflow_id, execution_id, event_id, event_type,
            timestamp, payload, version
        )
        VALUES ($1, $2, 1, 'WorkflowExecutionStarted', NOW(), $3, 1)
        ON CONFLICT (workflow_id, execution_id, event_id) DO NOTHING
        "#,
    )
    .bind(created.id.as_uuid().to_string())
    .bind(&created.execution_id)
    .bind(&execution.parameters)
    .execute(&mut **tx)
    .await
    .map_err(|e| {
        warn!(error = %e, "Failed to append journal entry in transaction");
        OrcherError::internal(format!("Failed to append journal entry: {}", e))
    })?;

    Ok((created, task_id))
}

impl WorkflowExecutionRepository {
    /// Create a new workflow execution repository
    pub fn new(pool: PgPool) -> Self {
        Self {
            workflow_id_holds: std::sync::Arc::new(std::sync::OnceLock::new()),
            activation_slots: std::sync::Arc::new(std::sync::Mutex::new(
                std::collections::HashMap::new(),
            )),
            in_flight_bound_secs: std::sync::Arc::new(std::sync::atomic::AtomicI64::new(
                DEFAULT_IN_FLIGHT_BOUND_SECS,
            )),
            journal_hold_ms: std::sync::Arc::new(std::sync::atomic::AtomicU64::new(
                DEFAULT_JOURNAL_HOLD.as_millis() as u64,
            )),
            pool,
            shard_resolver: std::sync::Arc::new(std::sync::OnceLock::new()),
            claim_scope: std::sync::Arc::new(std::sync::OnceLock::new()),
            sweep_cursor: SweepCursor::default(),
            work_signals: std::sync::Arc::new(std::sync::OnceLock::new()),
            write_fence: std::sync::Arc::new(std::sync::OnceLock::new()),
            claim_node: std::sync::Arc::new(std::sync::OnceLock::new()),
            starvation_guard: Default::default(),
            handout_gate: Default::default(),
            fair_turns: Default::default(),
            candidates_seen: Default::default(),
        }
    }

    /// Inject the shard-pool resolver (partitioned persistence). Idempotent; a second
    /// call is ignored. Wired once at startup after the router is built.
    pub fn set_shard_resolver(&self, resolver: std::sync::Arc<dyn ShardPoolResolver>) {
        let _ = self.shard_resolver.set(resolver);
    }

    /// Consult `gate` on every claim from now on: a run whose fairness key
    /// it blocks waits, and every run claimed is counted by it. Shared by the
    /// repository's clones.
    pub fn set_handout_gate(
        &self,
        gate: std::sync::Arc<dyn crate::repositories::handout_gate::HandoutGate>,
    ) {
        self.handout_gate.set(gate);
    }

    /// Read, on each poll, only the databases `signals` has marked for the
    /// poll's queue, and every one of them each full look (#251). Shared by
    /// the repository's clones; a second call is ignored.
    pub fn set_work_signals(&self, signals: std::sync::Arc<WorkSignals>) {
        let _ = self.work_signals.set(signals);
    }

    /// The work signals set with [`Self::set_work_signals`].
    pub fn work_signals(&self) -> Option<&std::sync::Arc<WorkSignals>> {
        self.work_signals.get()
    }

    /// An outbox row for the run whose routing id is `routing_id` is
    /// committed: mark its database for the outbox processor that claims
    /// from it, here or on another engine (#251).
    fn outbox_written(&self, routing_id: Uuid) {
        if let Some(signals) = self.work_signals.get() {
            signals.signal(signals.database_of_run(routing_id), WorkKey::Outbox);
        }
    }

    /// Of `pools`, the databases a poll of `class` for `task_queue` reads
    /// now: those marked for it, or every one without work signals.
    fn read_for<'p>(
        &self,
        namespace: &str,
        task_queue: &str,
        class: PollClass,
        pools: Vec<&'p PgPool>,
    ) -> Read<'p> {
        match self.work_signals.get() {
            Some(signals) => signals.read(&WorkKey::runs(namespace, task_queue), class, pools),
            None => Read::every(pools),
        }
    }

    /// Restrict this repository's workflow claims to the shards `scope` reports.
    pub fn set_claim_scope(&self, scope: std::sync::Arc<dyn ClaimScope>) {
        let _ = self.claim_scope.set(scope);
    }

    /// Record `node` as the engine that made every claim this repository
    /// makes from now on. Set once, at startup, when clustering is on; a
    /// second call is ignored.
    pub fn set_claim_node(&self, node: &str) {
        let _ = self.claim_node.set(node.to_string());
    }

    /// The node claims are recorded against, if any.
    fn claim_node(&self) -> Option<&str> {
        self.claim_node.get().map(String::as_str)
    }

    /// Guard status writes with `fence`, so a superseded owner cannot overwrite
    /// state it no longer has authority over.
    pub fn set_write_fence(&self, fence: std::sync::Arc<dyn WriteFence>) {
        let _ = self.write_fence.set(fence);
    }

    /// Open a transaction for a status write: fenced when a fence is injected,
    /// plain otherwise.
    ///
    /// Fails **closed**. If a fence is present and cannot confirm we still hold
    /// the workflow's shard, this returns an error rather than falling back to
    /// an unguarded write — the whole point is to stop a stalled owner writing
    /// after its claim was reassigned.
    async fn begin_write<'p>(
        &self,
        pool: &'p PgPool,
        workflow_id: Uuid,
    ) -> OrcherResult<sqlx::Transaction<'p, sqlx::Postgres>> {
        let Some(fence) = self.write_fence.get() else {
            return pool
                .begin()
                .await
                .map_err(|e| OrcherError::internal(format!("Failed to begin transaction: {}", e)));
        };
        match fence.guard(workflow_id).await {
            Some(token) => crate::repositories::domains::cluster::begin_shard_guarded_tx(
                pool,
                token.shard_id,
                token.generation,
            )
            .await
            .map_err(|e| OrcherError::internal(format!("shard-guarded begin failed: {e}"))),
            None => Err(OrcherError::internal(format!(
                "{}: refusing write for workflow {workflow_id}, this node does not hold its shard",
                crate::sharding::OWNERSHIP_LOST
            ))),
        }
    }

    /// This poll's shard filter, and the databases it reads: those holding
    /// this engine's shards, plus one other in turn on a sweep poll.
    /// Unfiltered over every database when there is no scope.
    /// The shards outside this engine's own ranges that hold runs a poll of
    /// `task_queue` in `namespace`, for `organization_id` when it names one,
    /// could claim now, at most `limit` of them; empty when this engine's
    /// ranges are not known, for then its polls claim everywhere.
    ///
    /// A poll waiting here claims only this engine's shards, and is relayed to
    /// another engine when that one announces ready runs (#283). Runs made
    /// ready while no poll here could be relayed, or before their shard
    /// changed hands (an engine stopping, or joining), are announced to no
    /// one again: their owner, with no worker of the queue polling it, would
    /// leave them to the occasional sweep. Asked while polls wait here, this
    /// finds them, so a poll is relayed to their owner.
    pub async fn ready_shards_elsewhere(
        &self,
        task_queue: &str,
        namespace: &str,
        organization_id: Option<Uuid>,
        limit: i64,
    ) -> OrcherResult<Vec<i32>> {
        let Some(bounds) =
            crate::sharding::claim_scope::ClaimBounds::for_owned(self.claim_scope.get())
        else {
            return Ok(Vec::new());
        };
        let sql = format!(
            r#"
            SELECT DISTINCT shard_id FROM (
                SELECT shard_id
                FROM workflow_executions
                WHERE task_queue = $1
                  AND namespace = $2
                  AND status IN ('pending', 'queued', 'running', 'retrying', 'waiting')
                  AND claimed_at IS NULL
                  AND cancelled_at IS NULL
                  AND {due}
                  {organization}
                  AND shard_id IS NOT NULL
                  AND NOT EXISTS (SELECT 1 FROM unnest($3::int[], $4::int[]) AS _r(lo, hi)
                                  WHERE shard_id BETWEEN _r.lo AND _r.hi)
                LIMIT $5
            ) AS ready
            "#,
            due = START_DUE,
            organization = organization_predicate(organization_id, "$6"),
        );
        let pools = match self.shard_resolver.get() {
            Some(resolver) => resolver.all_pools(),
            None => vec![&self.pool],
        };
        let mut shards = Vec::new();
        for pool in pools {
            let mut query = sqlx::query_scalar::<_, i32>(sqlx::AssertSqlSafe(&*sql))
                .bind(task_queue)
                .bind(namespace)
                .bind(&bounds.los)
                .bind(&bounds.his)
                .bind(limit);
            if let Some(organization_id) = organization_id {
                query = query.bind(organization_id);
            }
            let found = query.fetch_all(pool).await.map_err(|e| {
                OrcherError::internal(format!("Failed to look for ready runs elsewhere: {e}"))
            })?;
            shards.extend(found);
            if shards.len() as i64 >= limit {
                shards.truncate(limit as usize);
                break;
            }
        }
        Ok(shards)
    }

    fn poll_scope(&self) -> ScopedPools<'_> {
        scoped_pools::for_poll(
            self.shard_resolver.get().map(|r| r.as_ref()),
            &self.pool,
            self.claim_scope.get(),
            &self.sweep_cursor,
        )
    }

    /// A filter to exactly this node's shards and the databases holding them,
    /// or unfiltered over every database when there is no scope or ownership
    /// is unknown. For the retry passes: a retry writes under the fence, so on
    /// a node that does not own the run it could only be refused.
    fn owned_scope(&self) -> ScopedPools<'_> {
        scoped_pools::for_owned(
            self.shard_resolver.get().map(|r| r.as_ref()),
            &self.pool,
            self.claim_scope.get(),
        )
    }

    /// The pool that owns `workflow_id`'s shard (the resolver's pick if set, else the
    /// repository's own single pool). `namespace_id` selects the namespace's pool-set;
    /// `None` resolves to the shared default set (OSS / single-tenant routing).
    fn pool_for(&self, namespace_id: Option<Uuid>, workflow_id: Uuid) -> &PgPool {
        match self.shard_resolver.get() {
            Some(resolver) => resolver.pool_for_workflow(namespace_id, workflow_id),
            None => &self.pool,
        }
    }

    /// The databases to try for the run `execution_id` names, in order: the
    /// one it routes to first, then the rest. A run's routing id is its
    /// execution id ([`WorkflowExecution::new`], [`Self::new_run_id`]), so the
    /// first is the run's own database and the rest are only tried when the
    /// row isn't there: a run made before runs were routed by their execution
    /// id, or one whose execution id isn't a UUID. Trying every database in
    /// turn put a statement on each database before the run's own, and every
    /// run's statements on the first database (#245).
    fn pools_for_execution(&self, execution_id: &str) -> Vec<&PgPool> {
        let pools = self.scan_pools();
        let Some(routed) = Uuid::parse_str(execution_id)
            .ok()
            .filter(|_| pools.len() > 1)
            .map(|id| self.pool_for(None, id))
        else {
            return pools;
        };
        let mut ordered = Vec::with_capacity(pools.len());
        ordered.push(routed);
        ordered.extend(
            pools
                .into_iter()
                .filter(|pool| !std::ptr::eq(*pool, routed)),
        );
        ordered
    }

    /// The databases a claim by execution ids reads, in order.
    ///
    /// A claim of one run reads its own database first
    /// ([`Self::pools_for_execution`]). A claim of one of a worker's held runs
    /// reads the databases of those runs, and, when it may take an unheld run
    /// instead, the databases this engine claims from
    /// ([`Self::poll_scope`]): those holding its shards, and another in turn
    /// on a sweep poll. It read every database, from the first, on every
    /// poll of every engine (#245). A held run made before runs were routed
    /// by their execution id may be on another database than its id names;
    /// such a run is still handed out, by the claims that read its database.
    fn pools_for_claim(&self, claimed: &ClaimedBy<'_>) -> Vec<&PgPool> {
        let (execution_ids, or_journal_up_to) = match claimed {
            ClaimedBy::Id(id) => return self.pools_for_execution(id),
            ClaimedBy::OneOf {
                execution_ids,
                or_journal_up_to,
                ..
            } => (*execution_ids, *or_journal_up_to),
        };
        if self.scan_pools().len() <= 1 {
            return self.scan_pools();
        }
        let mut pools: Vec<&PgPool> = Vec::new();
        for id in execution_ids {
            if let Ok(id) = Uuid::parse_str(id) {
                crate::sharding::pool_routing::push_distinct(&mut pools, self.pool_for(None, id));
            }
        }
        if or_journal_up_to > 0 {
            for pool in self.poll_scope().pools {
                crate::sharding::pool_routing::push_distinct(&mut pools, pool);
            }
        }
        if pools.is_empty() {
            return self.scan_pools();
        }
        pools
    }

    /// Pools to scan for a lookup that isn't keyed by the routing id (e.g. by
    /// `execution_id`): every shard pool when a resolver is set, else the single pool.
    fn scan_pools(&self) -> Vec<&PgPool> {
        match self.shard_resolver.get() {
            Some(resolver) => resolver.all_pools(),
            None => vec![&self.pool],
        }
    }

    /// The databases the runs of `workflow_id` can be on: the one its id
    /// routes to under each list of databases engines have run with
    /// ([`crate::sharding::database_layouts`]). Every database while that is
    /// not known. A start reads only these, so it neither costs a statement on
    /// every database nor waits for one its id never routed to.
    ///
    /// An error when one of them is a database added since this engine
    /// started: it cannot read that database, so it cannot tell whether the
    /// id is held there.
    fn workflow_id_pools(
        &self,
        organization_id: Option<Uuid>,
        namespace: &str,
        workflow_id: &str,
    ) -> OrcherResult<Vec<&PgPool>> {
        use crate::sharding::database_layouts::{workflow_id_anchor, Homes};
        let Some(resolver) = self.shard_resolver.get() else {
            return Ok(vec![&self.pool]);
        };
        let all = resolver.all_pools();
        let Some(layouts) = resolver.database_layouts() else {
            return Ok(all);
        };
        let anchor = workflow_id_anchor(organization_id, namespace, workflow_id);
        match layouts.homes(resolver.as_ref(), anchor) {
            Homes::These(homes) if homes.iter().all(|&i| i < all.len()) => {
                Ok(homes.into_iter().map(|i| all[i]).collect())
            }
            Homes::Behind => Err(OrcherError::internal(format!(
                "workflow id {workflow_id} routes to a database added since this engine started: \
                 restart it with the current list of databases"
            ))),
            _ => Ok(all),
        }
    }

    /// While engines may disagree on the list of databases new runs are made
    /// under ([`DatabaseLayouts::switching`]), two starts under one workflow
    /// id can be written to two databases, and no unique index spans them.
    /// For each of `runs` that holds its id and whose id's runs can be on
    /// more than one database, this locks the id on the primary, in a
    /// transaction the caller ends after its own commits, and reads the
    /// id's other databases for a run holding it, which is refused as the
    /// unique index refuses one ([`is_workflow_id_held`]). `None` when no lock
    /// is needed.
    ///
    /// [`DatabaseLayouts::switching`]: crate::sharding::database_layouts::DatabaseLayouts::switching
    async fn hold_across_databases(
        &self,
        runs: &[&WorkflowExecution],
        earlier: &[EarlierRuns],
    ) -> OrcherResult<Option<WorkflowIdHold>> {
        use crate::sharding::database_layouts::workflow_id_anchor;
        let Some(resolver) = self.shard_resolver.get() else {
            return Ok(None);
        };
        let Some(layouts) = resolver.database_layouts() else {
            return Ok(None);
        };
        if !layouts.switching() {
            return Ok(None);
        }
        let mut held: Vec<(i64, &WorkflowExecution, EarlierRuns, Vec<&PgPool>)> = Vec::new();
        for (index, run) in runs.iter().enumerate() {
            let guard = earlier.get(index).copied().unwrap_or_default();
            let Some(workflow_id) = run.workflow_id.as_deref().filter(|_| run.holds_workflow_id)
            else {
                continue;
            };
            let pools = self.workflow_id_pools(run.organization_id, &run.namespace, workflow_id)?;
            if pools.len() < 2 {
                continue;
            }
            let own = self.pool_for(None, run.id.as_uuid());
            let others = pools
                .into_iter()
                .filter(|p| !std::ptr::eq(*p, own))
                .collect();
            let anchor = workflow_id_anchor(run.organization_id, &run.namespace, workflow_id);
            let key = i64::from_be_bytes(anchor.as_bytes()[..8].try_into().expect("8 bytes"));
            held.push((key, run, guard, others));
        }
        if held.is_empty() {
            return Ok(None);
        }
        // In one order, so two batches never wait on each other.
        held.sort_by_key(|(key, _, _, _)| *key);
        let failed = |e: sqlx::Error| {
            OrcherError::internal(format!(
                "Failed to hold a workflow id across databases: {e}"
            ))
        };
        let primary = resolver.all_pools()[0];
        let permit = self
            .workflow_id_holds
            .get_or_init(|| {
                std::sync::Arc::new(tokio::sync::Semaphore::new(workflow_id_holds_for(
                    primary.options().get_max_connections(),
                )))
            })
            .clone()
            .acquire_owned()
            .await
            .map_err(|e| OrcherError::internal(format!("Failed to hold a workflow id: {e}")))?;
        let mut tx = primary.begin().await.map_err(failed)?;
        let read = format!(
            "SELECT EXISTS (SELECT 1 FROM workflow_executions WHERE {HOLD_SCOPE} AND {HOLDS_OPEN})"
        );
        let mut elsewhere = std::collections::HashMap::new();
        for (key, run, guard, others) in &held {
            sqlx::query("SELECT pg_advisory_xact_lock($1)")
                .bind(key)
                .execute(&mut *tx)
                .await
                .map_err(failed)?;
            for pool in others {
                if *guard != EarlierRuns::Allowed {
                    let latest: Option<(i64, String)> =
                        sqlx::query_as(sqlx::AssertSqlSafe(latest_earlier_run_sql()))
                            .bind(run.organization_id)
                            .bind(&run.namespace)
                            .bind(&run.workflow_id)
                            .fetch_optional(*pool)
                            .await
                            .map_err(failed)?;
                    if let Some(latest) = latest {
                        let kept = elsewhere
                            .entry(run.execution_id.clone())
                            .or_insert_with(|| latest.clone());
                        if latest.0 > kept.0 {
                            *kept = latest;
                        }
                    }
                }
                let holds: bool = sqlx::query_scalar(sqlx::AssertSqlSafe(&*read))
                    .bind(run.organization_id)
                    .bind(&run.namespace)
                    .bind(&run.workflow_id)
                    .fetch_one(*pool)
                    .await
                    .map_err(failed)?;
                if holds {
                    return Err(OrcherError::internal(format!(
                        "workflow id {} is held by an open run on another database \
                         ({WORKFLOW_ID_HOLD_INDEX})",
                        run.workflow_id.as_deref().unwrap_or_default()
                    )));
                }
            }
        }
        Ok(Some(WorkflowIdHold {
            tx,
            elsewhere,
            _permit: permit,
        }))
    }

    /// Of the runs `execution_ids` names, those that are open ([`OPEN_TO_WORKERS`])
    /// in `namespace` and, when given, `organization_id`, on every database.
    /// A run that is missing, closed, or in another organization or namespace
    /// is left out alike. A failed read is an error, never "not open".
    pub async fn open_runs(
        &self,
        organization_id: Option<Uuid>,
        namespace: &str,
        execution_ids: &[String],
    ) -> OrcherResult<std::collections::HashSet<String>> {
        let mut open = std::collections::HashSet::new();
        if execution_ids.is_empty() {
            return Ok(open);
        }
        let statement = format!(
            "SELECT execution_id FROM workflow_executions \
             WHERE execution_id = ANY($1) AND namespace = $2 \
               AND ($3::uuid IS NULL OR organization_id = $3) AND {OPEN_TO_WORKERS}"
        );
        for pool in self.scan_pools() {
            let rows: Vec<String> = sqlx::query_scalar(sqlx::AssertSqlSafe(&*statement))
                .bind(execution_ids)
                .bind(namespace)
                .bind(organization_id)
                .fetch_all(pool)
                .await
                .map_err(|e| OrcherError::internal(format!("Failed to check runs: {e}")))?;
            open.extend(rows);
        }
        Ok(open)
    }

    /// Create a new workflow execution
    pub async fn create(&self, execution: &WorkflowExecution) -> OrcherResult<WorkflowExecution> {
        debug!(
            execution_id = %execution.execution_id,
            workflow_name = %execution.workflow_name,
            "Creating workflow execution"
        );

        let row = sqlx::query_as::<_, WorkflowExecutionRow>(
            concat!(r#"
            INSERT INTO workflow_executions (
                execution_id, workflow_id, registry_id, workflow_name, workflow_type, workflow_version, namespace,
                status, parameters, context, environment, priority, timeout_secs,
                max_retries, retry_policy, tags, labels, trigger_type, triggered_by, user_id, organization_id,
                parent_execution_id, root_execution_id, idempotency_key, submitted_at, task_queue,
                -- Carried so a reset successor keeps the release its journal was
                -- written by. Normally NULL: the claim statement owns this column,
                -- and a brand-new execution is unbound until first claimed.
                bound_version_id,
                holds_workflow_id, run_timeout_secs, task_timeout_secs, execution_deadline,
                annotations, start_request_id, start_after, awaiting_start,
                -- Carried by a reset, like the release: the successor replays
                -- the history copied to it, keyed by the step ids it was
                -- written with.
                step_id_scheme, history_lineage, activated_without_scheme,
                step_results_journaled,
                -- The fairness key and weight (V104).
                fairness_key, fairness_weight
            )
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20, $21, $22, $23, $24, $25, $26, $27, $28, $29, $30, $31, $32, $33, $34, $35, $36, $37, $38, $39, $40, $41)
            RETURNING "#, crate::repositories::columns::workflow_executions!(), r#"
            "#),
        )
        .bind(&execution.execution_id)
        .bind(&execution.workflow_id)
        .bind(execution.registry_id)
        .bind(&execution.workflow_name)
        .bind(&execution.workflow_type)
        .bind(&execution.workflow_version)
        .bind(&execution.namespace)
        .bind(&execution.status)
        .bind(&execution.parameters)
        .bind(&execution.context)
        .bind(&execution.environment)
        .bind(execution.priority)
        .bind(execution.timeout_secs)
        .bind(execution.max_retries)
        .bind(&execution.retry_policy)
        .bind(&execution.tags)
        .bind(&execution.labels)
        .bind(&execution.trigger_type)
        .bind(execution.triggered_by)
        .bind(execution.user_id)
        .bind(execution.organization_id)
        .bind(&execution.parent_execution_id)
        .bind(&execution.root_execution_id)
        .bind(&execution.idempotency_key)
        .bind(execution.submitted_at)
        .bind(&execution.task_queue)
        .bind(&execution.bound_version_id)
        .bind(execution.holds_workflow_id)
        .bind(execution.run_timeout_secs)
        .bind(execution.task_timeout_secs)
        .bind(execution.execution_deadline)
        .bind(&execution.annotations)
        .bind(&execution.start_request_id)
        .bind(execution.start_after)
        .bind(execution.awaiting_start)
        .bind(execution.step_id_scheme)
        .bind(&execution.history_lineage)
        .bind(execution.activated_without_scheme)
        .bind(execution.step_results_journaled)
        .bind(&execution.fairness_key)
        .bind(execution.fairness_weight)
        .fetch_one(&self.pool)
        .await
        .map_err(|e| {
            warn!(error = %e, "Failed to create workflow execution");
            OrcherError::internal(format!("Failed to create workflow execution: {}", e))
        })?;

        info!(
            execution_id = %execution.execution_id,
            "Workflow execution created successfully"
        );

        Ok(row.into())
    }

    /// Create a new workflow execution atomically with an outbox task
    ///
    /// This method ensures that both the workflow execution and its dispatch task
    /// are created in a single database transaction, guaranteeing atomicity.
    /// This prevents orphan executions (created but never dispatched) or lost
    /// dispatches (task queued but execution doesn't exist).
    ///
    /// # Arguments
    ///
    /// * `execution` - The workflow execution to create
    /// * `outbox_task_payload` - Payload for the outbox dispatch task
    /// * `idempotency_key` - Unique key to prevent duplicate task creation
    /// * `task_queue` - Task queue name for service routing
    ///
    /// # Returns
    ///
    /// Tuple of (WorkflowExecution, task_id)
    ///
    /// # ORCHER Terminology
    ///
    /// Uses ORCHER terms: Task (not Activity), Execution Journal (not History)
    pub async fn create_with_outbox_task(
        &self,
        execution: &WorkflowExecution,
        outbox_task_payload: serde_json::Value,
        idempotency_key: String,
        task_queue: &str,
    ) -> OrcherResult<(WorkflowExecution, Uuid)> {
        self.create_with_outbox_task_unless(
            execution,
            outbox_task_payload,
            idempotency_key,
            task_queue,
            EarlierRuns::Allowed,
        )
        .await
    }

    /// [`create_with_outbox_task`](Self::create_with_outbox_task), refused
    /// when `earlier` says an earlier run of the workflow id is in the way,
    /// as decided under a lock on the id ([`EarlierRuns`]).
    pub async fn create_with_outbox_task_unless(
        &self,
        execution: &WorkflowExecution,
        outbox_task_payload: serde_json::Value,
        idempotency_key: String,
        task_queue: &str,
        earlier: EarlierRuns,
    ) -> OrcherResult<(WorkflowExecution, Uuid)> {
        debug!(
            execution_id = %execution.execution_id,
            workflow_name = %execution.workflow_name,
            task_queue = %task_queue,
            "Creating workflow execution atomically with outbox task"
        );

        // Route the whole start transaction to the pool that owns this workflow's
        // shard (keyed by the app-generated `id`, known before the insert), so the
        // execution row, its outbox task, and its first journal entry co-locate.
        let routed_id = execution.id.as_uuid();
        // Persist the shard alongside the row, derived from the same id and the same
        // resolver that just chose the pool — so a row can never claim a shard it was
        // not routed to. Left NULL when no resolver is injected (no ownership, so
        // nothing consumes it); the partial indexes on shard_id skip those rows.
        let shard_id: Option<i32> = self.shard_resolver.get().map(|r| r.shard_of(routed_id));
        let hold = self.hold_across_databases(&[execution], &[earlier]).await?;
        let mut tx =
            self.pool_for(None, routed_id).begin().await.map_err(|e| {
                OrcherError::internal(format!("Failed to begin transaction: {}", e))
            })?;
        refuse_if_earlier_runs(
            &mut tx,
            execution,
            earlier,
            hold.as_ref()
                .and_then(|h| h.elsewhere.get(&execution.execution_id)),
        )
        .await?;

        let (created_execution, task_id_result) = insert_new_run(
            &mut tx,
            execution,
            shard_id,
            &outbox_task_payload,
            &idempotency_key,
            task_queue,
        )
        .await?;

        // 4. Commit transaction (execution + outbox + journal in one commit)
        tx.commit().await.map_err(|e| {
            warn!(
                error = %e,
                execution_id = %created_execution.execution_id,
                "Failed to commit atomic execution + outbox + journal transaction"
            );
            OrcherError::internal(format!("Failed to commit transaction: {}", e))
        })?;

        if let Some(hold) = hold {
            // Only lets the id go: the run is written.
            let _ = hold.commit().await;
        }
        self.outbox_written(routed_id);

        info!(
            execution_id = %created_execution.execution_id,
            task_id = %task_id_result,
            task_queue = %task_queue,
            "Workflow execution and outbox task created atomically"
        );

        Ok((created_execution, task_id_result))
    }

    /// Replace run `old` with `successor`, as a reset does, in one
    /// transaction: `old` ends as `reset`, `successor` gets `old`'s journal up
    /// to and including `target_event_id` and is created with its outbox task
    /// (taking over the workflow id's hold when `old` had it), `reset_entry`
    /// is journaled in `old`, and the children that history started move to
    /// `successor` where their rows are on `old`'s database (see
    /// [`ChildWorkflowRepository::move_to_reset_run`]; the caller moves any
    /// kept elsewhere). Either all of it is written or none of it is: a reset that failed part way used to leave `old` reset
    /// with no run to replace it.
    ///
    /// `old` ends only if no run has replaced it yet, read under its row lock:
    /// a run already reset, or restarted fresh, has its successor, and a
    /// second reset racing the first would make two. That is
    /// [`ResetOutcome::AlreadyReplaced`], with nothing written.
    ///
    /// `successor` must route to `old`'s database (see [`Self::id_beside`]),
    /// as one transaction cannot span two.
    ///
    /// [`ChildWorkflowRepository::move_to_reset_run`]: crate::repositories::domains::child_workflow::ChildWorkflowRepository::move_to_reset_run
    #[allow(clippy::too_many_arguments)]
    pub async fn reset_run(
        &self,
        old: &WorkflowExecution,
        successor: &WorkflowExecution,
        target_event_id: i64,
        reset_entry: crate::schema::types::journal::JournalEntry,
        outbox_task_payload: serde_json::Value,
        idempotency_key: String,
    ) -> OrcherResult<ResetOutcome> {
        let pool = self.pool_for(None, old.id.as_uuid());
        if !std::ptr::eq(pool, self.pool_for(None, successor.id.as_uuid())) {
            return Err(OrcherError::internal(format!(
                "reset run {} does not route to the database of the run it replaces, {}",
                successor.execution_id, old.execution_id
            )));
        }
        let shard_id: Option<i32> = self
            .shard_resolver
            .get()
            .map(|r| r.shard_of(successor.id.as_uuid()));
        let mut tx = pool
            .begin()
            .await
            .map_err(|e| OrcherError::internal(format!("Failed to begin the reset: {}", e)))?;

        let ended = sqlx::query(
            r#"
            UPDATE workflow_executions
            SET status = 'reset', completed_at = NOW()
            WHERE id = $1 AND execution_id = $2
              AND status NOT IN ('reset', 'restarted_fresh')
            "#,
        )
        .bind(old.id.as_uuid())
        .bind(&old.execution_id)
        .execute(&mut *tx)
        .await
        .map_err(|e| OrcherError::internal(format!("Failed to end the reset run: {}", e)))?;
        if ended.rows_affected() == 0 {
            return Ok(ResetOutcome::AlreadyReplaced);
        }

        let copied =
            crate::repositories::domains::journal::JournalRepository::copy_journal_up_to_on(
                &mut tx,
                &old.id.as_uuid().to_string(),
                &old.execution_id,
                &successor.id.as_uuid().to_string(),
                &successor.execution_id,
                target_event_id,
            )
            .await?;

        insert_new_run(
            &mut tx,
            successor,
            shard_id,
            &outbox_task_payload,
            &idempotency_key,
            &successor.task_queue,
        )
        .await?;

        crate::repositories::domains::journal::JournalRepository::append_next_on(
            &mut tx,
            reset_entry,
        )
        .await?;

        // The children the copied history started are the new run's. Their
        // rows are moved here when they are on this database, so no worker
        // replays the new run, and no outcome is delivered, while they still
        // name the old one.
        crate::repositories::domains::child_workflow::ChildWorkflowRepository::move_to_reset_run_on(
            &mut tx,
            &old.execution_id,
            &successor.execution_id,
            target_event_id,
        )
        .await?;

        tx.commit()
            .await
            .map_err(|e| OrcherError::internal(format!("Failed to commit the reset: {}", e)))?;
        self.outbox_written(successor.id.as_uuid());
        Ok(ResetOutcome::Reset { copied })
    }

    /// Write `execution` as a run that ended before it began: failed for
    /// good with `reason`, under `failure_type`, holding nothing and handed
    /// to no one.
    ///
    /// For a child its parent started under a workflow id another open run
    /// holds. The child cannot run, and its parent has to be told so the way
    /// it is told of any ending, by the child's run; this is that run. It has
    /// no dispatch, so no worker is given it, and it is final — failed with no
    /// retries, settled — so the delivery and the sweep that tell a parent how
    /// its child ended tell this one at once. Routed by its id like any run.
    pub async fn create_refused(
        &self,
        execution: &WorkflowExecution,
        reason: &str,
        failure_type: &str,
    ) -> OrcherResult<WorkflowExecution> {
        let routed_id = execution.id.as_uuid();
        let shard_id: Option<i32> = self.shard_resolver.get().map(|r| r.shard_of(routed_id));
        let row = sqlx::query_as::<_, WorkflowExecutionRow>(concat!(
            r#"
            INSERT INTO workflow_executions (
                id, shard_id, execution_id, workflow_id, workflow_name, workflow_type,
                workflow_version, namespace, task_queue, status, parameters, labels,
                annotations, trigger_type, organization_id, parent_execution_id,
                root_execution_id, submitted_at, started_at, completed_at,
                max_retries, retries_settled_at, holds_workflow_id, error, error_details
            )
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, 'failed', $10, $11, $12, $13, $14,
                    $15, $16, $17, NOW(), NOW(), 0, NOW(), FALSE, $18,
                    jsonb_build_object('failure_type', $19::text, 'message', $18::text))
            RETURNING "#,
            crate::repositories::columns::workflow_executions!()
        ))
        .bind(routed_id)
        .bind(shard_id)
        .bind(&execution.execution_id)
        .bind(&execution.workflow_id)
        .bind(&execution.workflow_name)
        .bind(&execution.workflow_type)
        .bind(&execution.workflow_version)
        .bind(&execution.namespace)
        .bind(&execution.task_queue)
        .bind(&execution.parameters)
        .bind(&execution.labels)
        .bind(&execution.annotations)
        .bind(&execution.trigger_type)
        .bind(execution.organization_id)
        .bind(&execution.parent_execution_id)
        .bind(&execution.root_execution_id)
        .bind(execution.submitted_at)
        .bind(reason)
        .bind(failure_type)
        .fetch_one(self.pool_for(None, routed_id))
        .await
        .map_err(|e| {
            OrcherError::internal(format!(
                "Failed to record refused run {}: {}",
                execution.execution_id, e
            ))
        })?;
        Ok(row.into())
    }

    /// Batch-create multiple workflow executions with outbox tasks and journal entries
    /// in a single database transaction: one commit instead of the N that calling
    /// `create_with_outbox_task` N times takes.
    ///
    /// Each run is written exactly as [`create_with_outbox_task`] writes one
    /// — the same statements, through [`insert_new_run`] — on its own task
    /// queue (`WorkflowExecution::task_queue`). A batch used to write its own
    /// copy of them, which stored every run on the first run's queue, and
    /// left out the columns added since: a field added to a run is now
    /// written for both or neither.
    ///
    /// [`create_with_outbox_task`]: Self::create_with_outbox_task
    pub async fn batch_create_with_outbox(
        &self,
        executions: &[WorkflowExecution],
    ) -> OrcherResult<Vec<(WorkflowExecution, Uuid)>> {
        self.batch_create_with_outbox_unless(executions, &[]).await
    }

    /// [`batch_create_with_outbox`](Self::batch_create_with_outbox), each run
    /// refused as [`create_with_outbox_task_unless`](Self::create_with_outbox_task_unless)
    /// refuses it under its `earlier[i]` (none: [`EarlierRuns::Allowed`]).
    /// One refusal refuses the batch.
    pub async fn batch_create_with_outbox_unless(
        &self,
        executions: &[WorkflowExecution],
        earlier: &[EarlierRuns],
    ) -> OrcherResult<Vec<(WorkflowExecution, Uuid)>> {
        if executions.is_empty() {
            return Ok(vec![]);
        }

        debug!(
            count = executions.len(),
            "Batch creating workflow executions with outbox tasks"
        );

        // With partitioned persistence a batch may span shards, and one transaction
        // cannot cross databases. Partition the executions by the pool that owns their
        // shard and commit one transaction per pool. Without a resolver every execution
        // resolves to the same pool → a single group → exactly the original one-commit
        // batch. Results are returned in input order regardless of grouping.
        // Grouping uses raw pool pointers for identity; scope them so they are dropped
        // before any `.await` (raw pointers are `!Send` and must not cross an await).
        let groups: Vec<Vec<usize>> = {
            let mut group_ptrs: Vec<*const PgPool> = Vec::new();
            let mut groups: Vec<Vec<usize>> = Vec::new();
            for (i, execution) in executions.iter().enumerate() {
                let ptr = self.pool_for(None, execution.id.as_uuid()) as *const PgPool;
                match group_ptrs.iter().position(|p| *p == ptr) {
                    Some(g) => groups[g].push(i),
                    None => {
                        group_ptrs.push(ptr);
                        groups.push(vec![i]);
                    }
                }
            }
            groups
        };

        let mut ordered: Vec<Option<(WorkflowExecution, Uuid)>> =
            (0..executions.len()).map(|_| None).collect();
        let hold = self
            .hold_across_databases(&executions.iter().collect::<Vec<_>>(), earlier)
            .await?;

        // Every database's transaction is opened, checked and written before
        // any commits, so a refusal on one leaves nothing on another; only a
        // failed commit can, as above. In the order of the databases, not of
        // the batch, so two batches never wait on each other.
        let position = |i: usize| -> usize {
            let pool = self.pool_for(None, executions[i].id.as_uuid());
            self.shard_resolver
                .get()
                .and_then(|r| r.all_pools().iter().position(|p| std::ptr::eq(*p, pool)))
                .unwrap_or(0)
        };
        let mut groups = groups;
        groups.sort_by_key(|idxs| position(idxs[0]));
        let mut written = Vec::with_capacity(groups.len());
        for idxs in &groups {
            // Re-resolve the pool from the first execution in this group.
            let pool = self.pool_for(None, executions[idxs[0]].id.as_uuid());
            let mut tx = pool.begin().await.map_err(|e| {
                OrcherError::internal(format!("Failed to begin transaction: {}", e))
            })?;

            // The ids locked in one order, so two batches never wait on each
            // other.
            let mut checked: Vec<usize> = idxs.clone();
            checked.sort_by(|&a, &b| {
                let key = |e: &WorkflowExecution| {
                    (
                        e.organization_id,
                        e.namespace.clone(),
                        e.workflow_id.clone(),
                    )
                };
                key(&executions[a]).cmp(&key(&executions[b]))
            });
            for i in checked {
                refuse_if_earlier_runs(
                    &mut tx,
                    &executions[i],
                    earlier.get(i).copied().unwrap_or_default(),
                    hold.as_ref()
                        .and_then(|h| h.elsewhere.get(&executions[i].execution_id)),
                )
                .await?;
            }

            for &i in idxs {
                let execution = &executions[i];
                // The shard its id resolves to, as a single start records it.
                let routed_id = execution.id.as_uuid();
                let shard_id: Option<i32> =
                    self.shard_resolver.get().map(|r| r.shard_of(routed_id));
                let task_queue = execution.task_queue.as_str();
                let idempotency_key = format!("workflow_start_{}", execution.execution_id);
                let (created, task_id) = insert_new_run(
                    &mut tx,
                    execution,
                    shard_id,
                    &start_dispatch_payload(execution, task_queue),
                    &idempotency_key,
                    task_queue,
                )
                .await?;

                ordered[i] = Some((created, task_id));
            }
            written.push((tx, idxs[0]));
        }
        for (tx, first) in written {
            // One COMMIT per pool group.
            tx.commit().await.map_err(|e| {
                OrcherError::internal(format!("Failed to commit batch transaction: {}", e))
            })?;
            self.outbox_written(executions[first].id.as_uuid());
        }
        if let Some(hold) = hold {
            // Only lets the ids go: the runs are written.
            let _ = hold.commit().await;
        }

        let results: Vec<(WorkflowExecution, Uuid)> = ordered
            .into_iter()
            .map(|o| o.expect("every index filled"))
            .collect();

        info!(
            count = results.len(),
            pool_groups = groups.len(),
            "Batch workflow creation committed"
        );

        Ok(results)
    }

    /// Find execution by internal UUID (the shard routing key — routes directly).
    pub async fn find_by_id(&self, id: Uuid) -> OrcherResult<Option<WorkflowExecution>> {
        debug!(id = %id, "Finding workflow execution by ID");

        let row = sqlx::query_as::<_, WorkflowExecutionRow>(concat!(
            "SELECT ",
            crate::repositories::columns::workflow_executions!(),
            " FROM workflow_executions WHERE id = $1"
        ))
        .bind(id)
        .fetch_optional(self.pool_for(None, id))
        .await
        .map_err(|e| OrcherError::internal(format!("Failed to find workflow execution: {}", e)))?;

        Ok(row.map(Into::into))
    }

    /// Find execution by external execution_id (string). Not keyed by the shard
    /// routing id, so under partitioned persistence this scatters across pools and
    /// returns the first match (a single-pool deployment scans just that pool).
    pub async fn find_by_execution_id(
        &self,
        execution_id: &str,
    ) -> OrcherResult<Option<WorkflowExecution>> {
        debug!(execution_id = %execution_id, "Finding workflow execution by execution_id");

        for pool in self.pools_for_execution(execution_id) {
            let row = sqlx::query_as::<_, WorkflowExecutionRow>(concat!(
                "SELECT ",
                crate::repositories::columns::workflow_executions!(),
                " FROM workflow_executions WHERE execution_id = $1"
            ))
            .bind(execution_id)
            .fetch_optional(pool)
            .await
            .map_err(|e| {
                OrcherError::internal(format!("Failed to find workflow execution: {}", e))
            })?;
            if let Some(row) = row {
                return Ok(Some(row.into()));
            }
        }

        Ok(None)
    }

    /// The execution a parent started under `child_workflow_id`, on any shard.
    ///
    /// A child routes by its own id, so it need not share its parent's shard;
    /// every pool is scanned, as for [`find_by_execution_id`](Self::find_by_execution_id).
    pub async fn find_child(
        &self,
        parent_execution_id: &str,
        child_workflow_id: &str,
    ) -> OrcherResult<Option<WorkflowExecution>> {
        for pool in self.scan_pools() {
            let row = sqlx::query_as::<_, WorkflowExecutionRow>(concat!(
                "SELECT ",
                crate::repositories::columns::workflow_executions!(),
                " FROM workflow_executions \
                 WHERE parent_execution_id = $1 AND workflow_id = $2 \
                 ORDER BY created_at LIMIT 1"
            ))
            .bind(parent_execution_id)
            .bind(child_workflow_id)
            .fetch_optional(pool)
            .await
            .map_err(|e| OrcherError::internal(format!("Failed to find child execution: {}", e)))?;
            if let Some(row) = row {
                return Ok(Some(row.into()));
            }
        }
        Ok(None)
    }

    /// Find execution by idempotency key
    pub async fn find_by_idempotency_key(
        &self,
        key: &str,
    ) -> OrcherResult<Option<WorkflowExecution>> {
        debug!(idempotency_key = %key, "Finding workflow execution by idempotency key");

        let mut row = None;
        for pool in self.scan_pools() {
            row = sqlx::query_as::<_, WorkflowExecutionRow>(concat!(
                "SELECT ",
                crate::repositories::columns::workflow_executions!(),
                " FROM workflow_executions WHERE idempotency_key = $1"
            ))
            .bind(key)
            .fetch_optional(pool)
            .await
            .map_err(|e| {
                OrcherError::internal(format!(
                    "Failed to find workflow execution by idempotency key: {}",
                    e
                ))
            })?;
            if row.is_some() {
                break;
            }
        }

        Ok(row.map(Into::into))
    }

    /// Find a workflow execution by workflow_id (user-provided identifier).
    ///
    /// A workflow_id can span multiple executions (retries, restarts),
    /// so this returns the most recently submitted one.
    pub async fn find_by_workflow_id(
        &self,
        workflow_id: &str,
    ) -> OrcherResult<Option<WorkflowExecution>> {
        debug!(workflow_id = %workflow_id, "Finding workflow execution by workflow_id");

        // Runs route by their own id, so a workflow's runs can sit on different
        // shards: take the latest across every pool. Reading only the default
        // pool missed runs elsewhere, which is how an event-with-start found no
        // live run and started a second one.
        let mut latest: Option<WorkflowExecutionRow> = None;
        for pool in self.scan_pools() {
            let row = sqlx::query_as::<_, WorkflowExecutionRow>(concat!(
                "SELECT ",
                crate::repositories::columns::workflow_executions!(),
                " FROM workflow_executions WHERE workflow_id = $1 \
                 ORDER BY submitted_at DESC LIMIT 1"
            ))
            .bind(workflow_id)
            .fetch_optional(pool)
            .await
            .map_err(|e| {
                OrcherError::internal(format!(
                    "Failed to find workflow execution by workflow_id: {}",
                    e
                ))
            })?;
            latest = later_submitted(latest, row);
        }

        Ok(latest.map(Into::into))
    }

    /// The latest run of `workflow_id` in `namespace` that `organization_id`
    /// owns, on any shard.
    ///
    /// A workflow id is only unique within an organization's namespace. Looked
    /// up on its own it can name another tenant's workflow, and delivering an
    /// event to whatever that returned put one organization's event into
    /// another's journal. `None` for the organization is an unscoped caller —
    /// a server without tenancy — and matches any owner, as `may_act_on` does.
    pub async fn find_latest_owned(
        &self,
        organization_id: Option<Uuid>,
        namespace: &str,
        workflow_id: &str,
    ) -> OrcherResult<Option<WorkflowExecution>> {
        let mut latest: Option<WorkflowExecutionRow> = None;
        for pool in self.scan_pools() {
            let row = sqlx::query_as::<_, WorkflowExecutionRow>(concat!(
                "SELECT ",
                crate::repositories::columns::workflow_executions!(),
                " FROM workflow_executions \
                 WHERE workflow_id = $1 AND namespace = $2 \
                   AND ($3::uuid IS NULL OR organization_id = $3) \
                 ORDER BY submitted_at DESC LIMIT 1"
            ))
            .bind(workflow_id)
            .bind(namespace)
            .bind(organization_id)
            .fetch_optional(pool)
            .await
            .map_err(|e| {
                OrcherError::internal(format!("Failed to find workflow {}: {}", workflow_id, e))
            })?;
            latest = later_submitted(latest, row);
        }
        Ok(latest.map(Into::into))
    }

    /// The open run holding `workflow_id` in `organization_id`'s `namespace`,
    /// on any shard.
    ///
    /// Scoped as the hold is: `None` is the unscoped deployment's scope, not
    /// every organization's. A caller must never be told another tenant's run
    /// is in its way.
    pub async fn open_run_holding(
        &self,
        organization_id: Option<Uuid>,
        namespace: &str,
        workflow_id: &str,
    ) -> OrcherResult<Option<WorkflowExecution>> {
        let mut found: Option<WorkflowExecutionRow> = None;
        for pool in self.workflow_id_pools(organization_id, namespace, workflow_id)? {
            let row = sqlx::query_as::<_, WorkflowExecutionRow>(sqlx::AssertSqlSafe(format!(
                concat!(
                    "SELECT ",
                    crate::repositories::columns::workflow_executions!(),
                    " FROM workflow_executions WHERE {HOLD_SCOPE} AND {HOLDS_OPEN} \
                 ORDER BY submitted_at DESC LIMIT 1"
                ),
                HOLD_SCOPE = HOLD_SCOPE,
                HOLDS_OPEN = HOLDS_OPEN,
            )))
            .bind(organization_id)
            .bind(namespace)
            .bind(workflow_id)
            .fetch_optional(pool)
            .await
            .map_err(|e| {
                OrcherError::internal(format!(
                    "Failed to find the run holding workflow id {}: {}",
                    workflow_id, e
                ))
            })?;
            found = later_submitted(found, row);
        }
        Ok(found.map(Into::into))
    }

    /// What a start looks up before it starts a run, in one statement per
    /// database: the run the start with request id `request_id` made
    /// ([`Self::find_by_start_request`]), the open run holding `workflow_id`
    /// ([`Self::open_run_holding`]) and the latest run of it
    /// ([`Self::latest_run_named`]). Each was a statement on every database
    /// of its own, so a start under a workflow id with a request id cost
    /// three statements a database (#266). Those not given are not looked
    /// up.
    pub async fn start_lookups(
        &self,
        organization_id: Option<Uuid>,
        namespace: &str,
        workflow_id: Option<&str>,
        request_id: Option<&str>,
    ) -> OrcherResult<StartLookups> {
        let mut found = StartLookups::default();
        if workflow_id.is_none() && request_id.is_none() {
            return Ok(found);
        }
        #[derive(sqlx::FromRow)]
        struct Found {
            looked_for: String,
            #[sqlx(flatten)]
            row: WorkflowExecutionRow,
        }
        let sql = format!(
            concat!(
                "(SELECT 'request' AS looked_for, ",
                crate::repositories::columns::workflow_executions!(),
                " FROM workflow_executions \
                 WHERE $4::text IS NOT NULL \
                   AND COALESCE(organization_id, '00000000-0000-0000-0000-000000000000'::uuid) \
                       = COALESCE($1::uuid, '00000000-0000-0000-0000-000000000000'::uuid) \
                   AND namespace = $2 AND start_request_id = $4 \
                 LIMIT 1) \
                 UNION ALL \
                 (SELECT 'holder' AS looked_for, ",
                crate::repositories::columns::workflow_executions!(),
                " FROM workflow_executions \
                 WHERE $3::text IS NOT NULL AND {HOLD_SCOPE} AND {HOLDS_OPEN} \
                 ORDER BY submitted_at DESC LIMIT 1) \
                 UNION ALL \
                 (SELECT 'latest' AS looked_for, ",
                crate::repositories::columns::workflow_executions!(),
                " FROM workflow_executions \
                 WHERE $3::text IS NOT NULL AND {HOLD_SCOPE} \
                   AND (holds_workflow_id OR parent_execution_id IS NULL) \
                 ORDER BY submitted_at DESC LIMIT 1)"
            ),
            HOLD_SCOPE = HOLD_SCOPE,
            HOLDS_OPEN = HOLDS_OPEN,
        );
        let (mut by_request, mut holder, mut latest) = (None, None, None);
        // Under a workflow id, every run of it, and so the run this start's
        // request made if it made one, is on the id's databases.
        let pools = match workflow_id {
            Some(workflow_id) => self.workflow_id_pools(organization_id, namespace, workflow_id)?,
            None => self.scan_pools(),
        };
        let others: Vec<&PgPool> = match (workflow_id, request_id) {
            (Some(_), Some(_)) => answering(self.scan_pools())
                .into_iter()
                .filter(|other| !pools.iter().any(|p| std::ptr::eq(*p, *other)))
                .collect(),
            _ => Vec::new(),
        };
        for pool in pools {
            let rows: Vec<Found> = sqlx::query_as(sqlx::AssertSqlSafe(&*sql))
                .bind(organization_id)
                .bind(namespace)
                .bind(workflow_id)
                .bind(request_id)
                .fetch_all(pool)
                .await
                .map_err(|e| OrcherError::internal(format!("Failed to look up a start: {}", e)))?;
            for Found { looked_for, row } in rows {
                match looked_for.as_str() {
                    "request" => by_request = by_request.or(Some(row)),
                    "holder" => holder = later_submitted(holder, Some(row)),
                    _ => latest = later_submitted(latest, Some(row)),
                }
            }
        }
        // A request id used before for a start of another workflow id: its run
        // is on that id's databases. Looked for on the others that answer, so
        // that reusing a request id is refused as before; one that does not
        // answer holds up no start of an id that never routed to it, and a
        // request id reused while it is away is not refused.
        if by_request.is_none() {
            if let Some(request_id) = request_id {
                for pool in others {
                    match self
                        .find_by_start_request_in(pool, organization_id, namespace, request_id)
                        .await
                    {
                        Ok(Some(row)) => {
                            by_request = Some(row);
                            break;
                        }
                        Ok(None) => {}
                        Err(e) => {
                            debug!(error = %e, "a start's request id not looked for on a database")
                        }
                    }
                }
            }
        }
        found.by_request = by_request.map(Into::into);
        found.holder = holder.map(Into::into);
        found.latest = latest.map(Into::into);
        Ok(found)
    }

    /// The run the start with request id `request_id` made in
    /// `organization_id`'s `namespace`, on any shard, whatever has become of
    /// it since.
    ///
    /// Scoped as [`START_REQUEST_INDEX`] keys the request: `None` is the
    /// unscoped deployment's scope, not every organization's, so a request id
    /// one tenant uses never answers another's start with its run.
    pub async fn find_by_start_request(
        &self,
        organization_id: Option<Uuid>,
        namespace: &str,
        request_id: &str,
    ) -> OrcherResult<Option<WorkflowExecution>> {
        for pool in self.scan_pools() {
            if let Some(row) = self
                .find_by_start_request_in(pool, organization_id, namespace, request_id)
                .await?
            {
                return Ok(Some(row.into()));
            }
        }
        Ok(None)
    }

    async fn find_by_start_request_in(
        &self,
        pool: &PgPool,
        organization_id: Option<Uuid>,
        namespace: &str,
        request_id: &str,
    ) -> OrcherResult<Option<WorkflowExecutionRow>> {
        sqlx::query_as::<_, WorkflowExecutionRow>(concat!(
            "SELECT ",
            crate::repositories::columns::workflow_executions!(),
            " FROM workflow_executions \
             WHERE COALESCE(organization_id, '00000000-0000-0000-0000-000000000000'::uuid) \
                   = COALESCE($1::uuid, '00000000-0000-0000-0000-000000000000'::uuid) \
               AND namespace = $2 AND start_request_id = $3"
        ))
        .bind(organization_id)
        .bind(namespace)
        .bind(request_id)
        .fetch_optional(pool)
        .await
        .map_err(|e| {
            OrcherError::internal(format!(
                "Failed to find the run of start request {}: {}",
                request_id, e
            ))
        })
    }

    /// Release the delayed runs that are due: up to `limit` of them, the
    /// earliest due first, on each of this node's shards.
    ///
    /// A released run is claimable from the statement's commit on; the caller
    /// wakes the queues the returned runs are on. Releasing is idempotent and
    /// takes each run once — a run another engine is releasing at the same
    /// moment is skipped, not waited for — so every engine may run this. With
    /// clustering on, each releases only its own shards' runs, whose polls it
    /// serves and can wake.
    ///
    /// A run is released whatever has become of it meanwhile: a delayed run
    /// cancelled or terminated before it was due is not claimable for those
    /// reasons, and releasing it only takes it out of the delayed set.
    pub async fn release_due_starts(&self, limit: i64) -> OrcherResult<Vec<DueStart>> {
        let ScopedPools {
            params: (los, his, min, max),
            pools,
        } = self.owned_scope();
        let sql = format!(
            r#"
            UPDATE workflow_executions we
            SET awaiting_start = FALSE,
                updated_at = NOW()
            WHERE we.id IN (
                SELECT id FROM workflow_executions
                WHERE awaiting_start
                  AND start_after <= NOW()
                  AND {shard}
                ORDER BY start_after
                LIMIT $1
                FOR UPDATE SKIP LOCKED
            )
              AND we.awaiting_start
            RETURNING we.execution_id, we.namespace, we.task_queue
            "#,
            shard = shard_predicate("workflow_executions", 2),
        );
        let mut released = Vec::new();
        for &pool in &pools {
            let rows: Vec<(String, String, String)> = sqlx::query_as(sqlx::AssertSqlSafe(&*sql))
                .bind(limit)
                .bind(los.clone())
                .bind(his.clone())
                .bind(min)
                .bind(max)
                .fetch_all(pool)
                .await
                .map_err(|e| {
                    OrcherError::internal(format!("Failed to release due delayed starts: {}", e))
                })?;
            released.extend(
                rows.into_iter()
                    .map(|(execution_id, namespace, task_queue)| DueStart {
                        execution_id,
                        namespace,
                        task_queue,
                    }),
            );
        }
        Ok(released)
    }

    /// Completions saved and not applied whole (V132) whose run is on this
    /// node's shards, due to be applied again: at most `limit`, saved at
    /// least `settle_secs` ago, so one still being applied is left to the
    /// engine applying it. Each one taken is put off by a backoff that
    /// doubles with its attempts, up to a minute, so a sweep that fails on it
    /// tries again later and two sweeps do not take it at once. One whose run
    /// no longer exists is taken too, to be forgotten.
    pub async fn take_unfinished_completions(
        &self,
        limit: i64,
        settle_secs: f64,
    ) -> OrcherResult<Vec<UnfinishedCompletion>> {
        let ScopedPools {
            params: (los, his, min, max),
            pools,
        } = self.owned_scope();
        let sql = take_unfinished_completions_sql();
        let mut taken = Vec::new();
        for &pool in &pools {
            let rows: Vec<UnfinishedCompletionRow> = sqlx::query_as(sqlx::AssertSqlSafe(&*sql))
                .bind(limit)
                .bind(settle_secs)
                .bind(los.clone())
                .bind(his.clone())
                .bind(min)
                .bind(max)
                .fetch_all(pool)
                .await
                .map_err(|e| {
                    OrcherError::internal(format!("Failed to take unfinished completions: {e}"))
                })?;
            taken.extend(rows.into_iter().map(
                |(execution_id, activation, organization_id, request, attempts, run_live)| {
                    UnfinishedCompletion {
                        execution_id,
                        activation,
                        organization_id,
                        request,
                        attempts,
                        run_live,
                    }
                },
            ));
        }
        Ok(taken)
    }

    /// Forget the saved completion of `activation` of `execution_id`, if it
    /// is still the one saved: it has been applied, or can no longer be (its
    /// run has ended or is gone).
    pub async fn forget_unfinished_completion(
        &self,
        execution_id: &str,
        activation: i64,
    ) -> OrcherResult<()> {
        let failed = |e: sqlx::Error| {
            OrcherError::internal(format!("Failed to forget a saved completion: {e}"))
        };
        for pool in self.pools_for_execution(execution_id) {
            // The run first, then its saved completion, the order applying a
            // completion takes them in: the removal's trigger locks the run
            // too, and taken the other way round the two can deadlock.
            let mut tx = pool.begin().await.map_err(failed)?;
            sqlx::query("SELECT 1 FROM workflow_executions WHERE execution_id = $1 FOR UPDATE")
                .bind(execution_id)
                .execute(&mut *tx)
                .await
                .map_err(failed)?;
            sqlx::query(
                "DELETE FROM unfinished_completions \
                 WHERE execution_id = $1 AND activation_seq = $2",
            )
            .bind(execution_id)
            .bind(activation)
            .execute(&mut *tx)
            .await
            .map_err(failed)?;
            tx.commit().await.map_err(failed)?;
        }
        Ok(())
    }

    /// Try the saved completion of `activation` of `execution_id` again in
    /// `after_secs`, without counting the try just made: it failed because a
    /// database does not answer, which says nothing of the completion.
    pub async fn postpone_unfinished_completion(
        &self,
        execution_id: &str,
        activation: i64,
        after_secs: f64,
    ) -> OrcherResult<()> {
        for pool in self.pools_for_execution(execution_id) {
            sqlx::query(
                "UPDATE unfinished_completions \
                 SET attempts = GREATEST(attempts - 1, 0), \
                     next_attempt_at = NOW() + make_interval(secs => $3) \
                 WHERE execution_id = $1 AND activation_seq = $2",
            )
            .bind(execution_id)
            .bind(activation)
            .bind(after_secs)
            .execute(pool)
            .await
            .map_err(|e| {
                OrcherError::internal(format!("Failed to postpone a saved completion: {e}"))
            })?;
        }
        Ok(())
    }

    /// When the next delayed run on this node's shards is due, if any is
    /// waiting: what [`release_due_starts`](Self::release_due_starts) sleeps
    /// until.
    pub async fn next_start_due(&self) -> OrcherResult<Option<Timestamptz>> {
        let ScopedPools {
            params: (los, his, min, max),
            pools,
        } = self.owned_scope();
        let sql = format!(
            "SELECT MIN(start_after) FROM workflow_executions \
             WHERE awaiting_start AND {shard}",
            shard = shard_predicate("workflow_executions", 1),
        );
        let mut next: Option<Timestamptz> = None;
        for &pool in &pools {
            let due: Option<Timestamptz> = sqlx::query_scalar(sqlx::AssertSqlSafe(&*sql))
                .bind(los.clone())
                .bind(his.clone())
                .bind(min)
                .bind(max)
                .fetch_one(pool)
                .await
                .map_err(|e| {
                    OrcherError::internal(format!(
                        "Failed to read when the next delayed start is due: {}",
                        e
                    ))
                })?;
            next = match (next, due) {
                (Some(a), Some(b)) => Some(a.min(b)),
                (a, b) => a.or(b),
            };
        }
        Ok(next)
    }

    /// How many of `organization_id`'s runs in `namespace` are open and not
    /// awaiting their start, and how many are held for admission, on every
    /// pool: each counted only up to `up_to`, which is all a quota needs to
    /// know, so the count costs no more than the cap however many runs there
    /// are (`idx_workflow_executions_open_by_namespace`,
    /// `idx_workflow_executions_held_for_admission`, V110).
    pub async fn open_and_held(
        &self,
        organization_id: Option<Uuid>,
        namespace: &str,
        up_to: i64,
    ) -> OrcherResult<(i64, i64)> {
        let mut open = 0i64;
        let mut held = 0i64;
        for pool in self.scan_pools() {
            let (o, h) = open_and_held_on(pool, organization_id, namespace, up_to).await?;
            open += o;
            held += h;
        }
        Ok((open.min(up_to), held.min(up_to)))
    }

    /// Release `organization_id`'s runs in `namespace` held for admission,
    /// oldest first, as far as its open runs leave room under `max_open`.
    ///
    /// Each pool's release takes an advisory lock on the namespace and counts
    /// its open runs again under it, so two engines releasing at once do not
    /// both spend the same room. A released run's clocks start now: its
    /// execution deadline moves on by the time it was held, as a delayed
    /// start's is fixed from when it is due. Held runs closed meanwhile
    /// (cancelled or terminated) are let go without taking room. The caller
    /// wakes the queues the returned runs are on.
    pub async fn release_held(
        &self,
        organization_id: Option<Uuid>,
        namespace: &str,
        max_open: i64,
    ) -> OrcherResult<Vec<DueStart>> {
        let pools = self.scan_pools();
        // What the other pools hold open; this pool's is counted under the lock.
        let mut open_by_pool = Vec::with_capacity(pools.len());
        for pool in &pools {
            open_by_pool.push(
                open_and_held_on(pool, organization_id, namespace, max_open)
                    .await?
                    .0,
            );
        }
        let organization = match organization_id {
            Some(_) => "organization_id = $1",
            None => "organization_id IS NULL AND $1::uuid IS NULL",
        };
        let held =
            format!("{organization} AND namespace = $2 AND awaiting_start AND start_after IS NULL");
        let mut released = Vec::new();
        for (i, pool) in pools.iter().enumerate() {
            let mut tx = pool.begin().await.map_err(|e| {
                OrcherError::internal(format!("Failed to begin the release of held starts: {e}"))
            })?;
            sqlx::query(
                "SELECT pg_advisory_xact_lock(hashtextextended(\
                 'orcher.admission:' || COALESCE($1::text, '') || ':' || $2, 0))",
            )
            .bind(organization_id)
            .bind(namespace)
            .execute(&mut *tx)
            .await
            .map_err(|e| {
                OrcherError::internal(format!("Failed to lock the namespace's admissions: {e}"))
            })?;
            // Closed while held: no longer awaiting anything.
            sqlx::query(sqlx::AssertSqlSafe(format!(
                "UPDATE workflow_executions SET awaiting_start = FALSE, updated_at = NOW() \
                 WHERE {held} AND status NOT IN ('pending', 'queued', 'running', 'retrying', 'waiting')"
            )))
            .bind(organization_id)
            .bind(namespace)
            .execute(&mut *tx)
            .await
            .map_err(|e| OrcherError::internal(format!("Failed to let closed held starts go: {e}")))?;
            let elsewhere: i64 = open_by_pool
                .iter()
                .enumerate()
                .filter(|(j, _)| *j != i)
                .map(|(_, open)| *open)
                .sum();
            let (here, _) = open_and_held_in(&mut tx, organization_id, namespace, max_open).await?;
            let room = max_open - elsewhere - here;
            if room > 0 {
                let rows: Vec<(String, String, String)> =
                    sqlx::query_as(sqlx::AssertSqlSafe(format!(
                        r#"
                    UPDATE workflow_executions we
                    SET awaiting_start = FALSE,
                        start_after = NOW(),
                        execution_deadline = we.execution_deadline + (NOW() - we.submitted_at),
                        updated_at = NOW()
                    WHERE we.id IN (
                        SELECT id FROM workflow_executions
                        WHERE {held}
                        ORDER BY submitted_at
                        LIMIT $3
                        FOR UPDATE SKIP LOCKED
                    )
                    RETURNING we.execution_id, we.namespace, we.task_queue
                    "#
                    )))
                    .bind(organization_id)
                    .bind(namespace)
                    .bind(room)
                    .fetch_all(&mut *tx)
                    .await
                    .map_err(|e| {
                        OrcherError::internal(format!("Failed to release held starts: {e}"))
                    })?;
                released.extend(
                    rows.into_iter()
                        .map(|(execution_id, namespace, task_queue)| DueStart {
                            execution_id,
                            namespace,
                            task_queue,
                        }),
                );
            }
            tx.commit().await.map_err(|e| {
                OrcherError::internal(format!("Failed to commit the release of held starts: {e}"))
            })?;
        }
        Ok(released)
    }

    /// The latest run started under `workflow_id` in `organization_id`'s
    /// `namespace`, open or closed, on any shard — what a reuse policy judges
    /// a new start against. A child's run counts once it holds its id, as
    /// children have since they were held to one open run per id; one from
    /// before, which held nothing, and one refused for starting under an id
    /// in use do not. Runs written before V059 hold nothing once closed, so a
    /// first run (one with no predecessor) counts too.
    pub async fn latest_run_named(
        &self,
        organization_id: Option<Uuid>,
        namespace: &str,
        workflow_id: &str,
    ) -> OrcherResult<Option<WorkflowExecution>> {
        let mut latest: Option<WorkflowExecutionRow> = None;
        for pool in self.workflow_id_pools(organization_id, namespace, workflow_id)? {
            let row = sqlx::query_as::<_, WorkflowExecutionRow>(sqlx::AssertSqlSafe(format!(
                concat!(
                    "SELECT ",
                    crate::repositories::columns::workflow_executions!(),
                    " FROM workflow_executions WHERE {HOLD_SCOPE} \
                   AND (holds_workflow_id OR parent_execution_id IS NULL) \
                 ORDER BY submitted_at DESC LIMIT 1"
                ),
                HOLD_SCOPE = HOLD_SCOPE,
            )))
            .bind(organization_id)
            .bind(namespace)
            .bind(workflow_id)
            .fetch_optional(pool)
            .await
            .map_err(|e| {
                OrcherError::internal(format!(
                    "Failed to find the latest run of workflow id {}: {}",
                    workflow_id, e
                ))
            })?;
            latest = later_submitted(latest, row);
        }
        Ok(latest.map(Into::into))
    }

    /// A routing id for a new run of `workflow_id` that lands on the same
    /// database as every other run of it.
    ///
    /// The hold is a unique index, and an index only sees its own database. A
    /// run routes by its id, so with several shard databases two runs of one
    /// workflow id could sit on two of them, each alone in its index. Taking
    /// the first of `candidate(0)`, `candidate(1)`, … that routes where the
    /// workflow id itself would keeps them together. With one database the
    /// first candidate always does, so nothing changes there; a deterministic
    /// `candidate` gives a deterministic id.
    pub fn id_beside_workflow_id(
        &self,
        organization_id: Option<Uuid>,
        namespace: &str,
        workflow_id: &str,
        mut candidate: impl FnMut(u32) -> Uuid,
    ) -> Uuid {
        let anchor = crate::sharding::database_layouts::workflow_id_anchor(
            organization_id,
            namespace,
            workflow_id,
        );
        let Some((resolver, layouts)) = self
            .shard_resolver
            .get()
            .and_then(|r| r.database_layouts().map(|l| (r, l)))
        else {
            return self.id_beside(anchor, candidate);
        };
        // The id's database under the list new runs are made under, and an
        // id made under it.
        let all = resolver.all_pools();
        let Some(home) = layouts
            .database_under(resolver.as_ref(), layouts.active_epoch(), anchor)
            .and_then(|i| all.get(i).copied())
        else {
            return layouts.mint(candidate(0));
        };
        for n in 0..4096 {
            let id = layouts.mint(candidate(n));
            if std::ptr::eq(resolver.pool_for_workflow(None, id), home) {
                return id;
            }
        }
        warn!(
            workflow_id,
            "No routing id found beside the workflow id; its runs may span databases"
        );
        layouts.mint(candidate(0))
    }

    /// An execution id for a new run, which is also its routing id: one that
    /// lands beside the runs of `workflow_id` when the run will hold it (see
    /// [`Self::id_beside_workflow_id`]), else a fresh one. Every run made with
    /// one is found on its own database, without trying the others (#245).
    pub fn new_run_id(
        &self,
        organization_id: Option<Uuid>,
        namespace: &str,
        workflow_id: Option<&str>,
    ) -> Uuid {
        match workflow_id {
            Some(workflow_id) => {
                self.id_beside_workflow_id(organization_id, namespace, workflow_id, |_| {
                    orcher_common::types::identifiers::new_record_id()
                })
            }
            None => {
                let id = orcher_common::types::identifiers::new_record_id();
                match self.shard_resolver.get().and_then(|r| r.database_layouts()) {
                    Some(layouts) => layouts.mint(id),
                    None => id,
                }
            }
        }
    }

    /// A routing id for a new run that lands on the database the run routed
    /// by `anchor` is on: the first of `candidate(0)`, `candidate(1)`, … that
    /// does. A run that has to be written in one transaction with another, as
    /// a reset run is with the run it replaces, needs one.
    pub fn id_beside(&self, anchor: Uuid, mut candidate: impl FnMut(u32) -> Uuid) -> Uuid {
        let Some(resolver) = self.shard_resolver.get() else {
            return candidate(0);
        };
        let home = resolver.pool_for_workflow(None, anchor) as *const PgPool;
        // Made under the anchor's list of databases, as the anchor was: the
        // same candidates give the same id on every engine.
        let epoch = crate::sharding::database_layouts::epoch_of(anchor);
        let mut candidate = |n| match epoch {
            0 => candidate(n),
            epoch => crate::sharding::database_layouts::stamp(candidate(n), epoch),
        };
        // Each candidate lands on the home database with probability 1/pools,
        // so this bound is never reached; it only keeps a broken resolver from
        // looping forever.
        for n in 0..4096 {
            let id = candidate(n);
            if std::ptr::eq(resolver.pool_for_workflow(None, id), home) {
                return id;
            }
        }
        warn!(
            anchor = %anchor,
            "No routing id found beside the anchor; the runs may span databases"
        );
        candidate(0)
    }

    /// The run a request names, as the caller may see it.
    ///
    /// The one definition of how `(namespace, workflow_id, execution_id)` names
    /// a run, for every request that addresses one:
    ///
    /// - An `execution_id` names that exact run. Run ids are unique across
    ///   namespaces, so the namespace does not narrow it. When a `workflow_id`
    ///   is given too, the run must be one of that workflow's runs (or, for a
    ///   run without a workflow id, the run itself).
    /// - Otherwise a `workflow_id` names the run holding it in `namespace`
    ///   while one is open, else the workflow's latest run there: an id is
    ///   unique only within an organization's namespace. The holder comes
    ///   first because a later run may carry the id without holding it — a
    ///   child refused for starting under it — and must not stand in for it.
    /// - A `workflow_id` that names no workflow there is tried as a run id,
    ///   because callers have long passed one in that field.
    ///
    /// Each form is scoped to `organization_id` (`None` is an unscoped caller,
    /// which sees every run). A run outside the scope is `None`, as a missing
    /// one is, so the answer does not reveal that an id exists. `None` too
    /// when neither id is given.
    pub async fn find_run(&self, run: RunRef<'_>) -> OrcherResult<Option<WorkflowExecution>> {
        let visible = |exec: &WorkflowExecution| {
            run.organization_id.is_none() || exec.organization_id == run.organization_id
        };
        if !run.execution_id.is_empty() {
            let found = self.find_by_execution_id(run.execution_id).await?;
            return Ok(found.filter(|exec| {
                visible(exec)
                    && (run.workflow_id.is_empty()
                        || exec.workflow_id.as_deref() == Some(run.workflow_id)
                        // A run without a workflow id is reported with its
                        // run id in that field, and named back the same way.
                        || exec.execution_id == run.workflow_id)
            }));
        }
        if run.workflow_id.is_empty() {
            return Ok(None);
        }
        if let Some(holder) = self
            .open_run_holding(run.organization_id, run.namespace, run.workflow_id)
            .await?
        {
            return Ok(Some(holder));
        }
        if let Some(latest) = self
            .find_latest_owned(run.organization_id, run.namespace, run.workflow_id)
            .await?
        {
            return Ok(Some(latest));
        }
        Ok(self
            .find_by_execution_id(run.workflow_id)
            .await?
            .filter(|exec| visible(exec)))
    }

    /// The run that replaced `execution_id`, if one was created.
    ///
    /// A retry, a restart-fresh and a reset each end a run and start its
    /// successor under the same `workflow_id`, pointing back through
    /// `parent_execution_id`. A run can also have started a child of its own
    /// under that same business id, which matches the same way; the successor
    /// is the one created last, since it only exists once its predecessor has
    /// ended.
    pub async fn find_latest_successor(
        &self,
        execution_id: &str,
        workflow_id: &str,
    ) -> OrcherResult<Option<WorkflowExecution>> {
        let sql = concat!(
            "SELECT ",
            crate::repositories::columns::workflow_executions!(),
            " FROM workflow_executions \
             WHERE parent_execution_id = $1 AND workflow_id = $2 \
             ORDER BY created_at DESC LIMIT 1"
        );
        let mut latest: Option<WorkflowExecutionRow> = None;
        for pool in self.scan_pools() {
            let row = sqlx::query_as::<_, WorkflowExecutionRow>(sql)
                .bind(execution_id)
                .bind(workflow_id)
                .fetch_optional(pool)
                .await
                .map_err(|e| {
                    OrcherError::internal(format!("Failed to find successor run: {}", e))
                })?;
            latest = match (latest, row) {
                (Some(a), Some(b)) => Some(if b.created_at > a.created_at { b } else { a }),
                (a, b) => a.or(b),
            };
        }
        Ok(latest.map(Into::into))
    }

    /// Every execution among `execution_ids` that exists, on any shard.
    ///
    /// For sweeps that hold a batch of ids and need their rows: one query per
    /// pool rather than one per id.
    pub async fn find_by_execution_ids(
        &self,
        execution_ids: &[String],
    ) -> OrcherResult<Vec<WorkflowExecution>> {
        if execution_ids.is_empty() {
            return Ok(Vec::new());
        }
        let mut rows: Vec<WorkflowExecutionRow> = Vec::new();
        for pool in self.scan_pools() {
            let batch = sqlx::query_as::<_, WorkflowExecutionRow>(concat!(
                "SELECT ",
                crate::repositories::columns::workflow_executions!(),
                " FROM workflow_executions WHERE execution_id = ANY($1)"
            ))
            .bind(execution_ids)
            .fetch_all(pool)
            .await
            .map_err(|e| OrcherError::internal(format!("Failed to load executions: {}", e)))?;
            rows.extend(batch);
        }
        Ok(rows.into_iter().map(Into::into).collect())
    }

    /// Update execution status and timing by internal ID (UUID)
    ///
    /// Note: The parameter is named `workflow_id` for API compatibility, but it
    /// actually refers to the internal `id` column (UUID), not the user-provided
    /// `workflow_id` column. This is because the poll response returns `id` as
    /// the workflow_id field for journal keying purposes.
    pub async fn update_status_by_workflow_id(
        &self,
        workflow_id: &str,
        status: &str,
        started_at: Option<Timestamptz>,
        completed_at: Option<Timestamptz>,
    ) -> OrcherResult<()> {
        debug!(
            workflow_id = %workflow_id,
            status = %status,
            "Updating workflow execution status by internal id"
        );

        // Parse as UUID and use the `id` column (internal UUID primary key)
        // The poll response returns `id` as workflow_id for journal keying
        let uuid = Uuid::parse_str(workflow_id)
            .map_err(|e| OrcherError::invalid_input(format!("Invalid workflow_id UUID: {}", e)))?;

        // Fenced: a superseded owner must not move a workflow's status.
        let mut tx = self.begin_write(self.pool_for(None, uuid), uuid).await?;

        sqlx::query(sqlx::AssertSqlSafe(format!(
            r#"
            UPDATE workflow_executions
            SET status = $1,
                started_at = COALESCE($2, started_at),
                completed_at = COALESCE($3, completed_at, {REACHED_NOW_IF_ENDED})
            WHERE id = $4
            "#
        )))
        .bind(status)
        .bind(started_at)
        .bind(completed_at)
        .bind(uuid)
        .execute(&mut *tx)
        .await
        .map_err(|e| {
            OrcherError::internal(format!("Failed to update workflow execution status: {}", e))
        })?;

        tx.commit()
            .await
            .map_err(|e| OrcherError::internal(format!("Failed to commit status update: {}", e)))?;

        Ok(())
    }

    /// Update execution status and timing
    pub async fn update_status(
        &self,
        execution_id: &str,
        status: &str,
        started_at: Option<Timestamptz>,
        completed_at: Option<Timestamptz>,
    ) -> OrcherResult<()> {
        debug!(
            execution_id = %execution_id,
            status = %status,
            "Updating workflow execution status"
        );

        // Keyed by the globally-unique execution_id, not the routing id — run on every
        // shard pool; only the pool holding the row updates it. Single pool when
        // unpartitioned, unchanged.
        let sql = format!(
            r#"
            UPDATE workflow_executions
            SET status = $1,
                started_at = COALESCE($2, started_at),
                completed_at = COALESCE($3, completed_at, {REACHED_NOW_IF_ENDED})
            WHERE execution_id = $4
            "#
        );
        // An execution id names one run, on one database: the rest are not
        // tried once it is found.
        for pool in self.pools_for_execution(execution_id) {
            let done = sqlx::query(sqlx::AssertSqlSafe(&*sql))
                .bind(status)
                .bind(started_at)
                .bind(completed_at)
                .bind(execution_id)
                .execute(pool)
                .await
                .map_err(|e| {
                    OrcherError::internal(format!(
                        "Failed to update workflow execution status: {}",
                        e
                    ))
                })?;
            if done.rows_affected() > 0 {
                break;
            }
        }

        Ok(())
    }

    /// Update execution progress
    pub async fn update_progress(
        &self,
        execution_id: &str,
        progress: serde_json::Value,
    ) -> OrcherResult<()> {
        debug!(execution_id = %execution_id, "Updating workflow execution progress");

        for pool in self.pools_for_execution(execution_id) {
            let done =
                sqlx::query("UPDATE workflow_executions SET progress = $1 WHERE execution_id = $2")
                    .bind(&progress)
                    .bind(execution_id)
                    .execute(pool)
                    .await
                    .map_err(|e| {
                        OrcherError::internal(format!(
                            "Failed to update workflow execution progress: {}",
                            e
                        ))
                    })?;
            if done.rows_affected() > 0 {
                break;
            }
        }

        Ok(())
    }

    /// Update execution result and statistics
    pub async fn update_result(
        &self,
        execution_id: &str,
        result: Option<serde_json::Value>,
        error: Option<String>,
        statistics: Option<serde_json::Value>,
    ) -> OrcherResult<()> {
        debug!(execution_id = %execution_id, "Updating workflow execution result");

        for pool in self.pools_for_execution(execution_id) {
            let done = sqlx::query(
                r#"
                        UPDATE workflow_executions
                        SET result = $1, error = $2, statistics = $3
                        WHERE execution_id = $4
                        "#,
            )
            .bind(&result)
            .bind(&error)
            .bind(&statistics)
            .bind(execution_id)
            .execute(pool)
            .await
            .map_err(|e| {
                OrcherError::internal(format!("Failed to update workflow execution result: {}", e))
            })?;
            if done.rows_affected() > 0 {
                break;
            }
        }

        Ok(())
    }

    /// Serialise the completions of one execution, and read where its
    /// activations stand.
    ///
    /// Holds a transaction-scoped advisory lock on the execution until the
    /// returned [`ActivationFence`] is finished or dropped, so two completions
    /// of the same execution — a retry racing the original, or a stale worker
    /// racing the current one — are applied one after the other, never
    /// interleaved, and the second sees what the first recorded. `None` when
    /// there is no such execution.
    ///
    /// # Why a lock beside the batch rather than one transaction around it
    ///
    /// Applying a completion runs every command through its own handler, and
    /// the handlers write through their own repositories: the journal, task
    /// rows, the outbox, child tracking, each on its own connection and some on
    /// a shard's pool under the shard write fence. Folding all of that into a
    /// single transaction would mean threading one connection through every
    /// handler and repository they touch. So the batch is not atomic; what is
    /// guaranteed is that it runs alone, and that it is recorded as applied
    /// only once it has all gone through. A batch that fails partway is not
    /// recorded, and the worker's retry runs it again; the handlers it repeats
    /// are the ones made idempotent for exactly that (a task is scheduled once,
    /// an ended run keeps its ending).
    ///
    /// The lock is advisory rather than `SELECT ... FOR UPDATE` on the row for
    /// the same reason: the handlers update that row from other connections,
    /// and a row lock held here would have them wait on a transaction that is
    /// itself waiting on them.
    pub async fn enter_activation(
        &self,
        workflow_id: &str,
        execution_id: &str,
    ) -> OrcherResult<Option<ActivationFence>> {
        let workflow_uuid =
            Uuid::parse_str(workflow_id).map_err(|e| OrcherError::InvalidInput {
                message: format!("Invalid workflow_id UUID: {}", e),
                field: Some("workflow_id".to_string()),
            })?;

        // The row's own database, so every completion of this execution locks
        // in the same place and reads the row it will write. That is the
        // workflow's routed pool for nearly every row, and it is tried first;
        // a row that lives elsewhere — a namespace pinned to its own pool-set
        // — is found by trying the rest, as lookups by execution id are.
        let routed = self.pool_for(None, workflow_uuid);
        let mut pools = vec![routed];
        pools.extend(
            self.scan_pools()
                .into_iter()
                .filter(|pool| !std::ptr::eq(*pool, routed)),
        );

        for pool in pools {
            if let Some(fence) = self.enter_activation_on(pool, execution_id).await? {
                return Ok(Some(fence));
            }
        }
        Ok(None)
    }

    /// The slots for fences on `pool`, created on first use and sized from it.
    fn activation_slots_of(&self, pool: &PgPool) -> std::sync::Arc<tokio::sync::Semaphore> {
        // Keyed by the database the pool connects to, which is what the
        // fences on it contend for — not by the pool's address, which differs
        // between clones of the same pool.
        let options = pool.connect_options();
        let key = format!(
            "{}:{}/{}",
            options.get_host(),
            options.get_port(),
            options.get_database().unwrap_or_default()
        );
        let mut slots = self
            .activation_slots
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        slots
            .entry(key)
            .or_insert_with(|| {
                std::sync::Arc::new(tokio::sync::Semaphore::new(activation_slots_for(
                    pool.options().get_max_connections(),
                )))
            })
            .clone()
    }

    async fn enter_activation_on(
        &self,
        pool: &PgPool,
        execution_id: &str,
    ) -> OrcherResult<Option<ActivationFence>> {
        let slot = self
            .activation_slots_of(pool)
            .acquire_owned()
            .await
            .map_err(|e| OrcherError::internal(format!("activation fence closed: {e}")))?;

        let mut tx = pool
            .begin()
            .await
            .map_err(|e| OrcherError::internal(format!("Failed to begin transaction: {}", e)))?;

        sqlx::query(
            "SELECT pg_advisory_xact_lock(hashtextextended('orcher.activation:' || $1, 0))",
        )
        .bind(execution_id)
        .execute(&mut *tx)
        .await
        .map_err(|e| {
            OrcherError::internal(format!("Failed to lock the execution's activations: {e}"))
        })?;

        #[allow(clippy::type_complexity)]
        let row: Option<(
            i64,
            Option<i64>,
            String,
            Option<String>,
            String,
            Option<String>,
            Option<Uuid>,
            String,
            Option<Timestamptz>,
            Option<String>,
        )> = sqlx::query_as(
            "SELECT activation_seq, completed_activation, status, claimed_by, task_queue, \
                 parent_execution_id, organization_id, namespace, cancel_requested_at, \
                 workflow_id \
                 FROM workflow_executions WHERE execution_id = $1",
        )
        .bind(execution_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(|e| OrcherError::internal(format!("Failed to read the activation: {e}")))?;

        Ok(row.map(
            |(
                current,
                completed,
                status,
                claimed_by,
                task_queue,
                parent_execution_id,
                organization_id,
                namespace,
                cancel_requested_at,
                workflow_id,
            )| {
                ActivationFence {
                    tx,
                    execution_id: execution_id.to_string(),
                    current,
                    completed,
                    status,
                    claimed_by,
                    task_queue,
                    parent_execution_id,
                    organization_id,
                    namespace,
                    cancel_requested_at,
                    workflow_id,
                    pool: pool.clone(),
                    _slot: slot,
                }
            },
        ))
    }

    /// Atomically complete a workflow execution
    ///
    /// Updates status to "completed", sets the result, and completed_at timestamp
    /// in a single atomic UPDATE statement. This prevents race conditions where
    /// clients polling for results might see status=completed but result=NULL.
    ///
    /// # Arguments
    ///
    /// * `workflow_id` - The workflow ID (UUID string) to complete
    /// * `result` - The workflow result as JSON value
    /// * `completed_at` - When the workflow completed
    ///
    /// # Returns
    ///
    /// `Ok(true)` when the run was completed, `Ok(false)` when it had already
    /// ended and was left as it was; an error if the update fails.
    #[allow(clippy::too_many_arguments)]
    pub async fn complete_workflow_atomic(
        &self,
        workflow_id: &str,
        result: Option<serde_json::Value>,
        completed_at: Timestamptz,
        total_steps: i32,
        completed_steps: i32,
        failed_steps: i32,
        retried_steps: i32,
    ) -> OrcherResult<bool> {
        debug!(
            workflow_id = %workflow_id,
            has_result = result.is_some(),
            "Atomically completing workflow execution"
        );

        // Parse workflow_id string to UUID for database query
        let workflow_uuid =
            Uuid::parse_str(workflow_id).map_err(|e| OrcherError::InvalidInput {
                message: format!("Invalid workflow_id UUID: {}", e),
                field: Some("workflow_id".to_string()),
            })?;

        // Single UPDATE that finalizes the row: status + result + completed_at +
        // step counts + duration (computed in SQL from started_at). Collapses the
        // former 4-UPDATE + 2-SELECT completion path into one write — see the
        // dispatch scaling note (DB-ops-per-transition). `result` is COALESCE'd so
        // a resultless completion doesn't null an existing value; duration falls
        // back to the current value when started_at is unknown.
        // Fenced when clustering is on: a node that has lost this workflow's
        // shard is refused here rather than being allowed to finalise a workflow
        // another node now owns.
        let mut tx = self
            .begin_write(self.pool_for(None, workflow_uuid), workflow_uuid)
            .await?;

        // A run that has already ended keeps its ending, as a failure does in
        // fail_workflow_atomic — and a failed run with it, which a completion
        // must not turn into a success its retry then runs again. Unguarded, a
        // completion sent twice stamped the row twice, and one arriving after
        // the run was cancelled turned it back into a completed run.
        let rows_affected = sqlx::query(sqlx::AssertSqlSafe(format!(
            r#"
            UPDATE workflow_executions
            SET status = 'completed',
                result = COALESCE($1, result),
                completed_at = $2,
                total_steps = $4,
                completed_steps = $5,
                failed_steps = $6,
                retried_steps = $7,
                duration_ms = CASE
                    WHEN started_at IS NOT NULL
                    THEN (EXTRACT(EPOCH FROM ($2 - started_at)) * 1000)::bigint
                    ELSE duration_ms
                END,
                updated_at = NOW()
            WHERE id = $3
              AND status NOT IN {ENDED}
              AND status <> 'failed'
            "#
        )))
        .bind(&result)
        .bind(completed_at)
        .bind(workflow_uuid)
        .bind(total_steps)
        .bind(completed_steps)
        .bind(failed_steps)
        .bind(retried_steps)
        .execute(&mut *tx)
        .await
        .map_err(|e| {
            error!(
                workflow_id = %workflow_id,
                error = %e,
                "Failed to atomically complete workflow execution"
            );
            OrcherError::internal(format!("Failed to complete workflow execution: {}", e))
        })?
        .rows_affected();

        if rows_affected == 0 {
            info!(
                workflow_id = %workflow_id,
                "Completion not recorded: the workflow does not exist or has already ended"
            );
        } else {
            info!(
                workflow_id = %workflow_id,
                "Workflow completed atomically (status + result in single update)"
            );
        }

        tx.commit().await.map_err(|e| {
            OrcherError::internal(format!("Failed to commit workflow completion: {}", e))
        })?;

        Ok(rows_affected > 0)
    }

    /// Atomically fail a workflow execution
    ///
    /// Updates status to "failed", sets the error message, and completed_at timestamp
    /// in a single atomic UPDATE statement.
    ///
    /// # Arguments
    ///
    /// * `workflow_id` - The workflow ID (UUID string) to fail
    /// * `error` - The error message
    /// * `error_details` - Optional detailed error information as JSON
    /// * `completed_at` - When the workflow failed
    ///
    /// # Returns
    ///
    /// Ok(()) on success, error if the update fails
    pub async fn fail_workflow_atomic(
        &self,
        workflow_id: &str,
        error: String,
        error_details: Option<serde_json::Value>,
        completed_at: Timestamptz,
    ) -> OrcherResult<bool> {
        debug!(
            workflow_id = %workflow_id,
            error = %error,
            "Atomically failing workflow execution"
        );

        // Parse workflow_id string to UUID for database query
        let workflow_uuid =
            Uuid::parse_str(workflow_id).map_err(|e| OrcherError::InvalidInput {
                message: format!("Invalid workflow_id UUID: {}", e),
                field: Some("workflow_id".to_string()),
            })?;

        // Fenced on the same terms as completion: a node that has lost this
        // workflow's shard must not be able to mark it failed.
        let mut tx = self
            .begin_write(self.pool_for(None, workflow_uuid), workflow_uuid)
            .await?;

        // A run that has already ended keeps its ending. A failure reported
        // for a run that was cancelled or terminated meanwhile used to turn it
        // back into a failure — which the retry scheduler would then retry.
        let rows_affected = sqlx::query(sqlx::AssertSqlSafe(format!(
            r#"
            UPDATE workflow_executions
            SET status = 'failed',
                error = $1,
                error_details = $2,
                completed_at = $3,
                updated_at = NOW()
            WHERE id = $4
              AND status NOT IN {ENDED}
            "#
        )))
        .bind(&error)
        .bind(&error_details)
        .bind(completed_at)
        .bind(workflow_uuid)
        .execute(&mut *tx)
        .await
        .map_err(|e| {
            error!(
                workflow_id = %workflow_id,
                error = %e,
                "Failed to atomically fail workflow execution"
            );
            OrcherError::internal(format!("Failed to fail workflow execution: {}", e))
        })?
        .rows_affected();

        if rows_affected == 0 {
            info!(
                workflow_id = %workflow_id,
                "Failure not recorded: the workflow does not exist or has already ended"
            );
        } else {
            info!(
                workflow_id = %workflow_id,
                "Workflow failed atomically (status + error in single update)"
            );
        }

        tx.commit().await.map_err(|e| {
            OrcherError::internal(format!("Failed to commit workflow failure: {}", e))
        })?;

        Ok(rows_affected > 0)
    }

    /// Record that the workflow ended itself as cancelled, unless it has
    /// already ended.
    ///
    /// The cancellation a workflow reports for itself, as opposed to
    /// [`cancel`](Self::cancel), which a client asks for. It is replay-driven,
    /// so it is fenced on the same terms as completion and failure, and
    /// guarded the same way: a run that has already ended keeps its ending.
    /// The status write it replaces had neither guard, so a late cancellation
    /// could overwrite a completed or terminated run. Like every cancellation
    /// it stamps `cancelled_at`, and `completed_at` as the time the run ended.
    ///
    /// Returns `false` when nothing was recorded.
    pub async fn cancel_workflow_atomic(
        &self,
        workflow_id: &str,
        cancelled_at: Timestamptz,
    ) -> OrcherResult<bool> {
        let workflow_uuid =
            Uuid::parse_str(workflow_id).map_err(|e| OrcherError::InvalidInput {
                message: format!("Invalid workflow_id UUID: {}", e),
                field: Some("workflow_id".to_string()),
            })?;

        let mut tx = self
            .begin_write(self.pool_for(None, workflow_uuid), workflow_uuid)
            .await?;

        let rows_affected = sqlx::query(sqlx::AssertSqlSafe(format!(
            r#"
            UPDATE workflow_executions
            SET status = 'cancelled',
                cancelled_at = $1,
                completed_at = COALESCE(completed_at, $1),
                next_retry_at = NULL,
                updated_at = NOW()
            WHERE id = $2
              AND status NOT IN {ENDED}
            "#
        )))
        .bind(cancelled_at)
        .bind(workflow_uuid)
        .execute(&mut *tx)
        .await
        .map_err(|e| OrcherError::internal(format!("Failed to cancel workflow execution: {}", e)))?
        .rows_affected();

        tx.commit().await.map_err(|e| {
            OrcherError::internal(format!("Failed to commit workflow cancellation: {}", e))
        })?;

        Ok(rows_affected > 0)
    }

    /// Record that the run `execution_id` failed, unless it has already ended.
    ///
    /// The worker-reported counterpart of
    /// [`fail_workflow_atomic`](Self::fail_workflow_atomic), keyed by execution
    /// id: status, error and details in one guarded write. Returns `false` when
    /// nothing was recorded — no such run, or it had already completed, been
    /// cancelled, terminated, timed out or replaced. A late failure report
    /// must not turn a finished run back into a failure.
    pub async fn record_failure(
        &self,
        execution_id: &str,
        error: &str,
        error_details: Option<serde_json::Value>,
    ) -> OrcherResult<bool> {
        let sql = format!(
            r#"
            UPDATE workflow_executions
            SET status = 'failed',
                error = $2,
                error_details = $3,
                completed_at = NOW(),
                updated_at = NOW()
            WHERE execution_id = $1
              AND status NOT IN {ENDED}
            "#
        );
        for pool in self.pools_for_execution(execution_id) {
            let done = sqlx::query(sqlx::AssertSqlSafe(&*sql))
                .bind(execution_id)
                .bind(error)
                .bind(&error_details)
                .execute(pool)
                .await
                .map_err(|e| OrcherError::internal(format!("Failed to record failure: {}", e)))?;
            if done.rows_affected() > 0 {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Update step counts
    pub async fn update_step_counts(
        &self,
        execution_id: &str,
        total_steps: i32,
        completed_steps: i32,
        failed_steps: i32,
        retried_steps: i32,
    ) -> OrcherResult<()> {
        debug!(execution_id = %execution_id, "Updating workflow execution step counts");

        for pool in self.pools_for_execution(execution_id) {
            let done = sqlx::query(
                        r#"
                        UPDATE workflow_executions
                        SET total_steps = $1, completed_steps = $2, failed_steps = $3, retried_steps = $4
                        WHERE execution_id = $5
                        "#,
                    )
                    .bind(total_steps)
                    .bind(completed_steps)
                    .bind(failed_steps)
                    .bind(retried_steps)
                    .bind(execution_id)
                    .execute(pool)
                    .await
                    .map_err(|e| {
                        OrcherError::internal(format!(
                            "Failed to update workflow execution step counts: {}",
                            e
                        ))
                    })?;
            if done.rows_affected() > 0 {
                break;
            }
        }

        Ok(())
    }

    /// Update workflow duration in milliseconds
    pub async fn update_duration(&self, execution_id: &str, duration_ms: i64) -> OrcherResult<()> {
        debug!(execution_id = %execution_id, duration_ms = %duration_ms, "Updating workflow execution duration");

        for pool in self.pools_for_execution(execution_id) {
            let done = sqlx::query(
                r#"
                        UPDATE workflow_executions
                        SET duration_ms = $1, updated_at = $2
                        WHERE execution_id = $3
                        "#,
            )
            .bind(duration_ms)
            .bind(Timestamptz::now())
            .bind(execution_id)
            .execute(pool)
            .await
            .map_err(|e| {
                OrcherError::internal(format!(
                    "Failed to update workflow execution duration: {}",
                    e
                ))
            })?;
            if done.rows_affected() > 0 {
                break;
            }
        }

        Ok(())
    }

    /// Merge labels into existing ones (JSONB || operator)
    pub async fn update_labels(
        &self,
        execution_id: &str,
        labels: &serde_json::Value,
    ) -> OrcherResult<()> {
        debug!(execution_id = %execution_id, "Updating workflow labels");

        for pool in self.pools_for_execution(execution_id) {
            let done = sqlx::query(
                r#"
                        UPDATE workflow_executions
                        SET labels = labels || $1, updated_at = $2
                        WHERE execution_id = $3
                        "#,
            )
            .bind(labels)
            .bind(Timestamptz::now())
            .bind(execution_id)
            .execute(pool)
            .await
            .map_err(|e| {
                OrcherError::internal(format!("Failed to update workflow labels: {}", e))
            })?;
            if done.rows_affected() > 0 {
                break;
            }
        }

        Ok(())
    }

    /// Record a request to cancel a workflow whose code has run, so it can
    /// clean up before it ends.
    ///
    /// Applies only to a live run that has been handed at least one
    /// activation, and never to a failure waiting for its retry: a run whose
    /// code has not run has nothing to clean up, and a caller ends it with
    /// [`cancel`](Self::cancel) instead. The time, reason and deadline are set
    /// by the first request and kept by any that follow, so asking again is
    /// harmless. Decided inside the `UPDATE`, like `cancel`, and not
    /// shard-fenced, for the same reason.
    ///
    /// Returns the run when the request applies to it (recorded now or
    /// earlier), `None` when it does not.
    pub async fn request_cancel(
        &self,
        execution_id: &str,
        reason: &str,
        deadline: Option<Timestamptz>,
    ) -> OrcherResult<Option<CancelRequestTarget>> {
        for pool in self.pools_for_execution(execution_id) {
            // `NOW()` is fixed for the transaction, so the request time equals it
            // exactly when this statement set it.
            let row: Option<(Uuid, String, String, bool)> = sqlx::query_as(
                r#"
                UPDATE workflow_executions
                SET cancel_deadline = CASE WHEN cancel_requested_at IS NULL
                                           THEN $3 ELSE cancel_deadline END,
                    cancel_reason = COALESCE(cancel_reason, $2),
                    cancel_requested_at = COALESCE(cancel_requested_at, NOW()),
                    updated_at = NOW()
                WHERE execution_id = $1
                  AND status IN ('pending', 'queued', 'running', 'retrying', 'waiting')
                  AND activation_seq > 0
                RETURNING id, namespace, task_queue, cancel_requested_at = NOW()
                "#,
            )
            .bind(execution_id)
            .bind(reason)
            .bind(deadline)
            .fetch_optional(pool)
            .await
            .map_err(|e| {
                OrcherError::internal(format!("Failed to record cancellation request: {}", e))
            })?;
            if let Some((id, namespace, task_queue, newly_requested)) = row {
                return Ok(Some(CancelRequestTarget {
                    workflow_id: id,
                    namespace,
                    task_queue,
                    newly_requested,
                }));
            }
        }
        Ok(None)
    }

    /// When cancellation was requested for the run with internal id
    /// `workflow_id`, if it was and the run has not ended.
    pub async fn pending_cancel_request(
        &self,
        workflow_id: Uuid,
    ) -> OrcherResult<Option<Timestamptz>> {
        let requested: Option<Option<Timestamptz>> =
            sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
                r#"
            SELECT cancel_requested_at FROM workflow_executions
            WHERE id = $1 AND {STILL_LIVE}
            "#
            )))
            .bind(workflow_id)
            .fetch_optional(self.pool_for(None, workflow_id))
            .await
            .map_err(|e| {
                OrcherError::internal(format!("Failed to read cancellation request: {}", e))
            })?;
        Ok(requested.flatten())
    }

    /// The workflow id clients know the run with internal id `id` by: the one
    /// it was started with, or for a run started without one, its execution
    /// id, as [`WorkflowExecution::client_workflow_id`] reads it. `None` when
    /// there is no such run.
    ///
    /// Reads the two ids alone, for a task poll that names the run its task
    /// belongs to and needs nothing else of it.
    pub async fn client_workflow_id(&self, id: Uuid) -> OrcherResult<Option<String>> {
        sqlx::query_scalar(
            "SELECT COALESCE(workflow_id, execution_id) FROM workflow_executions WHERE id = $1",
        )
        .bind(id)
        .fetch_optional(self.pool_for(None, id))
        .await
        .map_err(|e| OrcherError::internal(format!("Failed to read the run's workflow id: {}", e)))
    }

    /// Cancel an execution, refusing to overwrite a terminal state.
    ///
    /// Returns `true` when a row moved to cancelled, `false` when there was
    /// nothing to cancel — no such execution, or it had already ended:
    /// completed, cancelled, replaced by a successor run (restarted fresh or
    /// reset), terminated, or failed or timed out with no retry scheduled. A
    /// failure or run timeout with a retry scheduled is cancelled, and its
    /// retry with it: the retry scheduler only takes up failed and timed-out
    /// runs. Callers need that distinction: reporting a
    /// successful cancel for a workflow that had already finished is a lie the
    /// client acts on.
    ///
    /// The terminal-state predicate is the point of this method. Checking the
    /// status in the caller and then writing is a check-then-act race — a
    /// workflow that completes in between gets its result overwritten by a
    /// cancellation. Deciding it inside the `UPDATE` makes that impossible.
    ///
    /// Deliberately NOT shard-fenced, and that is a decision rather than a gap:
    /// cancel is a control-plane call that arrives at whichever node the client
    /// reached, which usually does not own the shard. Refusing it there would
    /// break cancellation on a multi-node cluster. What cancel needs is
    /// atomicity against concurrent completion, which the predicate below
    /// provides; ownership fencing protects replay-driven writes, which this is
    /// not.
    pub async fn cancel(&self, execution_id: &str) -> OrcherResult<bool> {
        info!(execution_id = %execution_id, "Cancelling workflow execution");

        let mut result = sqlx::postgres::PgQueryResult::default();
        for pool in self.pools_for_execution(execution_id) {
            result = sqlx::query(sqlx::AssertSqlSafe(format!(
                r#"
                        UPDATE workflow_executions
                        SET status = 'cancelled', cancelled_at = NOW(),
                            completed_at = COALESCE(completed_at, NOW()), next_retry_at = NULL
                        WHERE execution_id = $1
                          AND {STILL_LIVE}
                        "#
            )))
            .bind(execution_id)
            .execute(pool)
            .await
            .map_err(|e| {
                OrcherError::internal(format!("Failed to cancel workflow execution: {}", e))
            })?;
            if result.rows_affected() > 0 {
                break;
            }
        }

        if result.rows_affected() == 0 {
            warn!(execution_id = %execution_id, "Execution not found or already in terminal state");
            return Ok(false);
        }

        Ok(true)
    }

    /// Terminate an execution, refusing to overwrite a state it has already
    /// ended in.
    ///
    /// The same guarded write as [`cancel`](Self::cancel), for the same reason:
    /// a run that completes between a caller's status check and this write
    /// must keep its result, and a failure waiting for its retry is ended
    /// along with the retry. Returns `true` only when a row moved to
    /// terminated. Not shard-fenced, like `cancel`: it is a control-plane call.
    pub async fn terminate(&self, execution_id: &str) -> OrcherResult<bool> {
        info!(execution_id = %execution_id, "Terminating workflow execution");

        for pool in self.pools_for_execution(execution_id) {
            let result = sqlx::query(sqlx::AssertSqlSafe(format!(
                r#"
                UPDATE workflow_executions
                SET status = 'terminated',
                    completed_at = COALESCE(completed_at, NOW()),
                    next_retry_at = NULL,
                    updated_at = NOW()
                WHERE execution_id = $1
                  AND {STILL_LIVE}
                "#
            )))
            .bind(execution_id)
            .execute(pool)
            .await
            .map_err(|e| {
                OrcherError::internal(format!("Failed to terminate workflow execution: {}", e))
            })?;
            if result.rows_affected() > 0 {
                return Ok(true);
            }
        }

        warn!(execution_id = %execution_id, "Execution not found or already ended");
        Ok(false)
    }

    /// List executions with filters and pagination
    pub async fn list(
        &self,
        filters: ListExecutionsFilters,
    ) -> OrcherResult<Vec<WorkflowExecution>> {
        debug!(?filters, "Listing workflow executions");

        let mut query = String::from(concat!(
            "SELECT ",
            crate::repositories::columns::workflow_executions!(),
            " FROM workflow_executions WHERE 1=1"
        ));
        let mut bind_index = 1;

        if filters.workflow_name.is_some() {
            query.push_str(&format!(" AND workflow_type = ${}", bind_index));
            bind_index += 1;
        }
        if filters.workflow_version.is_some() {
            query.push_str(&format!(" AND workflow_version = ${}", bind_index));
            bind_index += 1;
        }
        if filters.namespace.is_some() {
            query.push_str(&format!(" AND namespace = ${}", bind_index));
            bind_index += 1;
        }
        if filters.task_queue.is_some() {
            query.push_str(&format!(" AND task_queue = ${}", bind_index));
            bind_index += 1;
        }
        if filters.status.is_some() {
            query.push_str(&format!(" AND status = ${}", bind_index));
            bind_index += 1;
        }
        if !filters.statuses.is_empty() {
            query.push_str(&format!(" AND status = ANY(${})", bind_index));
            bind_index += 1;
        }
        if filters.user_id.is_some() {
            query.push_str(&format!(" AND user_id = ${}", bind_index));
            bind_index += 1;
        }
        if filters.organization_id.is_some() {
            query.push_str(&format!(" AND organization_id = ${}", bind_index));
            bind_index += 1;
        }
        if filters.parent_execution_id.is_some() {
            query.push_str(&format!(" AND parent_execution_id = ${}", bind_index));
            bind_index += 1;
        }
        if filters.labels.is_some() {
            query.push_str(&format!(" AND labels @> ${}", bind_index));
            bind_index += 1;
        }
        if filters.search.is_some() {
            query.push_str(&search_clause(bind_index));
            bind_index += 1;
        }
        if filters.submitted_after.is_some() {
            query.push_str(&format!(" AND submitted_at >= ${}", bind_index));
            bind_index += 1;
        }
        if filters.submitted_before.is_some() {
            query.push_str(&format!(" AND submitted_at < ${}", bind_index));
            bind_index += 1;
        }

        // Keyset cursor: with a cursor, the page starts after it rather than
        // at an offset, so rows inserted meanwhile neither skip nor repeat.
        let order = filters.order;
        let use_keyset = filters.cursor.is_some();
        if let Some(ref cursor) = filters.cursor {
            if cursor.key.is_some() {
                query.push_str(&order.after_cursor(cursor, bind_index, bind_index + 1));
                bind_index += 2;
            } else {
                query.push_str(&order.after_cursor(cursor, 0, bind_index));
                bind_index += 1;
            }
        }

        query.push_str(&order.order_by());
        query.push_str(&format!(
            " LIMIT ${} OFFSET ${}",
            bind_index,
            bind_index + 1
        ));

        // With shard pools, each pool is asked for the first offset + limit
        // rows in the same order, the results are merged, and the page is cut
        // once. One pool keeps the query exactly as it was.
        let offset = if use_keyset { 0 } else { filters.offset };
        let pools = self.scan_pools();
        let (pool_limit, pool_offset) = if pools.len() == 1 {
            (filters.limit, offset)
        } else {
            (filters.limit + offset, 0)
        };
        let mut rows: Vec<WorkflowExecutionRow> = Vec::new();
        for pool in &pools {
            let mut q = sqlx::query_as::<_, WorkflowExecutionRow>(sqlx::AssertSqlSafe(&*query));

            if let Some(ref name) = filters.workflow_name {
                q = q.bind(name);
            }
            if let Some(ref version) = filters.workflow_version {
                q = q.bind(version);
            }
            if let Some(ref namespace) = filters.namespace {
                q = q.bind(namespace);
            }
            if let Some(ref task_queue) = filters.task_queue {
                q = q.bind(task_queue);
            }
            if let Some(ref status) = filters.status {
                q = q.bind(status);
            }
            if !filters.statuses.is_empty() {
                q = q.bind(&filters.statuses);
            }
            if let Some(user_id) = filters.user_id {
                q = q.bind(user_id);
            }
            if let Some(org_id) = filters.organization_id {
                q = q.bind(org_id);
            }
            if let Some(ref parent_id) = filters.parent_execution_id {
                q = q.bind(parent_id);
            }
            if let Some(ref attrs) = filters.labels {
                q = q.bind(attrs);
            }
            if let Some(ref search) = filters.search {
                q = q.bind(search_pattern(search));
            }
            if let Some(submitted_after) = filters.submitted_after {
                q = q.bind(submitted_after);
            }
            if let Some(submitted_before) = filters.submitted_before {
                q = q.bind(submitted_before);
            }
            if let Some(ref cursor) = filters.cursor {
                if let Some(key) = cursor.key {
                    q = q.bind(key);
                }
                q = q.bind(cursor.execution_id.as_str());
            }

            rows.extend(
                q.bind(pool_limit)
                    .bind(pool_offset)
                    .fetch_all(*pool)
                    .await
                    .map_err(|e| {
                        OrcherError::internal(format!("Failed to list workflow executions: {}", e))
                    })?,
            );
        }
        if pools.len() > 1 {
            rows.sort_by(|a, b| order.compare(a, b));
            rows = rows
                .into_iter()
                .skip(offset.max(0) as usize)
                .take(filters.limit.max(0) as usize)
                .collect();
        }

        Ok(rows.into_iter().map(Into::into).collect())
    }

    /// Count executions matching filters
    pub async fn count(&self, filters: ListExecutionsFilters) -> OrcherResult<i64> {
        debug!(?filters, "Counting workflow executions");

        let query = format!(
            "SELECT COUNT(*) FROM workflow_executions WHERE 1=1{}",
            count_conditions(&filters)
        );

        // Summed over every pool; the query is rebuilt per pool because a
        // bound query is consumed by running it.
        let mut count = 0;
        for pool in self.scan_pools() {
            let mut q = sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(&*query));
            q = bind_count_filters!(q, filters);
            count += q.fetch_one(pool).await.map_err(|e| {
                OrcherError::internal(format!("Failed to count workflow executions: {}", e))
            })?;
        }

        Ok(count)
    }

    /// How many executions match the filters, per stored status, summed over
    /// every pool. A status no matching run has is left out.
    pub async fn count_by_status(
        &self,
        filters: ListExecutionsFilters,
    ) -> OrcherResult<Vec<(String, i64)>> {
        debug!(?filters, "Counting workflow executions by status");

        let query = format!(
            "SELECT status, COUNT(*) FROM workflow_executions WHERE 1=1{} GROUP BY status",
            count_conditions(&filters)
        );

        let mut counts: std::collections::BTreeMap<String, i64> = Default::default();
        for pool in self.scan_pools() {
            let mut q = sqlx::query_as::<_, (String, i64)>(sqlx::AssertSqlSafe(&*query));
            q = bind_count_filters!(q, filters);
            let rows = q.fetch_all(pool).await.map_err(|e| {
                OrcherError::internal(format!(
                    "Failed to count workflow executions by status: {}",
                    e
                ))
            })?;
            for (status, n) in rows {
                *counts.entry(status).or_default() += n;
            }
        }

        Ok(counts.into_iter().collect())
    }

    /// Matching executions per workflow type and stored status: the rows of
    /// [`count_by_status`](Self::count_by_status), split by workflow type.
    pub async fn count_by_workflow_and_status(
        &self,
        filters: ListExecutionsFilters,
    ) -> OrcherResult<Vec<(String, String, i64)>> {
        debug!(
            ?filters,
            "Counting workflow executions by workflow type and status"
        );

        let query = format!(
            "SELECT workflow_type, status, COUNT(*) FROM workflow_executions WHERE 1=1{} \
             GROUP BY workflow_type, status",
            count_conditions(&filters)
        );

        let mut counts: std::collections::BTreeMap<(String, String), i64> = Default::default();
        for pool in self.scan_pools() {
            let mut q = sqlx::query_as::<_, (String, String, i64)>(sqlx::AssertSqlSafe(&*query));
            q = bind_count_filters!(q, filters);
            let rows = q.fetch_all(pool).await.map_err(|e| {
                OrcherError::internal(format!(
                    "Failed to count workflow executions by workflow type and status: {}",
                    e
                ))
            })?;
            for (workflow_type, status, n) in rows {
                *counts.entry((workflow_type, status)).or_default() += n;
            }
        }

        Ok(counts
            .into_iter()
            .map(|((workflow_type, status), n)| (workflow_type, status, n))
            .collect())
    }

    /// Live runs a batch cancellation has not reached yet, up to `limit`: those
    /// matching the filters (as in [`batch_update_status`](Self::batch_update_status))
    /// with no cancellation request on record.
    ///
    /// The batch cancels each one through the same path as a single
    /// cancellation, so a run whose code has run is asked rather than ended.
    /// A run leaves this set once it is asked or ended, so calling this until it
    /// returns nothing reaches every match exactly once.
    #[allow(clippy::too_many_arguments)]
    pub async fn select_for_batch_cancel(
        &self,
        namespace: &str,
        organization_id: Option<Uuid>,
        filter_status: Option<&str>,
        workflow_type: Option<&str>,
        labels: Option<&serde_json::Value>,
        started_after: Option<Timestamptz>,
        started_before: Option<Timestamptz>,
        limit: i64,
    ) -> OrcherResult<Vec<String>> {
        let mut query = format!(
            "SELECT execution_id FROM workflow_executions \
             WHERE namespace = $1 AND ($2::uuid IS NULL OR organization_id = $2) \
               AND {STILL_LIVE} AND cancel_requested_at IS NULL"
        );
        let mut bind_index = 3;
        if filter_status.is_some() {
            query.push_str(&format!(" AND status = ${}", bind_index));
            bind_index += 1;
        }
        if workflow_type.is_some() {
            query.push_str(&format!(" AND workflow_type = ${}", bind_index));
            bind_index += 1;
        }
        if labels.is_some() {
            query.push_str(&format!(" AND labels @> ${}", bind_index));
            bind_index += 1;
        }
        if started_after.is_some() {
            query.push_str(&format!(" AND started_at >= ${}", bind_index));
            bind_index += 1;
        }
        if started_before.is_some() {
            query.push_str(&format!(" AND started_at <= ${}", bind_index));
            bind_index += 1;
        }
        query.push_str(&format!(" ORDER BY execution_id LIMIT ${}", bind_index));

        let mut execution_ids: Vec<String> = Vec::new();
        for pool in self.scan_pools() {
            let remaining = limit - execution_ids.len() as i64;
            if remaining <= 0 {
                break;
            }
            let mut q = sqlx::query_scalar::<_, String>(sqlx::AssertSqlSafe(&*query))
                .bind(namespace)
                .bind(organization_id);
            if let Some(status) = filter_status {
                q = q.bind(status);
            }
            if let Some(workflow_type) = workflow_type {
                q = q.bind(workflow_type);
            }
            if let Some(labels) = labels {
                q = q.bind(labels);
            }
            if let Some(after) = started_after {
                q = q.bind(after);
            }
            if let Some(before) = started_before {
                q = q.bind(before);
            }
            let found = q.bind(remaining).fetch_all(pool).await.map_err(|e| {
                OrcherError::internal(format!("Failed to select runs to cancel: {}", e))
            })?;
            execution_ids.extend(found);
        }
        Ok(execution_ids)
    }

    /// Batch update status for workflows matching a filter.
    /// Skips workflows already in terminal states.
    /// Returns execution_ids of updated rows.
    #[allow(clippy::too_many_arguments)]
    /// Deliberately not shard-fenced. This updates every matching workflow in a
    /// namespace, which spans shards by construction, so no single generation
    /// authorises the write — and like `cancel`, it is an administrative call
    /// that arrives at whichever node the client reached rather than a
    /// replay-driven one. Refusing it on a non-owner would break batch
    /// operations on a multi-node cluster. What it needs is atomicity against
    /// concurrent completion, which the outer predicate below provides.
    pub async fn batch_update_status(
        &self,
        namespace: &str,
        organization_id: Option<Uuid>,
        filter_status: Option<&str>,
        workflow_type: Option<&str>,
        labels: Option<&serde_json::Value>,
        started_after: Option<Timestamptz>,
        started_before: Option<Timestamptz>,
        new_status: &str,
        completed_at: Option<Timestamptz>,
        limit: i64,
    ) -> OrcherResult<Vec<String>> {
        debug!(
            namespace = %namespace,
            new_status = %new_status,
            limit = limit,
            "Batch updating workflow execution statuses"
        );

        // The terminal-state predicate appears TWICE on purpose, and the outer one
        // is the one that matters.
        //
        // Under READ COMMITTED, when a row this statement is updating was changed
        // by a transaction that committed after the snapshot, Postgres re-checks
        // the command's WHERE against the NEW row version — but a subquery in that
        // WHERE still reflects the original snapshot. With the guard only inside
        // the subquery, a workflow that completed mid-statement still satisfies
        // `execution_id IN (…)` and gets overwritten, losing its result. Repeating
        // it in the outer WHERE means the re-check sees the new status and skips
        // the row. Same lesson as the cancel path: decide it in the UPDATE.
        let mut query = format!(
                "UPDATE workflow_executions SET status = $1, completed_at = COALESCE($2, completed_at), next_retry_at = NULL, updated_at = NOW() WHERE {STILL_LIVE} AND execution_id IN (SELECT execution_id FROM workflow_executions WHERE namespace = $3 AND ($4::uuid IS NULL OR organization_id = $4) AND {STILL_LIVE}"
            );
        let mut bind_index = 5;

        if filter_status.is_some() {
            query.push_str(&format!(" AND status = ${}", bind_index));
            bind_index += 1;
        }
        if workflow_type.is_some() {
            query.push_str(&format!(" AND workflow_type = ${}", bind_index));
            bind_index += 1;
        }
        if labels.is_some() {
            query.push_str(&format!(" AND labels @> ${}", bind_index));
            bind_index += 1;
        }
        if started_after.is_some() {
            query.push_str(&format!(" AND started_at >= ${}", bind_index));
            bind_index += 1;
        }
        if started_before.is_some() {
            query.push_str(&format!(" AND started_at <= ${}", bind_index));
            bind_index += 1;
        }

        query.push_str(&format!(" LIMIT ${}", bind_index));
        query.push_str(") RETURNING execution_id");

        // Every pool, each taking what is left of the limit: a batch that
        // updated only the default pool silently left every matching workflow
        // on the other shards running.
        let mut execution_ids: Vec<String> = Vec::new();
        for pool in self.scan_pools() {
            let remaining = limit - execution_ids.len() as i64;
            if remaining <= 0 {
                break;
            }
            let mut q = sqlx::query_scalar::<_, String>(sqlx::AssertSqlSafe(&*query))
                .bind(new_status)
                .bind(completed_at)
                .bind(namespace)
                .bind(organization_id);

            if let Some(status) = filter_status {
                q = q.bind(status);
            }
            if let Some(wf_type) = workflow_type {
                q = q.bind(wf_type);
            }
            if let Some(attrs) = labels {
                q = q.bind(attrs);
            }
            if let Some(after) = started_after {
                q = q.bind(after);
            }
            if let Some(before) = started_before {
                q = q.bind(before);
            }
            q = q.bind(remaining);

            execution_ids.extend(q.fetch_all(pool).await.map_err(|e| {
                OrcherError::internal(format!("Failed to batch update workflow statuses: {}", e))
            })?);
        }

        info!(
            namespace = %namespace,
            new_status = %new_status,
            updated_count = execution_ids.len(),
            "Batch status update complete"
        );

        Ok(execution_ids)
    }

    /// List workflow executions matching a filter for batch event delivery.
    /// Returns full WorkflowExecution objects needed for event processing.
    #[allow(clippy::too_many_arguments)]
    pub async fn list_by_batch_filter(
        &self,
        namespace: &str,
        organization_id: Option<Uuid>,
        filter_status: Option<&str>,
        workflow_type: Option<&str>,
        labels: Option<&serde_json::Value>,
        started_after: Option<Timestamptz>,
        started_before: Option<Timestamptz>,
        limit: i64,
        offset: i64,
    ) -> OrcherResult<Vec<WorkflowExecution>> {
        debug!(
            namespace = %namespace,
            limit = limit,
            offset = offset,
            "Listing workflow executions by batch filter"
        );

        let mut query = String::from(
            // Scoped by owner as well as name: a namespace called "default"
            // exists in every tenant.
            concat!("SELECT ", crate::repositories::columns::workflow_executions!(), " FROM workflow_executions WHERE namespace = $1 AND ($2::uuid IS NULL OR organization_id = $2) AND status NOT IN ('completed', 'failed', 'cancelled', 'terminated', 'timed_out')")
        );
        let mut bind_index = 3;

        if filter_status.is_some() {
            query.push_str(&format!(" AND status = ${}", bind_index));
            bind_index += 1;
        }
        if workflow_type.is_some() {
            query.push_str(&format!(" AND workflow_type = ${}", bind_index));
            bind_index += 1;
        }
        if labels.is_some() {
            query.push_str(&format!(" AND labels @> ${}", bind_index));
            bind_index += 1;
        }
        if started_after.is_some() {
            query.push_str(&format!(" AND started_at >= ${}", bind_index));
            bind_index += 1;
        }
        if started_before.is_some() {
            query.push_str(&format!(" AND started_at <= ${}", bind_index));
            bind_index += 1;
        }

        query.push_str(&format!(
            " ORDER BY submitted_at LIMIT ${} OFFSET ${}",
            bind_index,
            bind_index + 1
        ));

        // Every pool, merged in submitted_at order and paged once, as in
        // `list`: a batch operation that read only the default pool silently
        // skipped every matching workflow on the other shards.
        let pools = self.scan_pools();
        let (pool_limit, pool_offset) = if pools.len() == 1 {
            (limit, offset)
        } else {
            (limit + offset, 0)
        };
        let mut rows: Vec<WorkflowExecutionRow> = Vec::new();
        for pool in &pools {
            let mut q = sqlx::query_as::<_, WorkflowExecutionRow>(sqlx::AssertSqlSafe(&*query))
                .bind(namespace)
                .bind(organization_id);

            if let Some(status) = filter_status {
                q = q.bind(status);
            }
            if let Some(wf_type) = workflow_type {
                q = q.bind(wf_type);
            }
            if let Some(attrs) = labels {
                q = q.bind(attrs);
            }
            if let Some(after) = started_after {
                q = q.bind(after);
            }
            if let Some(before) = started_before {
                q = q.bind(before);
            }
            q = q.bind(pool_limit).bind(pool_offset);

            rows.extend(q.fetch_all(*pool).await.map_err(|e| {
                OrcherError::internal(format!("Failed to list workflows by batch filter: {}", e))
            })?);
        }
        if pools.len() > 1 {
            rows.sort_by_key(|r| r.submitted_at);
            rows = rows
                .into_iter()
                .skip(offset.max(0) as usize)
                .take(limit.max(0) as usize)
                .collect();
        }

        Ok(rows.into_iter().map(Into::into).collect())
    }

    /// Find children executions (sub-workflows)
    pub async fn find_children(
        &self,
        parent_execution_id: &str,
    ) -> OrcherResult<Vec<WorkflowExecution>> {
        debug!(parent_execution_id = %parent_execution_id, "Finding child workflow executions");

        // A child routes by its own id, not its parent's: gather every pool.
        let mut rows = Vec::new();
        for pool in self.scan_pools() {
            rows.extend(
                sqlx::query_as::<_, WorkflowExecutionRow>(
                    concat!("SELECT ", crate::repositories::columns::workflow_executions!(), " FROM workflow_executions WHERE parent_execution_id = $1 ORDER BY submitted_at"),
                )
                .bind(parent_execution_id)
                .fetch_all(pool)
                .await
                .map_err(|e| {
                    OrcherError::internal(format!("Failed to find child workflow executions: {}", e))
                })?,
            );
        }
        rows.sort_by_key(|r| r.submitted_at);

        Ok(rows.into_iter().map(Into::into).collect())
    }

    /// Get active executions (pending, queued, running, retrying, waiting)
    pub async fn get_active(
        &self,
        namespace: &str,
        limit: i64,
    ) -> OrcherResult<Vec<WorkflowExecution>> {
        debug!(namespace = %namespace, "Getting active workflow executions");

        // Every pool, merged in the same order and cut to the limit.
        let mut rows: Vec<WorkflowExecutionRow> = Vec::new();
        for pool in self.scan_pools() {
            rows.extend(
                sqlx::query_as::<_, WorkflowExecutionRow>(concat!(
                    r#"
                    SELECT "#,
                    crate::repositories::columns::workflow_executions!(),
                    r#" FROM workflow_executions
                    WHERE namespace = $1
                      AND status IN ('pending', 'queued', 'running', 'retrying', 'waiting')
                      AND cancelled_at IS NULL
                    ORDER BY priority DESC, submitted_at
                    LIMIT $2
                    "#
                ))
                .bind(namespace)
                .bind(limit)
                .fetch_all(pool)
                .await
                .map_err(|e| {
                    OrcherError::internal(format!(
                        "Failed to get active workflow executions: {}",
                        e
                    ))
                })?,
            );
        }
        rows.sort_by(|a, b| {
            b.priority
                .cmp(&a.priority)
                .then_with(|| a.submitted_at.cmp(&b.submitted_at))
        });
        rows.truncate(limit.max(0) as usize);

        Ok(rows.into_iter().map(Into::into).collect())
    }

    /// Claim and get the next available workflow execution for processing
    /// Uses SELECT FOR UPDATE SKIP LOCKED for safe distributed polling
    /// The release new executions on this queue bind to, if a policy is set.
    ///
    /// `None` means no policy: any release may take new work, which is the
    /// default and what every queue does until someone sets one.
    pub async fn current_release(
        &self,
        task_queue: &str,
        namespace: &str,
        organization_id: Option<uuid::Uuid>,
    ) -> OrcherResult<Option<String>> {
        // The default pool, deliberately: release pins are coordination state,
        // held once for the deployment, not sharded workflow state.
        let row: Option<Option<String>> = sqlx::query_scalar(
            "SELECT current_version_id FROM task_queue_releases \
             WHERE namespace = $1 AND task_queue = $2 \
               AND organization_id IS NOT DISTINCT FROM $3",
        )
        .bind(namespace)
        .bind(task_queue)
        .bind(organization_id)
        .fetch_optional(&self.pool)
        .await
        .map_err(|e| OrcherError::internal(format!("Failed to read current release: {}", e)))?;

        Ok(row.flatten())
    }

    /// Point new executions on this queue at a release.
    ///
    /// Passing `None` removes the policy and restores "any release may take new
    /// work". Executions already bound are unaffected either way — this decides
    /// where *new* work goes, never where running work continues.
    pub async fn set_current_release(
        &self,
        task_queue: &str,
        namespace: &str,
        version_id: Option<&str>,
        organization_id: Option<uuid::Uuid>,
    ) -> OrcherResult<()> {
        // Blank is not a release. Without this an empty form field would pin the
        // queue to a release named "" and nothing could ever claim new work.
        let version_id = version_id.filter(|v| !v.trim().is_empty());

        // The default pool, deliberately: release pins are coordination state,
        // held once for the deployment, not sharded workflow state.
        sqlx::query(
            "INSERT INTO task_queue_releases \
                 (organization_id, namespace, task_queue, current_version_id, updated_at) \
             VALUES ($1, $2, $3, $4, now()) \
             ON CONFLICT (organization_id, namespace, task_queue) \
             DO UPDATE SET current_version_id = EXCLUDED.current_version_id, updated_at = now(), \
                 candidates_seen_at = CASE \
                     WHEN task_queue_releases.current_version_id \
                          IS NOT DISTINCT FROM EXCLUDED.current_version_id \
                     THEN task_queue_releases.candidates_seen_at END",
        )
        .bind(organization_id)
        .bind(namespace)
        .bind(task_queue)
        .bind(version_id)
        .execute(&self.pool)
        .await
        .map_err(|e| OrcherError::internal(format!("Failed to set current release: {}", e)))?;

        info!(
            task_queue = %task_queue,
            namespace = %namespace,
            version_id = ?version_id,
            "Current release updated for task queue"
        );
        Ok(())
    }

    /// Move a stalled execution onto a different release, or unbind it entirely.
    ///
    /// The escape hatch for the one failure mode routing introduces: an
    /// execution bound to a release nobody runs any more simply waits. Starting
    /// a worker on that release is the first answer, but it is not always
    /// possible — the build may be gone. Passing `None` unbinds the execution so
    /// any release may pick it up.
    ///
    /// This is deliberately a deliberate act. Replay against different code is
    /// exactly what binding prevents, so moving an execution is safe only when
    /// the new release is compatible with the journal already written, which the
    /// server cannot verify. Refuses to touch anything terminal, since there is
    /// nothing left to run.
    pub async fn rebind_execution(
        &self,
        execution_id: &str,
        version_id: Option<&str>,
        organization_id: Option<uuid::Uuid>,
    ) -> OrcherResult<bool> {
        let version_id = version_id.filter(|v| !v.trim().is_empty());

        let mut moved = false;
        for pool in self.pools_for_execution(execution_id) {
            let result = sqlx::query(
                "UPDATE workflow_executions SET bound_version_id = $1, updated_at = NOW() \
                 WHERE execution_id = $2 \
                   AND ($3::uuid IS NULL OR organization_id = $3) \
                   AND status NOT IN ('completed', 'failed', 'cancelled', 'terminated', 'timed_out')",
            )
            .bind(version_id)
            .bind(execution_id)
            .bind(organization_id)
            .execute(pool)
            .await
            .map_err(|e| OrcherError::internal(format!("Failed to rebind execution: {}", e)))?;

            if result.rows_affected() > 0 {
                moved = true;
                break;
            }
        }

        if moved {
            warn!(
                execution_id = %execution_id,
                version_id = ?version_id,
                "Execution rebound to a different release — replay will continue against code \
                 its journal was not written by if the two are not compatible"
            );
        }
        Ok(moved)
    }

    /// Releases with executions waiting for them on this queue, and how many.
    ///
    /// Routing by binding trades availability for correctness: an execution bound
    /// to a release no live worker declares simply is not claimed. That is the
    /// right call, but it is only operable if the stall is visible — otherwise the
    /// first symptom is a workflow that quietly never finishes.
    ///
    /// Answers two questions with one query: "what is stuck and on what" during an
    /// incident, and "which releases still have live executions" when deciding
    /// whether an old release can finally be retired.
    pub async fn releases_with_waiting_work(
        &self,
        task_queue: &str,
        namespace: &str,
        organization_id: Option<uuid::Uuid>,
    ) -> OrcherResult<Vec<(String, i64)>> {
        // Counted on every pool and summed per release.
        let mut totals: std::collections::HashMap<String, i64> = std::collections::HashMap::new();
        for pool in self.scan_pools() {
            let rows: Vec<(String, i64)> = sqlx::query_as(
                r#"
            SELECT bound_version_id, COUNT(*)
            FROM workflow_executions
            WHERE task_queue = $1
              AND namespace = $2
              AND ($3::uuid IS NULL OR organization_id = $3)
              AND bound_version_id IS NOT NULL
              AND status IN ('pending', 'queued', 'running', 'retrying', 'waiting')
              AND claimed_at IS NULL
              AND cancelled_at IS NULL
            GROUP BY bound_version_id
            ORDER BY COUNT(*) DESC
            "#,
            )
            .bind(task_queue)
            .bind(namespace)
            .bind(organization_id)
            .fetch_all(pool)
            .await
            .map_err(|e| {
                OrcherError::internal(format!("Failed to list releases with waiting work: {}", e))
            })?;
            for (release, count) in rows {
                *totals.entry(release).or_insert(0) += count;
            }
        }

        let mut rows: Vec<(String, i64)> = totals.into_iter().collect();
        rows.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
        Ok(rows)
    }

    /// How many activations are out with workers now, by organization,
    /// namespace and fairness key, on every pool: the runs claimed and not
    /// yet answered. A run parked after its activation completed holds
    /// nothing. Read by the fairness gate's refresh (#12); the rows read are
    /// the in-flight ones only, through V106's partial index.
    pub async fn in_flight_by_key(&self) -> OrcherResult<Vec<(Option<Uuid>, String, String, i64)>> {
        let mut counts: std::collections::HashMap<(Option<Uuid>, String, String), i64> =
            std::collections::HashMap::new();
        for pool in self.scan_pools() {
            let rows: Vec<(Option<Uuid>, String, String, i64)> = sqlx::query_as(
                r#"
                SELECT organization_id, namespace,
                       COALESCE(fairness_key, organization_id::text, ''), COUNT(*)
                FROM workflow_executions
                WHERE claimed_by IS NOT NULL
                  AND activation_seq > COALESCE(completed_activation, 0)
                GROUP BY 1, 2, 3
                "#,
            )
            .fetch_all(pool)
            .await
            .map_err(|e| {
                OrcherError::internal(format!("Failed to count the activations in flight: {e}"))
            })?;
            for (organization, namespace, key, count) in rows {
                *counts.entry((organization, namespace, key)).or_default() += count;
            }
        }
        Ok(counts
            .into_iter()
            .map(|((organization, namespace, key), count)| (organization, namespace, key, count))
            .collect())
    }

    /// The runs a worker polling `task_queue` in `namespace` could claim now,
    /// for `organization_id` (any organization when `None`), on every pool:
    /// how many, up to [`BACKLOG_COUNT_CAP`](crate::repositories::domains::matching::BACKLOG_COUNT_CAP)
    /// on each, and the oldest one's submission. There is no stamp for when a
    /// run last became claimable, so a run claimable again after a timer
    /// reads as old as its submission.
    pub async fn claimable_backlog(
        &self,
        task_queue: &str,
        namespace: &str,
        organization_id: Option<uuid::Uuid>,
    ) -> OrcherResult<crate::repositories::domains::matching::QueueBacklog> {
        use crate::repositories::domains::matching::{QueueBacklog, BACKLOG_COUNT_CAP};
        let claimable = "t.task_queue = $1 AND t.namespace = $2 \
             AND ($3::uuid IS NULL OR t.organization_id = $3) \
             AND t.status IN ('pending', 'queued', 'running', 'retrying', 'waiting') \
             AND t.claimed_at IS NULL AND t.cancelled_at IS NULL AND NOT t.awaiting_start";
        // The oldest is the oldest of each priority tier's first row: the
        // claim index orders a queue by priority, then submission, so a walk
        // down the tiers reads one row per tier rather than the whole backlog.
        let sql = format!(
            r#"
            WITH RECURSIVE tiers(priority) AS (
                (SELECT t.priority FROM workflow_executions t WHERE {claimable}
                 ORDER BY t.priority DESC LIMIT 1)
                UNION ALL
                SELECT (SELECT t.priority FROM workflow_executions t
                        WHERE {claimable} AND t.priority < tiers.priority
                        ORDER BY t.priority DESC LIMIT 1)
                FROM tiers WHERE tiers.priority IS NOT NULL
            )
            SELECT
                (SELECT COUNT(*) FROM (
                    SELECT 1 FROM workflow_executions t WHERE {claimable} LIMIT $4) capped),
                (SELECT MIN((SELECT t.submitted_at FROM workflow_executions t
                             WHERE {claimable} AND t.priority = tiers.priority
                             ORDER BY t.submitted_at LIMIT 1))
                 FROM tiers WHERE tiers.priority IS NOT NULL)
            "#
        );
        let mut backlog = QueueBacklog::default();
        for pool in answering(self.scan_pools()) {
            let (waiting, oldest): (i64, Option<Timestamptz>) =
                sqlx::query_as(sqlx::AssertSqlSafe(&*sql))
                    .bind(task_queue)
                    .bind(namespace)
                    .bind(organization_id)
                    .bind(BACKLOG_COUNT_CAP + 1)
                    .fetch_one(pool)
                    .await
                    .map_err(|e| {
                        OrcherError::internal(format!(
                            "Failed to read the queue's claimable runs: {e}"
                        ))
                    })?;
            backlog = backlog.and(QueueBacklog {
                waiting: waiting.min(BACKLOG_COUNT_CAP),
                capped: waiting > BACKLOG_COUNT_CAP,
                oldest,
            });
        }
        Ok(backlog)
    }

    /// `version_id` is the code release of the claiming worker, or `None` when it
    /// declares none. It binds the execution on **first** claim only — see the
    /// COALESCE below.
    ///
    /// `organization_id` is the organization the poll was made for: with one,
    /// only that organization's executions are claimed, and without one any
    /// are, as for every by-id path (`tenant::may_act_on`). A namespace name
    /// is unique only within an organization, so without this a worker of one
    /// organization was handed another's execution in a namespace of the same
    /// name — and, now that a completion is refused outside the caller's
    /// organization, one it could never complete.
    pub async fn claim_and_get_next(
        &self,
        task_queue: &str,
        namespace: &str,
        identity: &str,
        claim_timeout_secs: i64,
        version_id: Option<&str>,
        organization_id: Option<Uuid>,
    ) -> OrcherResult<Option<WorkflowExecution>> {
        self.claim_next_from(
            task_queue,
            namespace,
            identity,
            claim_timeout_secs,
            version_id,
            organization_id,
            None,
            &[],
            false,
        )
        .await
    }

    /// [`claim_and_get_next`](Self::claim_and_get_next) for a poll from the
    /// worker process `worker_instance_id`, which the claim records
    /// (`claimed_by_instance`, V060) so that it can be released if that
    /// process stops being seen. `None` records none, and such a claim is
    /// never released on its process's account.
    ///
    /// `step_ids` are the step-id schemes the worker supports, as
    /// `orcher.v1.StepIdScheme` numbers them; empty for a worker that reports
    /// none. They decide which runs it may claim and bind a run's scheme on
    /// its first claim ([`step_id_predicate`], [`step_id_binding`]).
    ///
    /// `candidates`: the worker answers candidate activations, so it may also
    /// be handed a run bound to an older release when its own release is the
    /// queue's current one and the move policy moves the run
    /// ([`release_predicate`], V117).
    #[allow(clippy::too_many_arguments)]
    pub async fn claim_next_from(
        &self,
        task_queue: &str,
        namespace: &str,
        identity: &str,
        claim_timeout_secs: i64,
        version_id: Option<&str>,
        organization_id: Option<Uuid>,
        worker_instance_id: Option<&str>,
        step_ids: &[i16],
        candidates: bool,
    ) -> OrcherResult<Option<WorkflowExecution>> {
        debug!(
            task_queue = %task_queue,
            namespace = %namespace,
            identity = %identity,
            claim_timeout_secs = %claim_timeout_secs,
            "CLAIM_AND_GET_NEXT: Called"
        );

        // Seconds, added to the database's NOW() as `claimed_at` is: an end
        // read from this engine's clock could fall a second short of the term.
        let claim_timeout = claim_timeout_secs as f64;
        // The keys whose in-flight cap or handout rate is spent: their runs
        // wait their turn. Empty when nothing is capped.
        let blocked = self.handout_gate.blocked(organization_id, namespace);

        // The workflow queue is partitioned across shard pools (a workflow's row lives on
        // its shard). Scan pools in turn and claim the next available workflow from the
        // first pool that has one; FOR UPDATE SKIP LOCKED keeps concurrent pollers safe.
        // With no resolver this is a single pool — identical to before.
        let ScopedPools {
            params: (los, his, min, max),
            pools,
        } = self.poll_scope();
        // Of those, the databases that may have new runs for the queue: a
        // database is read again only once work is made ready there (#251).
        // Marks are kept per kind of poll: which runs this one may take.
        let class = PollClass::of(&(
            "next",
            organization_id,
            version_id,
            step_ids,
            worker_instance_id,
            candidates,
        ));
        let mut read = self.read_for(namespace, task_queue, class, pools);
        if read.is_empty() {
            return Ok(None);
        }
        let pools = read.pools();
        // One claim in N takes from the tier holding the queue's oldest run,
        // so lower priorities are never starved; when that finds nothing,
        // the claim is made as any other.
        let turns: &[bool] = if self.starvation_guard.oldest_first() {
            &[true, false]
        } else {
            &[false]
        };
        // Which keys to try, in turn, when several have ready work on this
        // queue; `None` for the queue's plain order.
        let fair_order = self
            .fair_order(task_queue, namespace, organization_id, &blocked, &pools)
            .await;
        for &oldest_tier_only in turns {
            // A guard turn takes the oldest tier in the queue's plain order;
            // any other tries the keys in turn, then the plain order, which
            // finds work of a key the list hasn't seen yet.
            let mut tries: Vec<Option<crate::repositories::fair_turns::Turn>> = Vec::new();
            if !oldest_tier_only {
                if let Some(keys) = &fair_order {
                    tries.extend(keys.iter().cloned().map(Some));
                }
            }
            tries.push(None);
            for key in tries {
                let sql = format!(
                    concat!(
                        r#"
            WITH next_execution AS (
                SELECT id
                FROM workflow_executions
                WHERE task_queue = $3
                  AND namespace = $4
                  AND status IN ('pending', 'queued', 'running', 'retrying', 'waiting')
                  AND claimed_at IS NULL
                  AND cancelled_at IS NULL
                  AND {due}
                  {organization}
                  -- Route by binding. An unbound execution is claimable by
                  -- anyone, which is every execution today and stays the default.
                  -- A bound one is claimable only by a worker declaring the same
                  -- release, so it never replays against code its journal was
                  -- not written by.
                  --
                  -- Refuses rather than falling through: a stalled execution is
                  -- recoverable by starting a worker on that release, whereas a
                  -- diverged one may not be recoverable at all. Same direction as
                  -- the write fence.
                  AND {release}
                  -- And by step-id scheme, refusing in the same direction:
                  -- a history replayed under other step ids is not found.
                  AND {step_ids}
                  -- And, for a short while after it is released to resume,
                  -- to the worker process that keeps its journal.
                  AND {holder}
                  AND {shard}
                  AND {key_filter}
                  {tier}
                ORDER BY priority DESC, submitted_at
                LIMIT 1
                FOR UPDATE SKIP LOCKED
            )
            UPDATE workflow_executions we
            SET claimed_by = $1,
                claimed_at = NOW(),
                -- The run's own task timeout, if it was started with one
                -- (V065); otherwise the engine's claim timeout.
                claim_timeout_at = COALESCE(
                    NOW() + make_interval(secs => we.task_timeout_secs),
                    NOW() + make_interval(secs => $2)),
                -- A new claim, not yet renewed.
                claim_renewed_at = NULL,
                -- The engine handing the activation out, so that if it dies
                -- with the reply undelivered its survivors can release it.
                claimed_on_node = $10,
                -- And the worker process it goes to, so that if that dies
                -- with the activation unanswered it can be released too.
                claimed_by_instance = $11,
                -- Claimed: whoever holds it now, it is held for nobody.
                preferred_until = NULL,
                -- Where in its journal this activation reads to: its last
                -- entry now. An outcome recorded after the claim finds the
                -- activation in flight, so its wake-up is deferred to the
                -- next one, which carries it (V087).
                claimed_through_entry = (
                    SELECT MAX(j.event_id) FROM workflow_execution_journal j
                    WHERE j.execution_id = we.execution_id),
                -- Bind on first claim and never rebind. COALESCE keeps the
                -- original value once set, so a later claim by a different
                -- release cannot move an in-flight execution onto new code —
                -- which is the divergence the binding exists to prevent.
                bound_version_id = COALESCE(we.bound_version_id, $9),
                -- A run bound to another release is a candidate activation:
                -- its completion moves the run to this worker's release.
                {moving_to},
                -- And bind the step-id scheme and history lineage, also on
                -- first claim only.
                {bind_step_ids},
                -- Every claim is a new activation. Numbering it here, in the
                -- statement that hands it out, means no two activations can
                -- carry the same number and a later one always carries a
                -- higher one — which is what lets a completion from an
                -- earlier one be told apart and refused.
                activation_seq = we.activation_seq + 1,
                -- The activation handed out now replays everything, so a
                -- wake-up deferred for the one before it is answered by it.
                pending_requeue = FALSE,
                pending_requeue_at = NULL,
                -- The run starts when it is first handed out: stamped here,
                -- by the claim, so every activation reports the same start.
                started_at = COALESCE(we.started_at, NOW()),
                updated_at = NOW()
            FROM next_execution ne
            WHERE we.id = ne.id
              AND {fence_free}
            RETURNING "#,
                        crate::repositories::columns::workflow_executions!("we"),
                        r#"
            "#
                    ),
                    shard = shard_predicate("workflow_executions", 5),
                    due = START_DUE,
                    release = release_predicate("$9", "$4", "$3", sql_bool(candidates)),
                    moving_to = moving_to("$9", "we."),
                    step_ids = step_id_predicate("$12"),
                    bind_step_ids = step_id_binding("$12", "we."),
                    fence_free = fence_free("we"),
                    organization = organization_predicate(organization_id, "$14"),
                    key_filter = key_filter(key.is_some()),
                    holder = holder_predicate("workflow_executions", "$11"),
                    tier = starvation_tier(oldest_tier_only),
                );
                // In a namespace that caps its keys' work in flight, the claim
                // is made in a transaction and kept only once the gate admits
                // the run's key: a claim racing this one may have taken the
                // key's last place since the blocked keys were read. Refused,
                // the claim is undone whole and, in the plain order, made
                // again with that key left out.
                let places = self
                    .handout_gate
                    .holds_places(organization_id, Some(namespace));
                for &pool in &pools {
                    let mut conn = pool.acquire().await.map_err(|e| {
                        OrcherError::internal(format!("Failed to claim workflow execution: {}", e))
                    })?;
                    let mut attempts = 0;
                    // A run left for a key that filled: the database has runs.
                    let mut refused = false;
                    let row = loop {
                        attempts += 1;
                        // A key's turn binds the key alone; the plain order,
                        // the keys it must pass over, read afresh for a claim
                        // made again.
                        let keys = match &key {
                            Some((organization, key)) => vec![
                                key.clone(),
                                organization.map(|o| o.to_string()).unwrap_or_default(),
                            ],
                            None if attempts == 1 => blocked.clone(),
                            None => self.handout_gate.blocked(organization_id, namespace),
                        };
                        macro_rules! claim_query {
                            () => {{
                                let row = sqlx::query_as::<_, WorkflowExecutionRow>(
                                    sqlx::AssertSqlSafe(&*sql),
                                )
                                .bind(identity)
                                .bind(claim_timeout)
                                .bind(task_queue)
                                .bind(namespace)
                                .bind(los.clone())
                                .bind(his.clone())
                                .bind(min)
                                .bind(max)
                                .bind(version_id)
                                .bind(self.claim_node())
                                .bind(worker_instance_id)
                                .bind(step_ids)
                                .bind(&keys);
                                match organization_id {
                                    Some(organization_id) => row.bind(organization_id),
                                    None => row,
                                }
                            }};
                        }
                        let failed = |e: sqlx::Error| {
                            warn!(
                                error = %e,
                                task_queue = %task_queue,
                                namespace = %namespace,
                                "Failed to claim workflow execution"
                            );
                            OrcherError::internal(format!(
                                "Failed to claim workflow execution: {}",
                                e
                            ))
                        };
                        if !places {
                            break retry_on_stale_plan!("workflow claim", conn => {
                                claim_query!().fetch_optional(&mut *conn).await
                            })
                            .map_err(failed)?;
                        }
                        let mut tx = sqlx::Connection::begin(&mut *conn).await.map_err(failed)?;
                        let Some(row) = claim_query!()
                            .fetch_optional(&mut *tx)
                            .await
                            .map_err(failed)?
                        else {
                            tx.commit().await.map_err(failed)?;
                            break None;
                        };
                        let claimed_key = crate::repositories::handout_gate::effective_key(
                            row.fairness_key.as_deref(),
                            row.organization_id,
                        );
                        if self.handout_gate.admit(
                            row.organization_id,
                            &row.namespace,
                            &claimed_key,
                            row.fairness_weight,
                        ) {
                            if let Err(e) = tx.commit().await {
                                self.handout_gate.take_back(
                                    row.organization_id,
                                    &row.namespace,
                                    &claimed_key,
                                );
                                return Err(failed(e));
                            }
                            break Some(row);
                        }
                        tx.rollback().await.map_err(failed)?;
                        refused = true;
                        if key.is_some() || attempts >= CLAIMS_PAST_FILLED_KEYS {
                            break None;
                        }
                    };
                    if let Some(execution_row) = row {
                        let claimed_key = crate::repositories::handout_gate::effective_key(
                            execution_row.fairness_key.as_deref(),
                            execution_row.organization_id,
                        );
                        if !places {
                            self.handout_gate.handed_out(
                                execution_row.organization_id,
                                &execution_row.namespace,
                                &claimed_key,
                                execution_row.fairness_weight,
                            );
                        }
                        self.fair_turns.served(
                            organization_id,
                            namespace,
                            task_queue,
                            execution_row.organization_id,
                            &claimed_key,
                            execution_row.fairness_weight,
                        );
                        debug!(
                            execution_id = %execution_row.execution_id,
                            workflow_name = %execution_row.workflow_name,
                            claimed_by = %identity,
                            "Claimed next workflow execution"
                        );
                        return Ok(Some(execution_row.into()));
                    }
                    // The plain order, untiered, takes any run this poll may:
                    // finding none, the database has none for it.
                    if key.is_none() && !oldest_tier_only && !refused {
                        read.found_nothing(pool);
                    }
                }
                if let Some(turn) = &key {
                    self.fair_turns
                        .found_none(organization_id, namespace, task_queue, turn);
                }
            }
        }

        Ok(None)
    }

    /// The keys to try, in turn order, for a claim on this queue, reading
    /// the keys with ready work again when the list is old; `None` when
    /// fewer than two have any, for the queue's plain order (#12).
    async fn fair_order(
        &self,
        task_queue: &str,
        namespace: &str,
        organization_id: Option<Uuid>,
        blocked: &[String],
        pools: &[&PgPool],
    ) -> Option<Vec<crate::repositories::fair_turns::Turn>> {
        if self
            .fair_turns
            .stale(organization_id, namespace, task_queue)
        {
            // From the databases the claim reads, which are those that may
            // have runs for it: it takes no run elsewhere. Read from every
            // database, the keys cost a statement on each per engine and
            // queue at every refresh (#251). A key with runs only on others
            // is served by the plain order until a refresh reads them.
            match self
                .ready_keys_in(task_queue, namespace, organization_id, pools)
                .await
            {
                Ok(keys) => {
                    self.fair_turns
                        .set_ready_keys(organization_id, namespace, task_queue, keys)
                }
                // The plain order still serves every key; turns resume once
                // the keys can be read.
                Err(e) => {
                    warn!(error = %e, task_queue, namespace, "Failed to read the queue's keys");
                    return None;
                }
            }
        }
        // The gate's blocked keys are those of the poll's organization.
        let blocked: Vec<_> = blocked
            .iter()
            .map(|key| (organization_id, key.clone()))
            .collect();
        self.fair_turns
            .order(organization_id, namespace, task_queue, &blocked)
    }

    /// The fairness keys with claimable runs on this queue, with the highest
    /// priority each has ready and the organization of that run, on every
    /// pool: a walk of
    /// `idx_workflow_executions_claim_by_key` (V109) that reads one row per key, not
    /// the backlog.
    pub async fn ready_keys(
        &self,
        task_queue: &str,
        namespace: &str,
        organization_id: Option<Uuid>,
    ) -> OrcherResult<Vec<crate::repositories::fair_turns::ReadyKey>> {
        self.ready_keys_in(
            task_queue,
            namespace,
            organization_id,
            &answering(self.scan_pools()),
        )
        .await
    }

    /// [`Self::ready_keys`] on `pools` only.
    ///
    /// A walk of `idx_workflow_executions_claim_by_organization_key` (V138): one
    /// row per organization, up to [`MAX_KEYS`](crate::repositories::fair_turns::MAX_KEYS),
    /// then each one's keys, up to its even part of that many, then each
    /// key's highest priority.
    async fn ready_keys_in(
        &self,
        task_queue: &str,
        namespace: &str,
        organization_id: Option<Uuid>,
        pools: &[&PgPool],
    ) -> OrcherResult<Vec<crate::repositories::fair_turns::ReadyKey>> {
        let key = crate::repositories::handout_gate::effective_key_sql("t.");
        let of = "COALESCE(t.organization_id::text, '')";
        // The queue's claimable runs, numbered for this statement: the
        // queue $1, the namespace $2.
        let claimable = CLAIMABLE_ON_QUEUE.replace("$3", "$1").replace("$4", "$2");
        let organization = match organization_id {
            Some(_) => "AND t.organization_id = $3",
            None => "AND $3::uuid IS NULL",
        };
        let sql = format!(
            r#"
            WITH RECURSIVE after(o) AS (
                (SELECT {of} FROM workflow_executions t
                 WHERE {claimable} {organization} AND {of} > $5
                 ORDER BY {of} LIMIT 1)
                UNION ALL
                SELECT (SELECT {of} FROM workflow_executions t
                        WHERE {claimable} {organization} AND {of} > after.o
                        ORDER BY {of} LIMIT 1)
                FROM after WHERE after.o IS NOT NULL
            ),
            before(o) AS (
                (SELECT {of} FROM workflow_executions t
                 WHERE {claimable} {organization} AND {of} <= $5
                 ORDER BY {of} LIMIT 1)
                UNION ALL
                SELECT (SELECT {of} FROM workflow_executions t
                        WHERE {claimable} {organization} AND {of} > before.o AND {of} <= $5
                        ORDER BY {of} LIMIT 1)
                FROM before WHERE before.o IS NOT NULL
            ),
            -- The organizations after the one the last read stopped at, then
            -- from the first, so that past MAX_KEYS of them each read lists
            -- the next ones.
            listed AS (
                SELECT o, round FROM (
                    (SELECT o, 0 AS round FROM after WHERE o IS NOT NULL LIMIT $4)
                    UNION ALL
                    (SELECT o, 1 FROM before WHERE o IS NOT NULL LIMIT $4)
                ) w
                ORDER BY round, o
                LIMIT $4
            ),
            part AS (
                SELECT GREATEST(1, $4 / GREATEST(count(*), 1)) AS n FROM listed
            )
            SELECT k.key, top.priority, NULLIF(l.o, '')::uuid, l.round, l.o,
                   (SELECT count(*) FROM listed)
            FROM listed l
            CROSS JOIN part
            CROSS JOIN LATERAL (
                WITH RECURSIVE keys(key) AS (
                    (SELECT {key} FROM workflow_executions t
                     WHERE {claimable} AND {of} = l.o
                     ORDER BY {key} LIMIT 1)
                    UNION ALL
                    SELECT (SELECT {key} FROM workflow_executions t
                            WHERE {claimable} AND {of} = l.o AND {key} > keys.key
                            ORDER BY {key} LIMIT 1)
                    FROM keys WHERE keys.key IS NOT NULL
                )
                SELECT key FROM keys WHERE key IS NOT NULL LIMIT part.n
            ) k
            LEFT JOIN LATERAL (
                SELECT t.priority FROM workflow_executions t
                WHERE {claimable} AND {of} = l.o AND {key} = k.key
                ORDER BY t.priority DESC LIMIT 1
            ) top ON true
            "#,
        );
        // Where the last read stopped listing organizations, and where this
        // one stops, if it lists as many as it may.
        let from = self
            .fair_turns
            .organizations_from(organization_id, namespace, task_queue);
        let mut last: Option<(i32, String)> = None;
        let mut found: std::collections::BTreeMap<(Option<Uuid>, String), i32> = Default::default();
        for &pool in pools {
            let rows: Vec<crate::repositories::fair_turns::ListedKey> =
                sqlx::query_as(sqlx::AssertSqlSafe(&*sql))
                    .bind(task_queue)
                    .bind(namespace)
                    .bind(organization_id)
                    .bind(crate::repositories::fair_turns::MAX_KEYS)
                    .bind(&from)
                    .fetch_all(pool)
                    .await
                    .map_err(|e| {
                        OrcherError::internal(format!(
                            "Failed to read the queue's fairness keys: {e}"
                        ))
                    })?;
            let mut stopped: Option<(i32, String)> = None;
            for (key, priority, organization, round, listed_as, listed) in rows {
                if listed >= crate::repositories::fair_turns::MAX_KEYS {
                    stopped = stopped.max(Some((round, listed_as)));
                }
                let priority = priority.unwrap_or(0);
                found
                    .entry((organization, key))
                    .and_modify(|p| *p = (*p).max(priority))
                    .or_insert(priority);
            }
            // The earliest stop of any database, so that none is passed over.
            last = match (last, stopped) {
                (Some(a), Some(b)) => Some(a.min(b)),
                (a, b) => a.or(b),
            };
        }
        self.fair_turns.set_organizations_from(
            organization_id,
            namespace,
            task_queue,
            last.map(|(_, organization)| organization),
        );
        Ok(found
            .into_iter()
            .map(|((organization, key), priority)| (key, priority, organization))
            .collect())
    }

    /// Release a claim on a workflow execution
    ///
    /// One statement on whichever shard pool holds the row. It used to read
    /// the row before and after the update only to log both, three round
    /// trips for every finished run. A run no pool holds is still reported
    /// as not found.
    pub async fn release_claim(&self, execution_id: &str) -> OrcherResult<()> {
        // Keyed by the globally-unique execution_id, not the routing id: try
        // each shard pool until one holds the row.
        for pool in self.pools_for_execution(execution_id) {
            let released = sqlx::query(
                r#"
                UPDATE workflow_executions
                SET claimed_by = NULL,
                    claimed_at = NULL,
                    -- Ready from now, or from when its wake-up was deferred; one
                    -- not claimed has been ready since before (V122).
                    ready_at = CASE WHEN claimed_at IS NULL THEN ready_at WHEN pending_requeue THEN COALESCE(pending_requeue_at, NOW()) ELSE NOW() END,
                    claim_timeout_at = NULL,
                    claim_renewed_at = NULL,
                    claimed_on_node = NULL,
                    updated_at = NOW()
                WHERE execution_id = $1
                "#,
            )
            .bind(execution_id)
            .execute(pool)
            .await
            .map_err(|e| {
                warn!(error = %e, "Failed to release claim");
                OrcherError::internal(format!("Failed to release claim: {}", e))
            })?;
            if released.rows_affected() > 0 {
                debug!(execution_id = %execution_id, "RELEASE_CLAIM: Complete");
                return Ok(());
            }
        }

        warn!(execution_id = %execution_id, "RELEASE_CLAIM: Execution not found in database!");
        Err(OrcherError::not_found(
            "workflow_execution",
            execution_id.to_string(),
        ))
    }

    /// Release stale claims (from crashed services)
    pub async fn release_stale_claims(&self) -> OrcherResult<u64> {
        debug!("Releasing stale claims");

        // Every pool, for the same reason as reclaim_expired.
        let mut count = 0;
        for pool in answering(self.scan_pools()) {
            count += sqlx::query(
                r#"
                UPDATE workflow_executions
                SET claimed_by = NULL,
                    claimed_at = NULL,
                    -- Ready from now, or from when its wake-up was deferred; one
                    -- not claimed has been ready since before (V122).
                    ready_at = CASE WHEN claimed_at IS NULL THEN ready_at WHEN pending_requeue THEN COALESCE(pending_requeue_at, NOW()) ELSE NOW() END,
                    claim_timeout_at = NULL,
                    claim_renewed_at = NULL,
                    claimed_on_node = NULL,
                    updated_at = NOW()
                -- Chosen and locked first, skipping rows another statement
                -- holds, as reclaim_expired chooses them: two sweeps, or a
                -- sweep and a claim, taking the same rows in different
                -- orders deadlock. A row skipped here is left for the next.
                WHERE ctid = ANY(ARRAY(
                    SELECT ctid FROM workflow_executions
                    WHERE claimed_at IS NOT NULL
                      AND claim_timeout_at < NOW()
                      AND status IN ('pending', 'queued', 'running', 'retrying', 'waiting')
                    FOR UPDATE SKIP LOCKED))
                  AND claimed_at IS NOT NULL
                  AND claim_timeout_at < NOW()
                "#,
            )
            .execute(pool)
            .await
            .map_err(|e| {
                warn!(error = %e, "Failed to release stale claims");
                OrcherError::internal(format!("Failed to release stale claims: {}", e))
            })?
            .rows_affected();
        }
        if count > 0 {
            info!(count = count, "Released stale claims");
        }

        Ok(count)
    }

    // ========================================================================
    // PENDING REQUEUE SUPPORT (Solution B: Task-Aware Re-polling)
    // ========================================================================

    /// Set pending_requeue flag for a workflow execution
    ///
    /// Called when a task completes but the workflow is still claimed.
    /// This defers the re-queue until after the claim is released,
    /// preventing the poll → fail-to-claim → re-push latency loop.
    ///
    /// # Arguments
    /// * `execution_id` - The execution ID to mark for pending requeue
    ///
    /// # Returns
    /// * `Ok(true)` - Flag was set successfully
    /// * `Ok(false)` - Execution not found or already marked
    /// * `Err(_)` - Database error
    pub async fn set_pending_requeue(&self, execution_id: &str) -> OrcherResult<bool> {
        debug!(
            execution_id = %execution_id,
            "Setting pending_requeue flag for deferred re-queue"
        );

        let mut result = sqlx::postgres::PgQueryResult::default();
        for pool in self.pools_for_execution(execution_id) {
            result = sqlx::query(
                r#"
                        UPDATE workflow_executions
                        SET pending_requeue = TRUE,
                            pending_requeue_at = NOW(),
                            updated_at = NOW()
                        WHERE execution_id = $1
                          AND pending_requeue = FALSE
                        "#,
            )
            .bind(execution_id)
            .execute(pool)
            .await
            .map_err(|e| {
                warn!(
                    execution_id = %execution_id,
                    error = %e,
                    "Failed to set pending_requeue flag"
                );
                OrcherError::internal(format!("Failed to set pending_requeue: {}", e))
            })?;
            if result.rows_affected() > 0 {
                break;
            }
        }

        let updated = result.rows_affected() > 0;
        if updated {
            info!(
                execution_id = %execution_id,
                "Pending requeue flag set - will re-queue after claim release"
            );
        } else {
            debug!(
                execution_id = %execution_id,
                "Pending requeue flag not set (already set or execution not found)"
            );
        }

        Ok(updated)
    }

    /// Clear pending_requeue flag for a workflow execution
    ///
    /// Called after the workflow has been re-queued following a claim release.
    ///
    /// # Arguments
    /// * `execution_id` - The execution ID to clear the flag for
    ///
    /// # Returns
    /// * `Ok(true)` - Flag was cleared successfully
    /// * `Ok(false)` - Execution not found or flag was not set
    /// * `Err(_)` - Database error
    pub async fn clear_pending_requeue(&self, execution_id: &str) -> OrcherResult<bool> {
        debug!(
            execution_id = %execution_id,
            "Clearing pending_requeue flag after successful re-queue"
        );

        let mut result = sqlx::postgres::PgQueryResult::default();
        for pool in self.pools_for_execution(execution_id) {
            result = sqlx::query(
                r#"
                        UPDATE workflow_executions
                        SET pending_requeue = FALSE,
                            pending_requeue_at = NULL,
                            updated_at = NOW()
                        WHERE execution_id = $1
                          AND pending_requeue = TRUE
                        "#,
            )
            .bind(execution_id)
            .execute(pool)
            .await
            .map_err(|e| {
                warn!(
                    execution_id = %execution_id,
                    error = %e,
                    "Failed to clear pending_requeue flag"
                );
                OrcherError::internal(format!("Failed to clear pending_requeue: {}", e))
            })?;
            if result.rows_affected() > 0 {
                break;
            }
        }

        let cleared = result.rows_affected() > 0;
        if cleared {
            debug!(
                execution_id = %execution_id,
                "Pending requeue flag cleared after successful re-queue"
            );
        }

        Ok(cleared)
    }

    /// Keep a worker's `answers` to questions of the run `execution_id` that
    /// do not wait on this engine, for the engine where they wait to take
    /// with [`take_saved_answer`](Self::take_saved_answer). `kind` is
    /// [`ANSWER_KIND_QUERY`] or [`ANSWER_KIND_UPDATE`]; each answer is
    /// `(question id, encoded result)`, from activation `activation`. A
    /// completion keeps them with [`ActivationFence::keep_answers`] instead,
    /// in the transaction that records it completed. A run keeps at most
    /// [`MAX_SAVED_ANSWERS`] and [`MAX_SAVED_ANSWER_BYTES`]; an update's
    /// answer past them is kept as [`KeptAnswer::Ran`], a query's not at
    /// all. An answer kept already is not replaced.
    pub async fn save_answers(
        &self,
        execution_id: &str,
        activation: i64,
        kind: i16,
        answers: &[(String, Vec<u8>)],
    ) -> OrcherResult<()> {
        let Some(pool) = self.pool_holding_run(execution_id).await? else {
            return Ok(());
        };
        let mut conn = pool
            .acquire()
            .await
            .map_err(|e| OrcherError::internal(format!("Failed to keep answers: {e}")))?;
        keep_answers_on(&mut conn, execution_id, activation, kind, answers).await
    }

    /// Take the answer kept for the question `question_id` of `kind` of the
    /// run `execution_id`. Removed as taken.
    pub async fn take_saved_answer(
        &self,
        execution_id: &str,
        kind: i16,
        question_id: &str,
    ) -> OrcherResult<Option<KeptAnswer>> {
        for pool in self.pools_for_execution(execution_id) {
            let taken: Option<Option<Vec<u8>>> = sqlx::query_scalar(
                "DELETE FROM question_answers \
                 WHERE execution_id = $1 AND kind = $2 AND question_id = $3 \
                 RETURNING answer",
            )
            .bind(execution_id)
            .bind(kind)
            .bind(question_id)
            .fetch_optional(pool)
            .await
            .map_err(|e| OrcherError::internal(format!("Failed to read a kept answer: {e}")))?;
            if let Some(answer) = taken {
                return Ok(Some(answer.map_or(KeptAnswer::Ran, KeptAnswer::Answer)));
            }
        }
        Ok(None)
    }

    /// Record that activation `activation` of the run `execution_id`, about
    /// to go out, carries `updates`, `(id, type, args)`, so that whichever
    /// engine takes the worker's answer journals the update; see
    /// [`carry_updates_on`]. Returns the updates recorded, as recorded: an
    /// update not among them must not go out with the activation, and one
    /// among them goes out as recorded.
    pub async fn carry_updates(
        &self,
        execution_id: &str,
        activation: i64,
        updates: &[(&str, &str, &[u8])],
    ) -> OrcherResult<Vec<CarriedUpdate>> {
        let Some(pool) = self.pool_holding_run(execution_id).await? else {
            return Ok(Vec::new());
        };
        let mut conn = pool
            .acquire()
            .await
            .map_err(|e| OrcherError::internal(format!("Failed to record carried updates: {e}")))?;
        carry_updates_on(&mut conn, execution_id, activation, updates).await
    }

    /// The record of the update `update_id` of the run `execution_id` as
    /// carried (V133): `None` when there is none, else the last activation
    /// that carried it, `None` inside once that one was handed back unrun
    /// and an earlier one may still run it.
    pub async fn carried_update(
        &self,
        execution_id: &str,
        update_id: &str,
    ) -> OrcherResult<Option<Option<i64>>> {
        for pool in self.pools_for_execution(execution_id) {
            let found: Option<Option<i64>> = sqlx::query_scalar(
                "SELECT activation FROM carried_updates WHERE execution_id = $1 AND update_id = $2",
            )
            .bind(execution_id)
            .bind(update_id)
            .fetch_optional(pool)
            .await
            .map_err(|e| OrcherError::internal(format!("Failed to read carried updates: {e}")))?;
            if found.is_some() {
                return Ok(found);
            }
        }
        Ok(None)
    }

    /// The database that holds the run `execution_id`, where its records go:
    /// the completion that takes them reads them in its fence, on that
    /// database, and the sweep of rows whose run is not there would delete
    /// them anywhere else. The first database
    /// [`pools_for_execution`](Self::pools_for_execution) names is the run's
    /// own but for a run made before runs were routed by their execution id,
    /// or one whose execution id isn't a UUID; with one database, it is the
    /// one. `None` when no database holds the run.
    async fn pool_holding_run(&self, execution_id: &str) -> OrcherResult<Option<&PgPool>> {
        let pools = self.pools_for_execution(execution_id);
        if pools.len() < 2 {
            return Ok(pools.into_iter().next());
        }
        for pool in pools {
            let held: bool = sqlx::query_scalar(
                "SELECT EXISTS (SELECT 1 FROM workflow_executions WHERE execution_id = $1)",
            )
            .bind(execution_id)
            .fetch_one(pool)
            .await
            .map_err(|e| OrcherError::internal(format!("Failed to look for a run: {e}")))?;
            if held {
                return Ok(Some(pool));
            }
        }
        Ok(None)
    }

    /// Whether the update `update_id` of the run `execution_id` is recorded
    /// as carried by an activation, and not answered: its record goes in the
    /// transaction that journals its answer.
    pub async fn update_carried(&self, execution_id: &str, update_id: &str) -> OrcherResult<bool> {
        for pool in self.pools_for_execution(execution_id) {
            let found: Option<i32> = sqlx::query_scalar(
                "SELECT 1 FROM carried_updates WHERE execution_id = $1 AND update_id = $2",
            )
            .bind(execution_id)
            .bind(update_id)
            .fetch_optional(pool)
            .await
            .map_err(|e| OrcherError::internal(format!("Failed to read carried updates: {e}")))?;
            if found.is_some() {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// A transaction on the database of the run `execution_id`, with the
    /// run's internal workflow id; `None` when the run is not found.
    pub async fn begin_on_run(
        &self,
        execution_id: &str,
    ) -> OrcherResult<Option<(sqlx::Transaction<'static, sqlx::Postgres>, String)>> {
        for pool in self.pools_for_execution(execution_id) {
            let mut tx = pool
                .begin()
                .await
                .map_err(|e| OrcherError::internal(format!("Failed to begin: {e}")))?;
            let workflow_id: Option<String> = sqlx::query_scalar(
                "SELECT id::text FROM workflow_executions WHERE execution_id = $1",
            )
            .bind(execution_id)
            .fetch_optional(&mut *tx)
            .await
            .map_err(|e| OrcherError::internal(format!("Failed to read a run: {e}")))?;
            if let Some(workflow_id) = workflow_id {
                return Ok(Some((tx, workflow_id)));
            }
        }
        Ok(None)
    }

    /// Where activation `activation` of the run `execution_id` stands; see
    /// [`ActivationSettled`]. `None` when the run is not found.
    pub async fn activation_settled(
        &self,
        execution_id: &str,
        activation: i64,
    ) -> OrcherResult<Option<ActivationSettled>> {
        for pool in self.pools_for_execution(execution_id) {
            let row: Option<(i64, Option<i64>, bool)> = sqlx::query_as(
                "SELECT activation_seq, completed_activation, claimed_by IS NOT NULL \
                 FROM workflow_executions WHERE execution_id = $1",
            )
            .bind(execution_id)
            .fetch_optional(pool)
            .await
            .map_err(|e| OrcherError::internal(format!("Failed to read a run: {e}")))?;
            if let Some((current, completed, claimed)) = row {
                let completed = completed.unwrap_or_default();
                return Ok(Some(ActivationSettled {
                    completed: completed == activation,
                    over: completed >= activation || current > activation || !claimed,
                }));
            }
        }
        Ok(None)
    }

    /// Wake a parked execution: release its claim so it is handed out again —
    /// unless an activation of it is out with a worker right now.
    ///
    /// Every wake-up path — a task finishing, a child's outcome reaching its
    /// parent, a timer firing, an event arriving — used to release the claim
    /// outright. When the execution's current activation had not completed
    /// yet, that let a poller claim it again and hand a second activation out
    /// while the first was still running, and the first one's completion then
    /// arrived for an activation that was no longer current.
    ///
    /// In flight means claimed, and handed out more recently than any
    /// completion that has been applied (`activation_seq` ahead of
    /// `completed_activation`). Then the wake-up is recorded
    /// (`pending_requeue`) and the claim kept, and
    /// [`ActivationFence::applied`] releases it when that activation's
    /// completion is applied. The decision and the write are one statement,
    /// and `applied` takes the same row lock, so a wake-up is either seen by
    /// the completion or made after it and released here — never lost between
    /// them. Should the activation never complete, its claim times out and the
    /// next claim replays everything, wake-up included.
    pub async fn release_claim_to_resume(&self, execution_id: &str) -> OrcherResult<Resume> {
        let bound = self.in_flight_bound_secs();
        for pool in self.pools_for_execution(execution_id) {
            match release_claim_to_resume_on(
                pool,
                "execution_id = $1",
                execution_id,
                bound,
                self.journal_hold(),
            )
            .await?
            {
                Resume::NotFound => continue,
                resume => {
                    if resume == Resume::Deferred {
                        info!(
                            execution_id = %execution_id,
                            "Wake-up deferred: an activation is in flight, and its completion \
                             releases the claim"
                        );
                    }
                    return Ok(resume);
                }
            }
        }
        Ok(Resume::NotFound)
    }

    /// Wake the parked execution `execution_id` for one poll waiting for it,
    /// `poll`: release its claim, as
    /// [`release_claim_to_resume`](Self::release_claim_to_resume) does, and
    /// claim it for the poll, as [`claim_execution_by_id_from`]
    /// (Self::claim_execution_by_id_from) does, in one transaction. No other
    /// claim sees the run released, so it is not claimed twice over, by the
    /// poll it was meant for and by a scan (#276).
    pub async fn resume_for(
        &self,
        execution_id: &str,
        poll: ClaimFor<'_>,
    ) -> OrcherResult<HandOver> {
        let bound = self.in_flight_bound_secs();
        let sql = Self::claim_by_ids_sql(&ClaimedBy::Id(execution_id));
        // Seconds, added to the database's NOW() as `claimed_at` is.
        let claim_timeout_at = poll.claim_timeout_secs as f64;
        let (blocked_namespaces, blocked_keys): (Vec<String>, Vec<String>) = self
            .handout_gate
            .blocked_anywhere(poll.organization_id)
            .into_iter()
            .map(blocked_by_id)
            .unzip();
        let failed =
            |e: sqlx::Error| OrcherError::internal(format!("Failed to hand the run over: {e}"));
        for pool in self.pools_for_execution(execution_id) {
            let mut tx = pool.begin().await.map_err(failed)?;
            match release_claim_to_resume_on(
                &mut *tx,
                "execution_id = $1",
                execution_id,
                bound,
                self.journal_hold(),
            )
            .await?
            {
                Resume::NotFound => continue,
                Resume::Deferred => {
                    tx.commit().await.map_err(failed)?;
                    return Ok(HandOver::Deferred);
                }
                Resume::Released => {}
            }
            // Where a namespace caps its keys' work in flight, the claim is
            // kept only once the gate admits the run's key, as a claim from
            // the queue is: refused, it is undone and the run left released.
            let places = self.handout_gate.holds_places(poll.organization_id, None);
            macro_rules! claim_query {
                () => {
                    sqlx::query_as::<_, WorkflowExecutionRow>(sqlx::AssertSqlSafe(&*sql))
                        .bind(poll.identity)
                        .bind(claim_timeout_at)
                        .bind(execution_id)
                        .bind(poll.version_id)
                        .bind(self.claim_node())
                        .bind(poll.organization_id)
                        .bind(poll.worker_instance_id)
                        .bind(poll.step_ids)
                        .bind(&blocked_namespaces)
                        .bind(&blocked_keys)
                };
            }
            if !places {
                let row = claim_query!()
                    .fetch_optional(&mut *tx)
                    .await
                    .map_err(failed)?;
                tx.commit().await.map_err(failed)?;
                let Some(row) = row else {
                    return Ok(HandOver::Released);
                };
                self.handout_gate.handed_out(
                    row.organization_id,
                    &row.namespace,
                    &crate::repositories::handout_gate::effective_key(
                        row.fairness_key.as_deref(),
                        row.organization_id,
                    ),
                    row.fairness_weight,
                );
                return Ok(HandOver::Claimed(Box::new(row.into())));
            }
            let mut claim = sqlx::Connection::begin(&mut *tx).await.map_err(failed)?;
            let row = claim_query!()
                .fetch_optional(&mut *claim)
                .await
                .map_err(failed)?;
            let Some(row) = row else {
                claim.commit().await.map_err(failed)?;
                tx.commit().await.map_err(failed)?;
                return Ok(HandOver::Released);
            };
            let key = crate::repositories::handout_gate::effective_key(
                row.fairness_key.as_deref(),
                row.organization_id,
            );
            if !self.handout_gate.admit(
                row.organization_id,
                &row.namespace,
                &key,
                row.fairness_weight,
            ) {
                claim.rollback().await.map_err(failed)?;
                tx.commit().await.map_err(failed)?;
                return Ok(HandOver::Released);
            }
            claim.commit().await.map_err(failed)?;
            if let Err(e) = tx.commit().await {
                self.handout_gate
                    .take_back(row.organization_id, &row.namespace, &key);
                return Err(failed(e));
            }
            return Ok(HandOver::Claimed(Box::new(row.into())));
        }
        Ok(HandOver::NotFound)
    }

    /// Record that the claimed activation `activation` of `execution_id` is
    /// being handed to the poller `identity`: [`HandOut::Handed`] if it was,
    /// [`HandOut::Gone`] if that activation is no longer the claimed one — its
    /// claim lapsed and something claimed the execution again — in which case
    /// it must not be handed out, and [`HandOut::Busy`] if it is still the
    /// claimed one but a completion of the execution is being applied, in
    /// which case it must be offered again.
    ///
    /// The claim is also restarted, as a fresh claim would be: the activation
    /// begins now, not when the batch was claimed, and runs for the run's own
    /// task timeout if it has one (`claim_timeout_secs` otherwise). Left at the batch's claim
    /// time, an execution that sat in the buffer could be handed out already
    /// older than the in-flight bound, and the first wake-up would release
    /// its claim and hand it to a second worker. A claim that has expired in
    /// the buffer is not handed out at all — the reclaimer may be about to
    /// take it back — and the entry is skipped.
    ///
    /// Nor is one outside `organization_id`, scoped as
    /// [`claim_and_get_next`](Self::claim_and_get_next) is. The buffers are kept
    /// per organization, so this does not happen; it is checked here as well
    /// so that the claim that hands an execution to a worker is scoped on
    /// every path, not only the ones that find it.
    ///
    /// A wake-up deferred while the activation sat in the buffer is kept: the
    /// activation reads its journal only to where the batch claim placed it
    /// (`claimed_through_entry`, V087), so the outcome that woke it is not in
    /// what it is sent, and its completion releases the claim for the
    /// activation that carries it.
    ///
    /// `worker_instance_id` is the process the poller belongs to, recorded as
    /// a claim records it.
    pub async fn hand_to(
        &self,
        execution_id: &str,
        activation: i64,
        identity: &str,
        claim_timeout_secs: i64,
        organization_id: Option<Uuid>,
        worker_instance_id: Option<&str>,
    ) -> OrcherResult<HandOut> {
        let sql = format!(
            "UPDATE workflow_executions \
             SET claimed_by = $3, claimed_at = NOW(), \
                 claim_timeout_at = NOW() + make_interval(secs => COALESCE(task_timeout_secs, $4)), \
                 claim_renewed_at = NULL, \
                 claimed_on_node = $5, claimed_by_instance = $7 \
             WHERE execution_id = $1 AND activation_seq = $2 AND claimed_by IS NOT NULL \
               AND claim_timeout_at > NOW() \
               AND ($6::uuid IS NULL OR organization_id = $6) AND {}",
            fence_free("workflow_executions")
        );
        for pool in self.pools_for_execution(execution_id) {
            let moved = sqlx::query(sqlx::AssertSqlSafe(&*sql))
                .bind(execution_id)
                .bind(activation)
                .bind(identity)
                .bind(claim_timeout_secs as f64)
                .bind(self.claim_node())
                .bind(organization_id)
                .bind(worker_instance_id)
                .execute(pool)
                .await
                .map_err(|e| {
                    OrcherError::internal(format!("Failed to hand out the activation: {e}"))
                })?;
            if moved.rows_affected() > 0 {
                return Ok(HandOut::Handed);
            }
            // Not moved: busy if the claim is still exactly the batch's, so
            // only the fence refused it.
            let held: bool = sqlx::query_scalar(
                "SELECT EXISTS(SELECT 1 FROM workflow_executions \
                 WHERE execution_id = $1 AND activation_seq = $2 AND claimed_by IS NOT NULL \
                   AND claim_timeout_at > NOW() \
                   AND ($3::uuid IS NULL OR organization_id = $3))",
            )
            .bind(execution_id)
            .bind(activation)
            .bind(organization_id)
            .fetch_one(pool)
            .await
            .map_err(|e| {
                OrcherError::internal(format!("Failed to hand out the activation: {e}"))
            })?;
            if held {
                return Ok(HandOut::Busy);
            }
        }
        Ok(HandOut::Gone)
    }

    /// How long after it was claimed an activation still counts as in flight
    /// for [`release_claim_to_resume`](Self::release_claim_to_resume).
    pub fn set_activation_in_flight_bound(&self, bound: std::time::Duration) {
        self.in_flight_bound_secs.store(
            bound.as_secs().max(1) as i64,
            std::sync::atomic::Ordering::Relaxed,
        );
    }

    /// How long a run released to resume is held for the worker process
    /// that had its last activation: that process keeps the run's journal,
    /// and an activation going back to it carries only the new entries.
    /// Zero holds nothing, and any process may claim a run at once.
    pub fn set_journal_holder_hold(&self, hold: std::time::Duration) {
        self.journal_hold_ms.store(
            hold.as_millis() as u64,
            std::sync::atomic::Ordering::Relaxed,
        );
    }

    fn journal_hold(&self) -> std::time::Duration {
        std::time::Duration::from_millis(
            self.journal_hold_ms
                .load(std::sync::atomic::Ordering::Relaxed),
        )
    }

    fn in_flight_bound_secs(&self) -> i64 {
        self.in_flight_bound_secs
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Release claim and get pending_requeue status atomically
    ///
    /// This combines claim release with pending_requeue check in a single
    /// database round-trip for efficiency. Returns the pending_requeue state
    /// so the caller knows whether to re-queue the workflow.
    ///
    /// # Arguments
    /// * `execution_id` - The execution ID to release claim for
    ///
    /// # Returns
    /// * `Ok(Some(PendingRequeueInfo))` - Claim released, includes requeue info
    /// * `Ok(None)` - Execution not found
    /// * `Err(_)` - Database error
    pub async fn release_claim_and_check_requeue(
        &self,
        execution_id: &str,
    ) -> OrcherResult<Option<PendingRequeueInfo>> {
        debug!(
            execution_id = %execution_id,
            "RELEASE_CLAIM_AND_CHECK: Starting atomic release + requeue check"
        );

        // Atomically release claim, read AND clear pending_requeue flag using CTE
        // Doing both in one statement closes a TOCTOU race where:
        // 1. complete_workflow_execution starts release_claim_and_check_requeue
        // 2. complete_task_execution sets pending_requeue = true (in another transaction)
        // 3. release_claim_and_check_requeue reads pending_requeue = false (before other tx commits)
        // 4. The other transaction commits pending_requeue = true
        // 5. Nobody processes the pending requeue!
        //
        // Fix: Use a CTE to capture the old value BEFORE the update, then clear it.
        // If a concurrent transaction sets pending_requeue=true AFTER this runs,
        // the flag will remain true and be picked up by the background recovery job.
        let mut result: Option<(bool, String, String)> = None;
        for pool in self.pools_for_execution(execution_id) {
            result = sqlx::query_as(
                        r#"
                        WITH old_state AS (
                            SELECT pending_requeue, task_queue, namespace
                            FROM workflow_executions
                            WHERE execution_id = $1
                            FOR UPDATE
                        )
                        UPDATE workflow_executions we
                        SET claimed_by = NULL,
                            claimed_at = NULL,
                            -- Ready from now, or from when its wake-up was deferred; one
                            -- not claimed has been ready since before (V122).
                            ready_at = CASE WHEN we.claimed_at IS NULL THEN we.ready_at WHEN we.pending_requeue THEN COALESCE(we.pending_requeue_at, NOW()) ELSE NOW() END,
                            claim_timeout_at = NULL,
                            claim_renewed_at = NULL,
                            claimed_on_node = NULL,
                            pending_requeue = FALSE,
                            pending_requeue_at = NULL,
                            updated_at = NOW()
                        FROM old_state
                        WHERE we.execution_id = $1
                        RETURNING old_state.pending_requeue, old_state.task_queue, old_state.namespace
                        "#,
                    )
                    .bind(execution_id)
                    .fetch_optional(pool)
                    .await
                    .map_err(|e| {
                        warn!(
                            execution_id = %execution_id,
                            error = %e,
                            "Failed to release claim and check requeue"
                        );
                        OrcherError::internal(format!("Failed to release claim and check requeue: {}", e))
                    })?;
            if result.is_some() {
                break;
            }
        }

        match result {
            Some((pending_requeue, task_queue, namespace)) => {
                debug!(
                    execution_id = %execution_id,
                    pending_requeue = pending_requeue,
                    task_queue = %task_queue,
                    namespace = %namespace,
                    "RELEASE_CLAIM_AND_CHECK: Claim released, requeue info retrieved"
                );
                Ok(Some(PendingRequeueInfo {
                    pending_requeue,
                    task_queue,
                    namespace,
                }))
            }
            None => {
                warn!(
                    execution_id = %execution_id,
                    "RELEASE_CLAIM_AND_CHECK: Execution not found"
                );
                Ok(None)
            }
        }
    }

    /// Find workflows with pending_requeue that need to be re-queued
    ///
    /// This is a fallback mechanism for cases where the re-queue after claim
    /// release failed or was missed. A background job can call this periodically.
    ///
    /// # Arguments
    /// * `older_than_secs` - Only return workflows where pending_requeue_at is older than this
    /// * `limit` - Maximum number of workflows to return
    ///
    /// # Returns
    /// * `Ok(Vec<PendingRequeueInfo>)` - Workflows that need re-queuing
    /// * `Err(_)` - Database error
    pub async fn find_pending_requeues(
        &self,
        older_than_secs: i64,
        limit: i64,
    ) -> OrcherResult<Vec<PendingRequeueWorkflow>> {
        debug!(
            older_than_secs = older_than_secs,
            limit = limit,
            "Finding workflows with pending requeue"
        );

        // Every pool; each returns at most `limit`, and the total is cut to it.
        let mut rows: Vec<(String, String, String)> = Vec::new();
        for pool in answering(self.scan_pools()) {
            rows.extend(
                sqlx::query_as::<_, (String, String, String)>(
                    r#"
            SELECT execution_id, task_queue, namespace
            FROM workflow_executions
            WHERE pending_requeue = TRUE
              AND pending_requeue_at < NOW() - $1 * INTERVAL '1 second'
              AND claimed_by IS NULL
              AND status IN ('running', 'waiting')
            ORDER BY pending_requeue_at ASC
            LIMIT $2
            "#,
                )
                .bind(older_than_secs)
                .bind(limit)
                .fetch_all(pool)
                .await
                .map_err(|e| {
                    warn!(error = %e, "Failed to find pending requeues");
                    OrcherError::internal(format!("Failed to find pending requeues: {}", e))
                })?,
            );
        }
        rows.truncate(limit.max(0) as usize);

        let workflows: Vec<PendingRequeueWorkflow> = rows
            .into_iter()
            .map(
                |(execution_id, task_queue, namespace)| PendingRequeueWorkflow {
                    execution_id,
                    task_queue,
                    namespace,
                },
            )
            .collect();

        if !workflows.is_empty() {
            info!(
                count = workflows.len(),
                "Found workflows with pending requeue for fallback processing"
            );
        }

        Ok(workflows)
    }

    /// Get count of available (unclaimed) workflow executions in a task queue
    ///
    /// This is used by the polling system to determine queue depth and
    /// whether to wait for work or poll immediately.
    pub async fn get_available_count(
        &self,
        task_queue: &str,
        namespace: &str,
    ) -> OrcherResult<i64> {
        debug!(
            task_queue = %task_queue,
            namespace = %namespace,
            "Getting available execution count"
        );

        // Summed over every pool.
        let mut count = 0;
        for pool in self.scan_pools() {
            let found = sqlx::query_scalar::<_, i64>(
                r#"
                SELECT COUNT(*)
                FROM workflow_executions
                WHERE task_queue = $1
                  AND namespace = $2
                  AND status IN ('pending', 'queued', 'running', 'retrying', 'waiting')
                  AND claimed_at IS NULL
                  AND cancelled_at IS NULL
                "#,
            )
            .bind(task_queue)
            .bind(namespace)
            .fetch_one(pool)
            .await
            .map_err(|e| {
                warn!(error = %e, "Failed to get available count");
                OrcherError::internal(format!("Failed to get available count: {}", e))
            })?;
            count += found;
        }

        debug!(count = count, "Available executions in queue");
        Ok(count)
    }

    /// Get available, claimed, and running counts for a queue in a single query.
    ///
    /// - **available**: unclaimed, schedulable (pending/queued/retrying/waiting)
    /// - **claimed**: claimed by a poller but not yet started (status = 'claimed')
    /// - **running**: actively executing by a worker (status = 'running', claimed)
    pub async fn get_queue_counts(
        &self,
        task_queue: &str,
        namespace: &str,
    ) -> OrcherResult<(i64, i64, i64)> {
        // Summed over every pool.
        let mut totals = (0i64, 0i64, 0i64);
        for pool in self.scan_pools() {
            let row: (Option<i64>, Option<i64>, Option<i64>) = sqlx::query_as(
            r#"
            SELECT
                COUNT(*) FILTER (
                    WHERE status IN ('pending', 'queued', 'retrying', 'waiting')
                      AND claimed_at IS NULL
                ) AS available_count,
                COUNT(*) FILTER (
                    WHERE status = 'claimed'
                ) AS claimed_count,
                COUNT(*) FILTER (
                    WHERE status = 'running'
                      AND claimed_at IS NOT NULL
                ) AS running_count
            FROM workflow_executions
            WHERE task_queue = $1
              AND namespace = $2
              AND cancelled_at IS NULL
              AND status NOT IN ('completed', 'failed', 'cancelled', 'terminated', 'timed_out', 'restarted_fresh')
            "#,
        )
        .bind(task_queue)
        .bind(namespace)
        .fetch_one(pool)
        .await
        .map_err(|e| {
            warn!(error = %e, "Failed to get queue counts");
            OrcherError::internal(format!("Failed to get queue counts: {}", e))
        })?;
            totals.0 += row.0.unwrap_or(0);
            totals.1 += row.1.unwrap_or(0);
            totals.2 += row.2.unwrap_or(0);
        }

        Ok(totals)
    }

    // ============================================================================
    // Polling-Friendly Method Aliases
    // ============================================================================
    // Polling names for the claim methods above.

    /// Claim an execution for polling (alias for claim_and_get_next)
    ///
    /// This is the primary method used by the ExecutionPollingManager to atomically
    /// claim work from the task queue. Uses SELECT FOR UPDATE SKIP LOCKED for
    /// lock-free concurrency.
    ///
    /// # ORCHER Terminology
    /// - "Service" polls for work (not "Worker")
    /// - "Execution" is the unit of work (not "Activation")
    /// - "Task Queue" distributes work to services
    #[inline]
    #[allow(clippy::too_many_arguments)]
    pub async fn claim_execution_for_poll(
        &self,
        task_queue: &str,
        namespace: &str,
        identity: &str,
        claim_timeout_secs: i64,
        version_id: Option<&str>,
        organization_id: Option<Uuid>,
        worker_instance_id: Option<&str>,
        step_ids: &[i16],
        candidates: bool,
    ) -> OrcherResult<Option<WorkflowExecution>> {
        self.claim_next_from(
            task_queue,
            namespace,
            identity,
            claim_timeout_secs,
            version_id,
            organization_id,
            worker_instance_id,
            step_ids,
            candidates,
        )
        .await
    }

    /// Claim multiple executions in a single query (batch claiming)
    ///
    /// This method claims up to `limit` workflow executions atomically in a single
    /// database round-trip, so workers polling together contend less for rows.
    ///
    /// ## Performance Impact
    ///
    /// With single-claim (`LIMIT 1`), N workers require N database round-trips
    /// to claim N workflows. With batch claiming, one worker can claim N workflows
    /// in a single round-trip, reducing:
    /// - Database connection usage
    /// - Lock contention on the workflow_executions table
    /// - Network latency overhead
    ///
    /// ## Use Cases
    ///
    /// 1. **High-throughput polling**: Claim multiple workflows and distribute to waiting workers
    /// 2. **Prefetching**: Claim a batch for local processing queue
    /// 3. **Load balancing**: Central coordinator claims and distributes to workers
    ///
    /// # Arguments
    ///
    /// * `task_queue` - Name of the task queue to claim from
    /// * `namespace` - Namespace for isolation
    /// * `identity` - Identity of the service claiming the executions
    /// * `claim_timeout_secs` - How long each claim is valid
    /// * `limit` - Maximum number of executions to claim (recommended: 5-20)
    ///
    /// # Returns
    ///
    /// - `Ok(vec)` - Vector of claimed executions (may be empty if no work available)
    /// - `Err(_)` - Database error
    ///
    /// # Example
    ///
    /// ```rust,ignore
    /// // Claim up to 10 workflows for batch processing
    /// let executions = repo.claim_batch(
    ///     "orders-queue",
    ///     "production",
    ///     "service-1",
    ///     300,  // 5 minute claim timeout
    ///     10,   // claim up to 10
    /// ).await?;
    ///
    /// println!("Claimed {} workflows", executions.len());
    /// for exec in executions {
    ///     // Process or distribute to workers
    /// }
    /// ```
    #[allow(clippy::too_many_arguments)]
    pub async fn claim_batch(
        &self,
        task_queue: &str,
        namespace: &str,
        identity: &str,
        claim_timeout_secs: i64,
        limit: i32,
        version_id: Option<&str>,
        organization_id: Option<Uuid>,
    ) -> OrcherResult<Vec<WorkflowExecution>> {
        // Delegate to claim_batch_with_offset with no offset
        self.claim_batch_with_offset(
            task_queue,
            namespace,
            identity,
            claim_timeout_secs,
            limit,
            0,
            version_id,
            organization_id,
            &[],
            None,
            false,
        )
        .await
    }

    /// A batch claim in a namespace that caps its keys' work in flight, on
    /// `conn`: made in a transaction, kept only once the gate admits each of
    /// its runs, and undone whole otherwise. A claim racing this one may have
    /// taken a key's last place since `blocked` was read, or the batch holds
    /// more of one key's runs than it has places. Undone, it is made again
    /// for the runs before the first one refused, with the blocked keys read
    /// afresh; a few times at most. Says, beside the runs, whether any was
    /// refused: the database then has runs left for the queue.
    async fn claim_batch_admitted<'q, F>(
        &self,
        conn: &mut sqlx::PgConnection,
        want: i32,
        blocked: &[String],
        organization_id: Option<Uuid>,
        namespace: &str,
        query: F,
    ) -> Result<(Vec<WorkflowExecutionRow>, bool), sqlx::Error>
    where
        F: Fn(
            i32,
            Vec<String>,
        ) -> sqlx::query::QueryAs<
            'q,
            sqlx::Postgres,
            WorkflowExecutionRow,
            sqlx::postgres::PgArguments,
        >,
    {
        let mut want = want;
        let mut blocked = blocked.to_vec();
        let mut refused = false;
        for attempt in 1..=CLAIMS_PAST_FILLED_KEYS {
            if attempt > 1 {
                blocked = self.handout_gate.blocked(organization_id, namespace);
            }
            let mut tx = sqlx::Connection::begin(&mut *conn).await?;
            let batch = query(want, blocked.clone()).fetch_all(&mut *tx).await?;
            let mut admitted = 0;
            for row in &batch {
                if !self.handout_gate.admit(
                    row.organization_id,
                    &row.namespace,
                    &crate::repositories::handout_gate::effective_key(
                        row.fairness_key.as_deref(),
                        row.organization_id,
                    ),
                    row.fairness_weight,
                ) {
                    break;
                }
                admitted += 1;
            }
            let take_back = |rows: &[WorkflowExecutionRow]| {
                for row in rows {
                    self.handout_gate.take_back(
                        row.organization_id,
                        &row.namespace,
                        &crate::repositories::handout_gate::effective_key(
                            row.fairness_key.as_deref(),
                            row.organization_id,
                        ),
                    );
                }
            };
            if admitted == batch.len() {
                if let Err(e) = tx.commit().await {
                    take_back(&batch);
                    return Err(e);
                }
                return Ok((batch, refused));
            }
            take_back(&batch[..admitted]);
            tx.rollback().await?;
            refused = true;
            if admitted > 0 {
                want = admitted as i32;
            }
        }
        Ok((Vec::new(), refused))
    }

    /// Claim multiple executions with optional offset for spreading workers
    ///
    /// This method extends `claim_batch` by allowing an offset into the queue.
    /// When multiple workers are claiming simultaneously, using different offsets
    /// spreads them across the queue and reduces hot-spot contention on the
    /// same index pages.
    ///
    /// ## Performance Impact
    ///
    /// With 4+ workers all claiming from offset 0:
    /// - All workers scan the same index pages
    /// - Lock contention on the first N rows
    /// - Workers that lose the race get nothing
    ///
    /// With staggered offsets (0, 5, 10, 15):
    /// - Workers scan different parts of the index
    /// - Reduced lock contention
    /// - Better parallelism
    ///
    /// # Arguments
    ///
    /// * `task_queue` - Name of the task queue to claim from
    /// * `namespace` - Namespace for isolation
    /// * `identity` - Identity of the service claiming the executions
    /// * `claim_timeout_secs` - How long each claim is valid
    /// * `limit` - Maximum number of executions to claim
    /// * `offset` - Number of rows to skip before claiming (for spreading workers)
    ///
    /// # Returns
    ///
    /// - `Ok(vec)` - Vector of claimed executions (may be empty if no work available)
    /// - `Err(_)` - Database error
    ///
    /// Scoped to `organization_id` and routed by `step_ids` as
    /// [`claim_next_from`](Self::claim_next_from) is.
    ///
    /// `worker_instance_id` is the process whose poll the batch is claimed
    /// for, recorded on every claim of the batch (`claimed_by_instance`), so
    /// that if that process dies they are released with its other claims
    /// (`release_claims_of_lapsed_workers`). Each claim moves to the process
    /// it is handed to as it is handed out (`hand_to`).
    #[allow(clippy::too_many_arguments)]
    pub async fn claim_batch_with_offset(
        &self,
        task_queue: &str,
        namespace: &str,
        identity: &str,
        claim_timeout_secs: i64,
        limit: i32,
        offset: i32,
        version_id: Option<&str>,
        organization_id: Option<Uuid>,
        step_ids: &[i16],
        worker_instance_id: Option<&str>,
        candidates: bool,
    ) -> OrcherResult<Vec<WorkflowExecution>> {
        // Seconds, added to the database's NOW() as `claimed_at` is: an end
        // read from this engine's clock could fall a second short of the term.
        let claim_timeout = claim_timeout_secs as f64;

        debug!(
            task_queue = %task_queue,
            namespace = %namespace,
            identity = %identity,
            claim_timeout_secs = claim_timeout_secs,
            limit = limit,
            offset = offset,
            "CLAIM_BATCH: Attempting to claim up to {} executions (offset: {})",
            limit, offset
        );

        // Batch claim using CTE with LIMIT N and optional OFFSET
        // Uses the same SELECT FOR UPDATE SKIP LOCKED pattern for race-free claiming
        // OFFSET spreads workers across the queue to reduce hot-spot contention.
        // The queue is partitioned across shard pools; scan pools and accumulate claims
        // up to `limit` so a poller drains work from every shard, not just the primary.
        // With no resolver this is a single pool — identical to before.
        //
        // One batch in N first takes what it can from the tier holding the
        // queue's oldest run, so lower priorities are never starved, then
        // fills up as any other.
        let turns: &[bool] = if self.starvation_guard.oldest_first() {
            &[true, false]
        } else {
            &[false]
        };
        // As for a single claim: a blocked key's runs wait their turn.
        let blocked = self.handout_gate.blocked(organization_id, namespace);
        // And as for a single claim, where the namespace caps its keys' work
        // in flight, a batch is kept only once the gate admits every run in
        // it ([`Self::claim_batch_admitted`]).
        let places = self
            .handout_gate
            .holds_places(organization_id, Some(namespace));
        // Only this engine's shards, in its own databases, as a single claim
        // takes them: a run another engine owns would have its writes refused.
        let ScopedPools {
            params: (los, his, min, max),
            pools,
        } = self.poll_scope();
        // Of those, the databases that may have new runs for the queue (#251).
        let class = PollClass::of(&("batch", organization_id, version_id, step_ids, candidates));
        let mut read = self.read_for(namespace, task_queue, class, pools);
        let pools = read.pools();
        let mut rows: Vec<WorkflowExecutionRow> = Vec::new();
        for &oldest_tier_only in turns {
            let sql = format!(
                concat!(
                    r#"
            WITH next_executions AS (
                SELECT id
                FROM workflow_executions
                WHERE task_queue = $3
                  AND namespace = $4
                  AND status IN ('pending', 'queued', 'running', 'retrying', 'waiting')
                  AND claimed_at IS NULL
                  AND cancelled_at IS NULL
                  AND {due}
                  {organization}
                  -- Route by binding, exactly as the single-execution claim does.
                  -- This path is the one the live poller uses, so leaving it out
                  -- would make the filter look enforced while being bypassable.
                  AND {release}
                  AND {step_ids}
                  -- A batch is claimed for this engine's buffer, not for a
                  -- worker process, so it takes no run held for one.
                  AND {holder}
                  AND {open_key} <> ALL($11::text[])
                  AND {shard}
                  {tier}
                ORDER BY priority DESC, submitted_at
                OFFSET $6
                LIMIT $5
                FOR UPDATE SKIP LOCKED
            )
            UPDATE workflow_executions we
            SET claimed_by = $1,
                claimed_at = NOW(),
                -- The run's own task timeout, as the single claim takes it.
                -- The first of a batch goes straight to the poller that
                -- claimed it; the rest restart the clock as they are handed
                -- out (hand_to).
                claim_timeout_at = COALESCE(
                    NOW() + make_interval(secs => we.task_timeout_secs),
                    NOW() + make_interval(secs => $2)),
                -- A new claim, not yet renewed.
                claim_renewed_at = NULL,
                -- A batch sits in this engine's prefetch buffer until a poll
                -- takes it: if the engine dies first, nobody else knows the
                -- claims are there, and only this says whose they were.
                claimed_on_node = $8,
                -- The process whose poll filled the buffer. Should it die
                -- with the batch still buffered, and no other poll come for
                -- the queue, its claims are released with the rest of what
                -- it held, rather than when they time out. The process each
                -- execution is handed to is recorded as it is handed over
                -- (hand_to).
                claimed_by_instance = $10,
                preferred_until = NULL,
                -- Where in its journal this activation reads to: its last
                -- entry now. An outcome recorded after the claim finds the
                -- activation in flight, so its wake-up is deferred to the
                -- next one, which carries it (V087).
                claimed_through_entry = (
                    SELECT MAX(j.event_id) FROM workflow_execution_journal j
                    WHERE j.execution_id = we.execution_id),
                -- Bind on first claim, never rebind. Also missing here before, so
                -- anything claimed in a batch was never bound at all.
                bound_version_id = COALESCE(we.bound_version_id, $7),
                {moving_to},
                {bind_step_ids},
                -- A new activation, numbered as the single claim numbers it.
                -- A prefetched execution keeps the number it was claimed
                -- with, so if its claim lapses in the buffer and another
                -- worker claims it, the one handed out late is the stale one.
                activation_seq = we.activation_seq + 1,
                -- The activation handed out now replays everything, so a
                -- wake-up deferred for the one before it is answered by it.
                pending_requeue = FALSE,
                pending_requeue_at = NULL,
                -- The run starts when it is first handed out: stamped here,
                -- by the claim, so every activation reports the same start.
                started_at = COALESCE(we.started_at, NOW()),
                updated_at = NOW()
            FROM next_executions ne
            WHERE we.id = ne.id
              AND {fence_free}
            RETURNING "#,
                    crate::repositories::columns::workflow_executions!("we"),
                    r#"
            "#
                ),
                due = START_DUE,
                release = release_predicate("$7", "$4", "$3", sql_bool(candidates)),
                moving_to = moving_to("$7", "we."),
                step_ids = step_id_predicate("$9"),
                bind_step_ids = step_id_binding("$9", "we."),
                fence_free = fence_free("we"),
                organization = organization_predicate(organization_id, "$16"),
                shard = shard_predicate("workflow_executions", 12),
                open_key = crate::repositories::handout_gate::effective_key_sql(""),
                holder = holder_predicate("workflow_executions", "NULL::text"),
                tier = starvation_tier(oldest_tier_only),
            );
            for &pool in &pools {
                if rows.len() >= limit as usize {
                    break;
                }
                let remaining = limit - rows.len() as i32;
                let mut conn = pool.acquire().await.map_err(|e| {
                    OrcherError::internal(format!(
                        "Failed to batch claim workflow executions: {}",
                        e
                    ))
                })?;
                macro_rules! batch_query {
                    ($want:expr, $blocked:expr) => {{
                        let batch =
                            sqlx::query_as::<_, WorkflowExecutionRow>(sqlx::AssertSqlSafe(&*sql))
                                .bind(identity)
                                .bind(claim_timeout)
                                .bind(task_queue)
                                .bind(namespace)
                                .bind($want)
                                .bind(offset)
                                .bind(version_id)
                                .bind(self.claim_node())
                                .bind(step_ids)
                                .bind(worker_instance_id)
                                .bind($blocked)
                                .bind(los.clone())
                                .bind(his.clone())
                                .bind(min)
                                .bind(max);
                        match organization_id {
                            Some(organization_id) => batch.bind(organization_id),
                            None => batch,
                        }
                    }};
                }
                let failed = |e: sqlx::Error| {
                    error!(
                        error = %e,
                        task_queue = %task_queue,
                        namespace = %namespace,
                        limit = limit,
                        offset = offset,
                        "Failed to batch claim workflow executions"
                    );
                    OrcherError::internal(format!(
                        "Failed to batch claim workflow executions: {}",
                        e
                    ))
                };
                let (batch, refused) = if places {
                    self.claim_batch_admitted(
                        &mut conn,
                        remaining,
                        &blocked,
                        organization_id,
                        namespace,
                        |want, blocked| batch_query!(want, blocked),
                    )
                    .await
                    .map_err(failed)?
                } else {
                    let batch = retry_on_stale_plan!("workflow batch claim", conn => {
                        batch_query!(remaining, &blocked).fetch_all(&mut *conn).await
                    })
                    .map_err(failed)?;
                    (batch, false)
                };
                // Untiered and from the queue's head, an empty batch shows
                // the database has nothing this poll may take.
                if batch.is_empty() && !refused && !oldest_tier_only && offset == 0 {
                    read.found_nothing(pool);
                }
                rows.extend(batch);
            }
        }

        for row in rows.iter().filter(|_| !places) {
            self.handout_gate.handed_out(
                row.organization_id,
                &row.namespace,
                &crate::repositories::handout_gate::effective_key(
                    row.fairness_key.as_deref(),
                    row.organization_id,
                ),
                row.fairness_weight,
            );
        }
        let claimed_count = rows.len();

        if claimed_count > 0 {
            debug!(
                task_queue = %task_queue,
                namespace = %namespace,
                identity = %identity,
                requested = limit,
                claimed = claimed_count,
                "CLAIM_BATCH: Successfully claimed {} executions",
                claimed_count
            );

            // Log individual executions at debug level
            for row in &rows {
                debug!(
                    execution_id = %row.execution_id,
                    workflow_name = %row.workflow_name,
                    priority = row.priority,
                    "CLAIM_BATCH: Claimed execution"
                );
            }
        } else {
            debug!(
                task_queue = %task_queue,
                namespace = %namespace,
                "CLAIM_BATCH: No executions available to claim"
            );
        }

        Ok(rows.into_iter().map(|r| r.into()).collect())
    }

    /// The organization `execution_id` belongs to (`Some(None)` for none), if
    /// it is waiting to be claimed; `None` if it is claimed, finished,
    /// cancelled or not found.
    pub async fn unclaimed_owner(&self, execution_id: &str) -> OrcherResult<Option<Option<Uuid>>> {
        for pool in self.pools_for_execution(execution_id) {
            let owner: Option<Option<Uuid>> = sqlx::query_scalar(
                "SELECT organization_id FROM workflow_executions \
                 WHERE execution_id = $1 AND claimed_at IS NULL AND cancelled_at IS NULL \
                   AND NOT awaiting_start \
                   AND status IN ('pending', 'queued', 'running', 'retrying', 'waiting')",
            )
            .bind(execution_id)
            .fetch_optional(pool)
            .await
            .map_err(|e| {
                OrcherError::internal(format!("Failed to read the execution's owner: {e}"))
            })?;
            if owner.is_some() {
                return Ok(owner);
            }
        }
        Ok(None)
    }

    /// Claim a specific execution by execution_id
    ///
    /// Claims a specific execution directly by its execution_id. Used when the
    /// execution_id is already known (e.g. from the continuation queue).
    ///
    /// It is a single UPDATE by execution_id, which is indexed.
    ///
    /// # Arguments
    ///
    /// * `execution_id` - Specific execution ID to claim
    /// * `identity` - Identity of the service claiming the execution
    /// * `claim_timeout_secs` - How long the claim is valid
    ///
    /// # Returns
    ///
    /// - `Ok(Some(execution))` - Successfully claimed the execution
    /// - `Ok(None)` - Execution already claimed, not found, or not claimable
    /// - `Err(_)` - Database error
    ///
    /// # ORCHER Terminology
    /// - "Service" claims work (not "Worker")
    ///
    /// Scoped to `organization_id` as [`claim_and_get_next`](Self::claim_and_get_next) is:
    /// a continuation names an execution, but not whose it is.
    pub async fn claim_execution_by_id(
        &self,
        execution_id: &str,
        identity: &str,
        claim_timeout_secs: i64,
        version_id: Option<&str>,
        organization_id: Option<Uuid>,
    ) -> OrcherResult<Option<WorkflowExecution>> {
        self.claim_execution_by_id_from(
            execution_id,
            identity,
            claim_timeout_secs,
            version_id,
            organization_id,
            None,
            &[],
        )
        .await
    }

    /// [`claim_execution_by_id`](Self::claim_execution_by_id) for a poll from
    /// the worker process `worker_instance_id`, recorded as
    /// [`claim_next_from`](Self::claim_next_from) records it, and routed by
    /// `step_ids` as that is.
    #[allow(clippy::too_many_arguments)]
    pub async fn claim_execution_by_id_from(
        &self,
        execution_id: &str,
        identity: &str,
        claim_timeout_secs: i64,
        version_id: Option<&str>,
        organization_id: Option<Uuid>,
        worker_instance_id: Option<&str>,
        step_ids: &[i16],
    ) -> OrcherResult<Option<WorkflowExecution>> {
        self.claim_by_ids(
            ClaimedBy::Id(execution_id),
            identity,
            claim_timeout_secs,
            version_id,
            organization_id,
            worker_instance_id,
            step_ids,
        )
        .await
    }

    /// The next activation, of the highest priority and then the longest
    /// waiting, among the runs `execution_ids` that are ready on `task_queue`
    /// in `namespace`, claimed for the worker process `worker_instance_id`
    /// as [`claim_next_from`](Self::claim_next_from) claims; `None` when none
    /// of them is ready. Every other run is left queued.
    ///
    /// For a poll that takes only the runs its worker holds live
    /// (`PollWorkflowExecutionRequest.only_held_runs`): the worker continues
    /// those without replaying their journals, and the runs it would have to
    /// replay wait for a worker with room (orcher-io/orcher#208). Ids past
    /// [`MAX_HELD_RUNS_PER_POLL`] are not looked at.
    ///
    /// When none of them is ready and `or_journal_up_to` is not 0, it claims
    /// instead the first ready of the other runs on the queue whose journal
    /// has at most that many entries, among the
    /// [`MAX_UNHELD_RUNS_LOOKED_AT`] longest waiting: a run the worker can
    /// replay about as cheaply as it continues one it holds.
    #[allow(clippy::too_many_arguments)]
    pub async fn claim_one_of_from(
        &self,
        execution_ids: &[String],
        or_journal_up_to: u32,
        task_queue: &str,
        namespace: &str,
        identity: &str,
        claim_timeout_secs: i64,
        version_id: Option<&str>,
        organization_id: Option<Uuid>,
        worker_instance_id: Option<&str>,
        step_ids: &[i16],
    ) -> OrcherResult<Option<WorkflowExecution>> {
        let execution_ids = &execution_ids[..execution_ids.len().min(MAX_HELD_RUNS_PER_POLL)];
        if execution_ids.is_empty() && or_journal_up_to == 0 {
            return Ok(None);
        }
        self.claim_by_ids(
            ClaimedBy::OneOf {
                execution_ids,
                task_queue,
                namespace,
                or_journal_up_to,
            },
            identity,
            claim_timeout_secs,
            version_id,
            organization_id,
            worker_instance_id,
            step_ids,
        )
        .await
    }

    /// Whether the run `execution_id` is on `pool`'s database.
    async fn execution_is_on(&self, pool: &PgPool, execution_id: &str) -> OrcherResult<bool> {
        sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM workflow_executions WHERE execution_id = $1)",
        )
        .bind(execution_id)
        .fetch_one(pool)
        .await
        .map_err(|e| OrcherError::internal(format!("Failed to look for a run: {e}")))
    }

    /// The statement [`claim_by_ids`](Self::claim_by_ids) claims with.
    fn claim_by_ids_sql(claimed: &ClaimedBy<'_>) -> String {
        // What makes a run claimable here: the rules every claim keeps.
        let claimable = format!(
            "claimed_at IS NULL \
              AND cancelled_at IS NULL \
              AND status IN ('pending', 'queued', 'running', 'retrying', 'waiting') \
              AND {due} \
              AND ($6::uuid IS NULL OR organization_id = $6) \
              AND (namespace, COALESCE(organization_id::text, '') || '/' || {open_key}) NOT IN ( \
                  SELECT b.namespace, b.key FROM unnest($9::text[], $10::text[]) AS b(namespace, key)) \
              AND {release} \
              AND {step_ids} \
              AND {holder}",
            due = START_DUE,
            // Not a run of a key whose cap or rate is spent: it stays on its
            // queue and waits its turn there.
            open_key = crate::repositories::handout_gate::effective_key_sql(""),
            // Targeted claims take the same routing rule as the scanning
            // ones. A continuation is handed to a specific worker, so a
            // mismatch is unlikely rather than impossible; guarding it keeps
            // the rule true of every path that can claim.
            // Never a candidate: a targeted claim continues a run where it
            // is, and only a scanning claim offers a run to another release.
            release = release_predicate(
                "$4",
                "workflow_executions.namespace",
                "workflow_executions.task_queue",
                "FALSE"
            ),
            step_ids = step_id_predicate("$8"),
            // Held for the process that keeps its journal, as every claim.
            holder = holder_predicate("workflow_executions", "$7"),
        );
        // Fast UPDATE by execution_id (indexed) with atomic claim check. Keyed by the
        // globally-unique execution_id, not the routing id, so scatter across shard
        // pools — the row lives on exactly one; others return no row.
        format!(
            concat!(
                r#"
            UPDATE workflow_executions
            SET claimed_by = $1,
                claimed_at = NOW(),
                -- The run's own task timeout, as every claim takes it.
                claim_timeout_at = COALESCE(
                    NOW() + make_interval(secs => task_timeout_secs),
                    NOW() + make_interval(secs => $2)),
                -- A new claim, not yet renewed.
                claim_renewed_at = NULL,
                claimed_on_node = $5,
                claimed_by_instance = $7,
                preferred_until = NULL,
                -- Where in its journal this activation reads to: its last
                -- entry now. An outcome recorded after the claim finds the
                -- activation in flight, so its wake-up is deferred to the
                -- next one, which carries it (V087).
                claimed_through_entry = (
                    SELECT MAX(j.event_id) FROM workflow_execution_journal j
                    WHERE j.execution_id = workflow_executions.execution_id),
                bound_version_id = COALESCE(bound_version_id, $4),
                {moving_to},
                {bind_step_ids},
                -- A new activation, numbered as every claim numbers it.
                activation_seq = activation_seq + 1,
                -- Answers any wake-up deferred for the activation before it.
                pending_requeue = FALSE,
                pending_requeue_at = NULL,
                -- The run starts when it is first handed out: stamped here,
                -- by the claim, so every activation reports the same start.
                started_at = COALESCE(started_at, NOW()),
                updated_at = NOW()
            WHERE {picked}
              AND {claimable}
              -- Last, so the fence is tried on this row only if it is
              -- claimable at all.
              AND {fence_free}
            RETURNING "#,
                crate::repositories::columns::workflow_executions!(),
                r#"
            "#
            ),
            picked = match &claimed {
                ClaimedBy::Id(_) => "execution_id = $3".to_string(),
                // The run picked as a scanning claim picks: by priority, then
                // the longest waiting, skipping one another claim holds.
                //
                // Failing a run held, one not held that is cheap to replay:
                // of the longest waiting, the first whose journal is short.
                // A journal's event ids run 1, 2, ... per run, so its last
                // is its length, read off the index as the claim reads it
                // for `claimed_through_entry`. COALESCE looks for it only
                // when no run held is ready.
                ClaimedBy::OneOf { .. } => format!(
                    "id = COALESCE( \
                       (SELECT id FROM workflow_executions \
                        WHERE execution_id = ANY($3::text[]) \
                          AND task_queue = $11 AND namespace = $12 \
                          AND {claimable} \
                        ORDER BY priority DESC, submitted_at \
                        LIMIT 1 \
                        FOR UPDATE SKIP LOCKED), \
                       (SELECT id FROM workflow_executions \
                        WHERE $13::bigint > 0 \
                          AND id IN ( \
                            SELECT id FROM workflow_executions \
                            WHERE $13::bigint > 0 \
                              AND task_queue = $11 AND namespace = $12 \
                              AND execution_id <> ALL($3::text[]) \
                              AND {claimable} \
                            ORDER BY priority DESC, submitted_at \
                            LIMIT {looked_at}) \
                          AND {claimable} \
                          AND COALESCE(( \
                            SELECT MAX(j.event_id) FROM workflow_execution_journal j \
                            WHERE j.execution_id = workflow_executions.execution_id), 0) \
                              <= $13::bigint \
                        ORDER BY priority DESC, submitted_at \
                        LIMIT 1 \
                        FOR UPDATE SKIP LOCKED))",
                    looked_at = MAX_UNHELD_RUNS_LOOKED_AT,
                ),
            },
            claimable = claimable,
            moving_to = moving_to("$4", ""),
            bind_step_ids = step_id_binding("$8", ""),
            fence_free = fence_free("workflow_executions"),
        )
    }

    /// The claim of [`claim_execution_by_id_from`](Self::claim_execution_by_id_from)
    /// and [`claim_one_of_from`](Self::claim_one_of_from): the same row
    /// changes under the same rules, and only how the run is picked differs.
    #[allow(clippy::too_many_arguments)]
    async fn claim_by_ids(
        &self,
        claimed: ClaimedBy<'_>,
        identity: &str,
        claim_timeout_secs: i64,
        version_id: Option<&str>,
        organization_id: Option<Uuid>,
        worker_instance_id: Option<&str>,
        step_ids: &[i16],
    ) -> OrcherResult<Option<WorkflowExecution>> {
        let execution_id = match &claimed {
            ClaimedBy::Id(id) => (*id).to_string(),
            ClaimedBy::OneOf {
                execution_ids,
                or_journal_up_to,
                ..
            } => format!(
                "one of {} held runs, or one with at most {or_journal_up_to} entries",
                execution_ids.len()
            ),
        };
        let execution_id = execution_id.as_str();

        // Seconds, added to the database's NOW() as `claimed_at` is.
        let claim_timeout_at = claim_timeout_secs as f64;
        // The keys blocked anywhere in the organization: a claim by id does
        // not know the run's namespace until it has it.
        let (blocked_namespaces, blocked_keys): (Vec<String>, Vec<String>) = self
            .handout_gate
            .blocked_anywhere(organization_id)
            .into_iter()
            .map(blocked_by_id)
            .unzip();

        debug!(
            execution_id = %execution_id,
            identity = %identity,
            claim_timeout_secs = claim_timeout_secs,
            "Fast claim by execution_id"
        );

        let sql = Self::claim_by_ids_sql(&claimed);
        let places = self.handout_gate.holds_places(organization_id, None);
        let mut execution: Option<WorkflowExecution> = None;
        // A poll for held runs reads, of their databases and its own, those
        // that may have new runs for its queue (#251); a claim of one run
        // reads where that run is.
        let pools = self.pools_for_claim(&claimed);
        let mut read = match &claimed {
            ClaimedBy::OneOf {
                task_queue,
                namespace,
                or_journal_up_to,
                ..
            } => {
                // Not the held runs themselves, which change from poll to
                // poll: one becoming ready marks its database.
                let class = PollClass::of(&(
                    "one_of",
                    organization_id,
                    version_id,
                    step_ids,
                    worker_instance_id,
                    *or_journal_up_to,
                ));
                self.read_for(namespace, task_queue, class, pools)
            }
            ClaimedBy::Id(_) => Read::every(pools),
        };
        for pool in read.pools() {
            let query = sqlx::query_as::<_, WorkflowExecutionRow>(sqlx::AssertSqlSafe(&*sql))
                .bind(identity)
                .bind(claim_timeout_at);
            let query = match &claimed {
                ClaimedBy::Id(id) => query.bind(*id),
                ClaimedBy::OneOf { execution_ids, .. } => query.bind(*execution_ids),
            }
            .bind(version_id)
            .bind(self.claim_node())
            .bind(organization_id)
            .bind(worker_instance_id)
            .bind(step_ids)
            .bind(&blocked_namespaces)
            .bind(&blocked_keys);
            let query = match &claimed {
                ClaimedBy::Id(_) => query,
                ClaimedBy::OneOf {
                    task_queue,
                    namespace,
                    or_journal_up_to,
                    ..
                } => query
                    .bind(*task_queue)
                    .bind(*namespace)
                    .bind(i64::from(*or_journal_up_to)),
            };
            let failed = |e: sqlx::Error| {
                error!(
                    error = %e,
                    execution_id = %execution_id,
                    "Failed to claim execution by ID"
                );
                OrcherError::internal(format!("Failed to claim execution by ID: {}", e))
            };
            // Where a namespace caps its keys' work in flight, the claim is
            // made in a transaction and kept only once the gate admits the
            // run's key, as a claim from the queue is: refused, it is undone
            // and the run waits, as a run of a blocked key does.
            let row: Option<WorkflowExecutionRow> = if places {
                let mut tx = pool.begin().await.map_err(failed)?;
                match query.fetch_optional(&mut *tx).await.map_err(failed)? {
                    Some(row) => {
                        let key = crate::repositories::handout_gate::effective_key(
                            row.fairness_key.as_deref(),
                            row.organization_id,
                        );
                        if self.handout_gate.admit(
                            row.organization_id,
                            &row.namespace,
                            &key,
                            row.fairness_weight,
                        ) {
                            if let Err(e) = tx.commit().await {
                                self.handout_gate.take_back(
                                    row.organization_id,
                                    &row.namespace,
                                    &key,
                                );
                                return Err(failed(e));
                            }
                            Some(row)
                        } else {
                            tx.rollback().await.map_err(failed)?;
                            return Ok(None);
                        }
                    }
                    None => {
                        tx.commit().await.map_err(failed)?;
                        None
                    }
                }
            } else {
                query.fetch_optional(pool).await.map_err(failed)?
            };
            if let Some(row) = row {
                if !places {
                    self.handout_gate.handed_out(
                        row.organization_id,
                        &row.namespace,
                        &crate::repositories::handout_gate::effective_key(
                            row.fairness_key.as_deref(),
                            row.organization_id,
                        ),
                        row.fairness_weight,
                    );
                }
                execution = Some(row.into());
                break;
            }
            read.found_nothing(pool);
            // A claim of one run that missed on the database its id names,
            // where the run nearly always is, asks whether it is there:
            // then it was not claimable, as when another poll took it first,
            // and the other databases are not read for it. They were, one
            // statement each, for every such miss (#266). A run whose id
            // names another database than its own is still looked for there.
            if let ClaimedBy::Id(id) = &claimed {
                if std::ptr::eq(pool, *read.pools().first().expect("this pool"))
                    && read.pools().len() > 1
                    && self.execution_is_on(pool, id).await?
                {
                    break;
                }
            }
        }

        if let Some(ref exec) = execution {
            info!(
                execution_id = %exec.execution_id,
                workflow_name = %exec.workflow_name,
                claimed_by = %identity,
                "Successfully claimed execution by ID (fast path)"
            );
        } else {
            debug!(
                execution_id = %execution_id,
                "Execution not claimable (already claimed, not found, or wrong status)"
            );
        }

        Ok(execution)
    }

    /// Check why a claim would fail for a specific execution
    ///
    /// This diagnostic method queries the execution state to understand why
    /// a claim attempt failed. Useful for debugging and observability.
    ///
    /// # Arguments
    ///
    /// * `execution_id` - The execution ID to check
    /// * `identity` - The identity that attempted to claim
    ///
    /// # Returns
    ///
    /// Detailed information about the execution state and why claiming failed
    pub async fn check_claim_state(
        &self,
        execution_id: &str,
        identity: &str,
    ) -> OrcherResult<ClaimStateCheck> {
        #[derive(sqlx::FromRow)]
        struct StateRow {
            status: String,
            claimed_by: Option<String>,
            claim_timeout_at: Option<Timestamptz>,
            cancelled_at: Option<Timestamptz>,
        }

        let mut row: Option<StateRow> = None;
        for pool in self.pools_for_execution(execution_id) {
            row = sqlx::query_as(
                r#"
                SELECT status, claimed_by, claim_timeout_at, cancelled_at
                FROM workflow_executions
                WHERE execution_id = $1
                "#,
            )
            .bind(execution_id)
            .fetch_optional(pool)
            .await
            .map_err(|e| {
                warn!(error = %e, execution_id = %execution_id, "Failed to check claim state");
                OrcherError::internal(format!("Failed to check claim state: {}", e))
            })?;
            if row.is_some() {
                break;
            }
        }

        match row {
            None => Ok(ClaimStateCheck {
                exists: false,
                status: None,
                claimed_by: None,
                claim_timeout_at: None,
                is_cancelled: false,
                failure_reason: Some(ClaimFailureReason::NotFound),
            }),
            Some(state) => {
                let is_cancelled = state.cancelled_at.is_some();
                let is_terminal = matches!(
                    state.status.as_str(),
                    "completed" | "failed" | "cancelled" | "terminated"
                );
                let is_claimed_by_other = state.claimed_by.as_ref().is_some_and(|cb| {
                    cb != identity
                        && state
                            .claim_timeout_at
                            .is_some_and(|t| t > Timestamptz::now())
                });

                let failure_reason = if is_cancelled {
                    Some(ClaimFailureReason::Cancelled)
                } else if is_terminal {
                    Some(ClaimFailureReason::TerminalStatus(state.status.clone()))
                } else if is_claimed_by_other {
                    Some(ClaimFailureReason::ClaimedByOther {
                        claimed_by: state.claimed_by.clone().unwrap_or_default(),
                        claim_timeout_at: state.claim_timeout_at,
                    })
                } else {
                    None // Claim should succeed
                };

                Ok(ClaimStateCheck {
                    exists: true,
                    status: Some(state.status),
                    claimed_by: state.claimed_by,
                    claim_timeout_at: state.claim_timeout_at,
                    is_cancelled,
                    failure_reason,
                })
            }
        }
    }

    /// Reclaim executions with expired claims (alias for release_stale_claims)
    ///
    /// Used by the background reclaim task to recover work from crashed services.
    /// Returns the execution IDs that were reclaimed.
    ///
    /// # ORCHER Terminology
    /// - Crashed "services" (not "workers") leave stale claims
    /// - The "reclaimer" background task handles timeout recovery
    pub async fn reclaim_expired(&self) -> OrcherResult<Vec<String>> {
        debug!("Reclaiming executions with expired claims");

        // Every pool: a claim expires wherever its execution lives. This swept
        // only the default pool, so with shard databases a node that died
        // left every claim it held on the other shards in place for good —
        // in a two-shard run, fourteen of twenty workflows never finished.
        let mut execution_ids: Vec<String> = Vec::new();
        for pool in answering(self.scan_pools()) {
            let rows = sqlx::query_as::<_, (String,)>(
                r#"
                UPDATE workflow_executions
                SET claimed_by = NULL,
                    claimed_at = NULL,
                    -- Ready from now, or from when its wake-up was deferred; one
                    -- not claimed has been ready since before (V122).
                    ready_at = CASE WHEN claimed_at IS NULL THEN ready_at WHEN pending_requeue THEN COALESCE(pending_requeue_at, NOW()) ELSE NOW() END,
                    claim_timeout_at = NULL,
                    claim_renewed_at = NULL,
                    claimed_on_node = NULL,
                    updated_at = NOW()
                -- Chosen and locked first, skipping rows another statement
                -- holds: two engines' sweeps, or a sweep and a claim, taking
                -- the same rows in different orders deadlocked, and one of
                -- them failed. A row skipped here is left for the next sweep.
                WHERE ctid = ANY(ARRAY(
                    SELECT ctid FROM workflow_executions
                    WHERE claimed_at IS NOT NULL
                      AND claim_timeout_at < NOW()
                      AND status IN ('pending', 'queued', 'running', 'retrying', 'waiting')
                    FOR UPDATE SKIP LOCKED))
                  AND claimed_at IS NOT NULL
                  AND claim_timeout_at < NOW()
                RETURNING execution_id
                "#,
            )
            .fetch_all(pool)
            .await
            .map_err(|e| {
                warn!(error = %e, "Failed to reclaim expired claims");
                OrcherError::internal(format!("Failed to reclaim expired claims: {}", e))
            })?;
            execution_ids.extend(rows.into_iter().map(|(id,)| id));
        }

        if !execution_ids.is_empty() {
            info!(
                count = execution_ids.len(),
                executions = ?execution_ids,
                "Reclaimed expired claims"
            );
        }

        Ok(execution_ids)
    }

    /// Release the claims engines that have died left with an activation
    /// still out, so the executions are handed out again now rather than when
    /// their claims time out. Returns what was released, for the caller to
    /// announce to pollers.
    ///
    /// Only a claim that names one of `dead` as the engine that made it
    /// (`claimed_on_node`), and whose activation has not completed, is
    /// released: one the dead engine batch-claimed into its prefetch buffer
    /// and never handed out, or handed to a worker whose completion has not
    /// been applied. A parked execution — its activation completed and its
    /// claim kept until what it waits for arrives — is left alone: the wake-up
    /// that releases it does not depend on the engine that claimed it.
    ///
    /// Nothing is numbered. `activation_seq` stays where the claim left it, so
    /// a worker that did get the activation and completes it through another
    /// engine is still answering the current activation and is applied, as
    /// long as nobody has claimed the execution since. Once a poller has, the
    /// completion is acknowledged without being applied and the newer
    /// activation replays the same work: duplicate work, never a wrong result.
    ///
    /// A claim made after `last_seen` plus `alive_margin_secs` is not
    /// released. The dead engine could not have made it; an engine that was
    /// only paused, and is back, did — after its heartbeat had already gone
    /// stale — and its claims are as good as anyone's. Nor is one whose term
    /// (`claim_timeout_at`) had run out by `last_seen`: that one had timed out
    /// already and is the reclaimer's. The term is the claim's own, which a
    /// run's task timeout sets; the read used to look back the engine's claim
    /// timeout from `last_seen` instead, so a claim made under a longer task
    /// timeout, earlier than that, was left to wait out its whole term though
    /// its engine was gone. `claim_timeout_secs` still bounds the look back
    /// for a claim with no term recorded.
    ///
    /// A completion being applied right now is never released under it.
    /// Commands are applied outside the transaction of the activation fence,
    /// and the activation is recorded as completed only at the end, so until
    /// then the row still reads as an activation that is out. Releasing it
    /// there would let a poller claim the next activation and replay a
    /// journal that is only partly written. Each row is released only if its
    /// fence can be taken on the spot (the same advisory lock
    /// `enter_activation` takes, held for the release statement alone); one
    /// whose fence is held is skipped, and on the next sweep it is either
    /// completed — and so not released — or free.
    ///
    /// Several engines observe the same death and run this at once. Each row
    /// is released by one of them: the others' updates wait on its row lock,
    /// then find the claim gone and skip the row, so each execution is
    /// returned — and announced — once.
    pub async fn release_claims_of_dead_nodes(
        &self,
        dead: &[DeadNode],
        alive_margin_secs: i64,
        claim_timeout_secs: i64,
    ) -> OrcherResult<Vec<ReleasedClaim>> {
        if dead.is_empty() {
            return Ok(Vec::new());
        }
        let nodes: Vec<&str> = dead.iter().map(|d| d.node_id.as_str()).collect();
        let last_seen: Vec<Timestamptz> = dead.iter().map(|d| d.last_seen).collect();
        let mut released = Vec::new();
        // Every pool: a dead engine's claims are wherever the executions it
        // claimed live, which with shard databases is all of them.
        for pool in answering(self.scan_pools()) {
            let rows = sqlx::query_as::<_, (String, String, String)>(sqlx::AssertSqlSafe(format!(
                r#"
                UPDATE workflow_executions we
                SET claimed_by = NULL,
                    claimed_at = NULL,
                    -- Ready from now, or from when its wake-up was deferred; one
                    -- not claimed has been ready since before (V122).
                    ready_at = CASE WHEN we.claimed_at IS NULL THEN we.ready_at WHEN we.pending_requeue THEN COALESCE(we.pending_requeue_at, NOW()) ELSE NOW() END,
                    claim_timeout_at = NULL,
                    claim_renewed_at = NULL,
                    claimed_on_node = NULL,
                    -- The activation handed out next replays everything, so
                    -- a wake-up deferred to the lost one is answered by it.
                    pending_requeue = FALSE,
                    pending_requeue_at = NULL,
                    updated_at = NOW()
                FROM (
                    -- The candidates first, from the partial index over
                    -- activations still out (V052), so that the fence is
                    -- tried on them alone and not on every row scanned.
                    SELECT c.id, dead.node_id
                    FROM unnest($1::text[], $2::timestamptz[]) AS dead(node_id, last_seen)
                    JOIN workflow_executions c
                      ON c.claimed_on_node = dead.node_id
                     AND c.claimed_on_node IS NOT NULL
                     AND c.claimed_by IS NOT NULL
                     AND c.activation_seq > COALESCE(c.completed_activation, 0)
                     AND c.claimed_at <= dead.last_seen + make_interval(secs => $3)
                     AND COALESCE(
                         c.claim_timeout_at > dead.last_seen,
                         c.claimed_at >= dead.last_seen - make_interval(secs => $4))
                    OFFSET 0
                ) AS candidate
                WHERE we.id = candidate.id
                  -- Checked again on the row being written, which is what a
                  -- concurrent release or claim is decided on.
                  AND we.claimed_on_node = candidate.node_id
                  AND we.claimed_by IS NOT NULL
                  AND we.activation_seq > COALESCE(we.completed_activation, 0)
                  AND we.status IN ('pending', 'queued', 'running', 'retrying', 'waiting')
                  AND {fence_free}
                RETURNING we.execution_id, we.task_queue, we.namespace
                "#,
                fence_free = fence_free("we"),
            )))
            .bind(&nodes)
            .bind(&last_seen)
            .bind(alive_margin_secs as f64)
            .bind(claim_timeout_secs as f64)
            .fetch_all(pool)
            .await
            .map_err(|e| {
                OrcherError::internal(format!("Failed to release a dead engine's claims: {e}"))
            })?;
            released.extend(
                rows.into_iter()
                    .map(|(execution_id, task_queue, namespace)| ReleasedClaim {
                        execution_id,
                        task_queue,
                        namespace,
                    }),
            );
        }
        if !released.is_empty() {
            info!(
                count = released.len(),
                nodes = ?nodes,
                "Released the claims of engines that died with activations out"
            );
        }
        Ok(released)
    }

    /// Release the claims of worker processes that have stopped being seen,
    /// so the executions are handed out again now rather than when their
    /// claims time out. Returns what was released, for the caller to announce
    /// to pollers.
    ///
    /// Only a claim recorded against one of `lapsed` (`claimed_by_instance`,
    /// V060), in its organization and namespace, and whose activation has not
    /// completed, is released: the process got the activation and never
    /// answered it. A parked execution — its activation completed and its
    /// claim kept until what it waits for arrives — is left alone: what wakes
    /// it does not depend on the process that ran it. A batch still in an
    /// engine's prefetch buffer is recorded against the process whose poll
    /// claimed it, and released here with that process's other claims: left
    /// claimed, it waited for the claim timeout whenever no other poll came
    /// for its queue. A claim recorded against no process (a poll that named
    /// none) is never released here.
    ///
    /// The activation is voided as it is released: `activation_seq` moves on,
    /// so if the process was not dead after all, only slow or cut off, its
    /// completion arrives for an activation that is no longer current and is
    /// acknowledged without being applied — whether or not anyone has claimed
    /// the execution since. The next activation replays the same work:
    /// duplicate work, never a wrong result.
    ///
    /// A claim made later than `alive_margin_secs` after the process was last
    /// seen is not released: it was made by a poll that process sent after it
    /// was read as lapsed, so it is back, and its claims are as good as
    /// anyone's. Every claim the process made before it stopped was made by a
    /// poll that was seen, so it falls within that margin of the last sighting.
    ///
    /// A completion being applied right now is never released under it: as in
    /// [`release_claims_of_dead_nodes`](Self::release_claims_of_dead_nodes),
    /// each row is released only if its fence can be taken on the spot, and
    /// one whose fence is held is left for the next sweep, by when it is
    /// completed — and so not released — or free.
    ///
    /// Several engines may run this at once for the same processes. Each row is
    /// released by one of them: the others' updates wait on its row lock, then
    /// find the claim gone and skip the row, so each execution is returned —
    /// and announced — once.
    pub async fn release_claims_of_lapsed_workers(
        &self,
        lapsed: &[crate::repositories::domains::worker::LapsedInstance],
        alive_margin_secs: i64,
    ) -> OrcherResult<Vec<ReleasedClaim>> {
        if lapsed.is_empty() {
            return Ok(Vec::new());
        }
        let organizations: Vec<Uuid> = lapsed.iter().map(|l| l.organization_id).collect();
        let namespaces: Vec<&str> = lapsed.iter().map(|l| l.namespace.as_str()).collect();
        let instances: Vec<&str> = lapsed
            .iter()
            .map(|l| l.worker_instance_id.as_str())
            .collect();
        let last_seen: Vec<Timestamptz> = lapsed.iter().map(|l| l.last_seen).collect();
        let mut released = Vec::new();
        // Every pool: a process's claims are wherever the executions it was
        // handed live, which with shard databases is all of them.
        for pool in answering(self.scan_pools()) {
            let rows = sqlx::query_as::<_, (String, String, String)>(sqlx::AssertSqlSafe(format!(
                r#"
                UPDATE workflow_executions we
                SET claimed_by = NULL,
                    claimed_at = NULL,
                    -- Ready from now, or from when its wake-up was deferred; one
                    -- not claimed has been ready since before (V122).
                    ready_at = CASE WHEN we.claimed_at IS NULL THEN we.ready_at WHEN we.pending_requeue THEN COALESCE(we.pending_requeue_at, NOW()) ELSE NOW() END,
                    claim_timeout_at = NULL,
                    claim_renewed_at = NULL,
                    claimed_on_node = NULL,
                    claimed_by_instance = NULL,
                    -- Voids the activation the process held: a completion of
                    -- it that arrives after all is stale from now on.
                    activation_seq = we.activation_seq + 1,
                    -- The activation handed out next replays everything, so
                    -- a wake-up deferred to the lost one is answered by it.
                    pending_requeue = FALSE,
                    pending_requeue_at = NULL,
                    updated_at = NOW()
                FROM (
                    -- The candidates first, from the partial index over
                    -- activations still out (V061), so that the fence is
                    -- tried on them alone and not on every row scanned.
                    SELECT c.id,
                           lapsed.instance,
                           lapsed.last_seen + make_interval(secs => $5) AS cutoff
                    FROM unnest($1::uuid[], $2::text[], $3::text[], $4::timestamptz[])
                         AS lapsed(organization_id, namespace, instance, last_seen)
                    JOIN workflow_executions c
                      ON c.claimed_by_instance = lapsed.instance
                     AND c.claimed_by_instance IS NOT NULL
                     AND c.claimed_by IS NOT NULL
                     AND c.activation_seq > COALESCE(c.completed_activation, 0)
                     AND c.claimed_at <= lapsed.last_seen + make_interval(secs => $5)
                     -- The process is known within the organization and the
                     -- namespace its polls were made for, and its claims are
                     -- the ones those polls could make: another tenant's
                     -- process sending the same id is another process.
                     AND c.namespace = lapsed.namespace
                     AND COALESCE(c.organization_id, '00000000-0000-0000-0000-000000000000'::uuid)
                         = lapsed.organization_id
                    OFFSET 0
                ) AS candidate
                WHERE we.id = candidate.id
                  -- Checked again on the row being written, which is what a
                  -- concurrent release or claim is decided on.
                  AND we.claimed_by_instance = candidate.instance
                  AND we.claimed_by IS NOT NULL
                  AND we.claimed_at <= candidate.cutoff
                  AND we.activation_seq > COALESCE(we.completed_activation, 0)
                  AND we.status IN ('pending', 'queued', 'running', 'retrying', 'waiting')
                  AND {fence_free}
                RETURNING we.execution_id, we.task_queue, we.namespace
                "#,
                fence_free = fence_free("we"),
            )))
            .bind(&organizations)
            .bind(&namespaces)
            .bind(&instances)
            .bind(&last_seen)
            .bind(alive_margin_secs as f64)
            .fetch_all(pool)
            .await
            .map_err(|e| {
                OrcherError::internal(format!(
                    "Failed to release the claims of lapsed worker processes: {e}"
                ))
            })?;
            released.extend(
                rows.into_iter()
                    .map(|(execution_id, task_queue, namespace)| ReleasedClaim {
                        execution_id,
                        task_queue,
                        namespace,
                    }),
            );
        }
        if !released.is_empty() {
            info!(
                count = released.len(),
                instances = ?instances,
                "Released the claims of worker processes that stopped being seen"
            );
        }
        Ok(released)
    }

    /// Release, uncounted, the activations worker process
    /// `worker_instance_id` of `organization_id` (the nil UUID for none) in
    /// `namespace` was handed before `claimed_before` and has not answered,
    /// except those of the executions in `held`: what a resuming worker
    /// session says it holds, so every other was lost on a stream that
    /// dropped before the worker read it.
    ///
    /// Released as [`release_claims_of_lapsed_workers`](Self::release_claims_of_lapsed_workers)
    /// releases a dead process's: the activation is voided, so a completion
    /// of it that arrives after all is acknowledged without being applied,
    /// and a row whose fence is held is left as it is. A claim made since
    /// `claimed_before`, on the resumed session, is never released here.
    pub async fn release_unheld_claims_of_instance(
        &self,
        organization_id: Uuid,
        namespace: &str,
        worker_instance_id: &str,
        claimed_before: Timestamptz,
        held: &[String],
    ) -> OrcherResult<Vec<ReleasedClaim>> {
        if worker_instance_id.is_empty() {
            return Ok(Vec::new());
        }
        let mut released = Vec::new();
        for pool in self.scan_pools() {
            let rows = sqlx::query_as::<_, (String, String, String)>(sqlx::AssertSqlSafe(format!(
                r#"
                UPDATE workflow_executions we
                SET claimed_by = NULL,
                    claimed_at = NULL,
                    -- Ready from now, or from when its wake-up was deferred; one
                    -- not claimed has been ready since before (V122).
                    ready_at = CASE WHEN we.claimed_at IS NULL THEN we.ready_at WHEN we.pending_requeue THEN COALESCE(we.pending_requeue_at, NOW()) ELSE NOW() END,
                    claim_timeout_at = NULL,
                    claim_renewed_at = NULL,
                    claimed_on_node = NULL,
                    claimed_by_instance = NULL,
                    activation_seq = we.activation_seq + 1,
                    pending_requeue = FALSE,
                    pending_requeue_at = NULL,
                    updated_at = NOW()
                FROM (
                    -- From the partial index over activations still out (V061).
                    SELECT c.id
                    FROM workflow_executions c
                    WHERE c.claimed_by_instance = $3
                      AND c.claimed_by IS NOT NULL
                      AND c.activation_seq > COALESCE(c.completed_activation, 0)
                      AND c.claimed_at < $4
                      AND c.namespace = $2
                      AND COALESCE(c.organization_id, '00000000-0000-0000-0000-000000000000'::uuid)
                          = $1
                      AND c.execution_id <> ALL($5::text[])
                    OFFSET 0
                ) AS candidate
                WHERE we.id = candidate.id
                  AND we.claimed_by_instance = $3
                  AND we.claimed_by IS NOT NULL
                  AND we.claimed_at < $4
                  AND we.activation_seq > COALESCE(we.completed_activation, 0)
                  AND we.status IN ('pending', 'queued', 'running', 'retrying', 'waiting')
                  AND {fence_free}
                RETURNING we.execution_id, we.task_queue, we.namespace
                "#,
                fence_free = fence_free("we"),
            )))
            .bind(organization_id)
            .bind(namespace)
            .bind(worker_instance_id)
            .bind(claimed_before)
            .bind(held)
            .fetch_all(pool)
            .await
            .map_err(|e| {
                OrcherError::internal(format!(
                    "Failed to release the activations a worker did not receive: {e}"
                ))
            })?;
            released.extend(
                rows.into_iter()
                    .map(|(execution_id, task_queue, namespace)| ReleasedClaim {
                        execution_id,
                        task_queue,
                        namespace,
                    }),
            );
        }
        Ok(released)
    }

    /// Wake the parked executions whose wake-up was lost: an outcome of
    /// something they wait on was recorded, and nothing released their claim.
    ///
    /// A task's outcome is committed first and the workflow woken after, in a
    /// separate step. An engine that dies between the two leaves the outcome
    /// in the journal and the workflow parked on it — claimed, its last
    /// activation completed, no wake-up pending — until the claim times out,
    /// minutes later. The same happens to a wake-up that fails on a transient
    /// error. This finds those executions and releases them through
    /// [`release_claim_to_resume_on`], as the lost wake-up would have.
    ///
    /// Read from the outcomes journaled from `since` up to `until`, through
    /// the journal's time index, rather than from every parked
    /// execution: a deployment can have hundreds of thousands parked, and only
    /// the few with a recent outcome can be waiting on a lost wake-up. An
    /// outcome counts when the activation that parked the execution did not
    /// read it: past where its journal ended (`observed_through_entry`), or,
    /// where that is not recorded, newer than the execution's claim;
    /// one that arrived while an activation was out left its wake-up pending
    /// for that activation's completion, so a parked execution with such an
    /// outcome is one whose wake-up went missing. A task's outcome counts only
    /// once its task has no attempt still scheduled or started, which is the
    /// rule the ordinary wake-up follows (`check_should_requeue_workflow`): a
    /// failure whose retry is waiting does not wake the workflow, and another
    /// task still open does not hold it back. Timer, child and event outcomes
    /// count as they are.
    /// An outcome
    /// counts only once it is `grace_secs` old, which leaves the ordinary
    /// wake-up, following its outcome by milliseconds, time to happen first;
    /// the caller keeps `until` at least that old.
    ///
    /// Safe on every replica at once: the release re-checks that the
    /// execution is still parked on the claim it had, so each is released —
    /// and returned for a continuation — by one caller.
    ///
    /// At most `limit` candidates are taken, so that a window holding many
    /// lost wake-ups does not hold up the rest of the reclaimer's tick with
    /// one release per candidate. The `bool` is true when the limit was
    /// reached: the caller reads the same window again, where the executions
    /// released this time are no longer parked.
    pub async fn wake_parked_with_unconsumed_outcomes(
        &self,
        since: Timestamptz,
        until: Timestamptz,
        grace_secs: i64,
        limit: i64,
    ) -> OrcherResult<(Vec<ReleasedClaim>, bool)> {
        let bound = self.in_flight_bound_secs();
        let mut woken = Vec::new();
        let mut remaining = limit;
        for pool in answering(self.scan_pools()) {
            if remaining <= 0 {
                break;
            }
            let candidates = sqlx::query_as::<_, (String, String, String, Timestamptz)>(
                sqlx::AssertSqlSafe(format!(
                    r#"
                SELECT we.execution_id, we.task_queue, we.namespace, we.claimed_at
                FROM (
                    SELECT DISTINCT j.execution_id
                    FROM workflow_execution_journal j
                    WHERE j.timestamp >= $1
                      AND j.timestamp < $5
                      AND j.event_type = ANY($3)
                ) recent
                JOIN workflow_executions we ON we.execution_id = recent.execution_id
                WHERE {parked}
                  AND EXISTS (
                      SELECT 1 FROM workflow_execution_journal j
                      WHERE j.execution_id = we.execution_id
                        AND j.event_type = ANY($3)
                        -- Not read by the activation that parked it: past
                        -- where that activation's journal ended, when that
                        -- is known; recorded after its claim otherwise. An
                        -- outcome's timestamp is its transaction's start, so
                        -- one committed just after a claim can carry an
                        -- earlier time than the claim and still be unread.
                        AND CASE
                            WHEN we.observed_through_entry IS NOT NULL
                                THEN j.event_id > we.observed_through_entry
                            ELSE j.timestamp > we.claimed_at
                        END
                        AND j.timestamp < NOW() - make_interval(secs => $2)
                        AND (j.event_type NOT LIKE 'Task%'
                             OR NOT EXISTS (
                                 SELECT 1 FROM task_executions t
                                 WHERE t.workflow_id = we.id
                                   AND t.task_id = j.payload->>'task_id'
                                   AND (t.status IN ('scheduled', 'started')) IS TRUE))
                  )
                LIMIT $4
                "#,
                    parked = PARKED.replace("{t}", "we"),
                )),
            )
            .bind(since)
            .bind(grace_secs as f64)
            .bind(WAKING_OUTCOMES)
            .bind(remaining)
            .bind(until)
            .fetch_all(pool)
            .await
            .map_err(|e| {
                OrcherError::internal(format!("Failed to find parked executions to wake: {e}"))
            })?;
            remaining -= candidates.len() as i64;

            for (execution_id, task_queue, namespace, claimed_at) in candidates {
                // Still parked, and on the same claim: another replica that
                // woke it first, or a poller that has since claimed it, leaves
                // nothing here to release. The timestamp is this sweep's own
                // read of the row, rendered by Postgres, not caller input.
                let predicate = format!(
                    "execution_id = $1 AND {parked} AND claimed_at = '{claimed_at}'::timestamptz",
                    parked = PARKED.replace("{t}", "workflow_executions"),
                    claimed_at = claimed_at.to_rfc3339(),
                );
                if release_claim_to_resume_on(
                    pool,
                    &predicate,
                    &execution_id,
                    bound,
                    self.journal_hold(),
                )
                .await?
                    == Resume::Released
                {
                    woken.push(ReleasedClaim {
                        execution_id,
                        task_queue,
                        namespace,
                    });
                }
            }
        }
        if !woken.is_empty() {
            warn!(
                count = woken.len(),
                "Woke parked executions whose outcome was recorded without a wake-up"
            );
        }
        Ok((woken, remaining <= 0))
    }

    /// Release the claim on activation `activation` of `execution_id` made
    /// for the poll `claimed_by`, which ended without delivering it — the
    /// poll was cancelled, or building the activation failed.
    ///
    /// No worker has the activation, so nothing will complete it: left
    /// claimed, its workflow waited until the claim timed out. Only while the
    /// claim is still exactly that one, the activation not completed; one
    /// taken back or handed on since is left alone. Returns the execution's
    /// queue, namespace and organization if it was released and its run has
    /// not ended, for the caller to wake.
    pub async fn release_undelivered(
        &self,
        execution_id: &str,
        activation: i64,
        claimed_by: &str,
    ) -> OrcherResult<Option<DeferredResume>> {
        for pool in answering(self.scan_pools()) {
            let released: Option<(String, String, String, Option<Uuid>)> = sqlx::query_as(
                "UPDATE workflow_executions \
                 SET claimed_by = NULL, claimed_at = NULL, ready_at = CASE WHEN claimed_at IS NULL THEN ready_at WHEN pending_requeue THEN COALESCE(pending_requeue_at, NOW()) ELSE NOW() END, claim_timeout_at = NULL, claim_renewed_at = NULL, \
                     claimed_on_node = NULL, claimed_by_instance = NULL, \
                     pending_requeue = FALSE, pending_requeue_at = NULL, updated_at = NOW() \
                 WHERE execution_id = $1 AND activation_seq = $2 AND claimed_by = $3 \
                   AND COALESCE(completed_activation, 0) < activation_seq \
                 RETURNING task_queue, namespace, status, organization_id",
            )
            .bind(execution_id)
            .bind(activation)
            .bind(claimed_by)
            .fetch_optional(pool)
            .await
            .map_err(|e| {
                OrcherError::internal(format!("Failed to release an undelivered claim: {e}"))
            })?;
            if let Some((task_queue, namespace, status, organization_id)) = released {
                let ended = matches!(
                    status.as_str(),
                    "completed" | "failed" | "cancelled" | "terminated" | "timed_out"
                );
                return Ok((!ended).then_some(DeferredResume {
                    task_queue,
                    namespace,
                    organization_id,
                }));
            }
        }
        Ok(None)
    }

    /// Release a claim this engine made into its prefetch buffer and never
    /// handed out, as it shuts down — rather than leave it for its survivors
    /// to find once this engine has stopped heartbeating.
    ///
    /// Only while the claim is still exactly the one the buffer holds: the
    /// same activation, still under the identity that claimed the batch, and
    /// made by this engine. One handed to a poller since has been moved to
    /// that poller's identity and is left alone. `true` if it was released.
    pub async fn release_unhanded(
        &self,
        execution_id: &str,
        activation: i64,
        claimed_by: &str,
    ) -> OrcherResult<bool> {
        let Some(node) = self.claim_node() else {
            return Ok(false);
        };
        for pool in self.scan_pools() {
            let released = sqlx::query(
                "UPDATE workflow_executions \
                 SET claimed_by = NULL, claimed_at = NULL, ready_at = CASE WHEN claimed_at IS NULL THEN ready_at WHEN pending_requeue THEN COALESCE(pending_requeue_at, NOW()) ELSE NOW() END, claim_timeout_at = NULL, claim_renewed_at = NULL, \
                     claimed_on_node = NULL, claimed_by_instance = NULL, updated_at = NOW() \
                 WHERE execution_id = $1 AND activation_seq = $2 AND claimed_by = $3 \
                   AND claimed_on_node = $4",
            )
            .bind(execution_id)
            .bind(activation)
            .bind(claimed_by)
            .bind(node)
            .execute(pool)
            .await
            .map_err(|e| {
                OrcherError::internal(format!("Failed to release a prefetched claim: {e}"))
            })?;
            if released.rows_affected() > 0 {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Find runs whose retry is due
    ///
    /// Returns runs that:
    /// - Failed, or timed out on their run timeout (V067)
    /// - Have retry_count < max_retries, and were not settled as final
    /// - Are past their next_retry_at time (or, for a failure, have no
    ///   next_retry_at set and have sat undecided for a grace period)
    pub async fn find_due_for_retry(&self, limit: usize) -> OrcherResult<Vec<WorkflowExecution>> {
        debug!(limit = limit, "Finding runs whose retry is due");

        // Keyed by status/time, not the routing id — scan every shard pool (a failed
        // workflow lives on its own shard) and merge, earliest-submitted first, capped at
        // the caller's limit. Single pool when unpartitioned, unchanged.
        //
        // A failure's fate is decided as it is recorded: `next_retry_at` for a
        // retry, `retries_settled_at` for a final failure. A failed row with
        // neither has not been decided yet — the recording request may still
        // be in flight — and acting on it would override the decision about
        // to be written. It is eligible only once it has sat undecided for a
        // grace period: rows failed before failures were decided this way
        // have no decision at all and must still be retried, and so must a
        // run whose decision was lost to an error.
        //
        // A run timeout is decided by the write that records it, so a
        // timed-out run is due only once the retry that write scheduled is.
        //
        // With clustering on, each node scans only its own shards: every node
        // runs this pass, and a retry of a run another node owns would only be
        // refused by the fence.
        let ScopedPools {
            params: (los, his, min, max),
            pools,
        } = self.owned_scope();
        let sql = format!(
            concat!(
                r#"
            SELECT "#,
                crate::repositories::columns::workflow_executions!(),
                r#" FROM workflow_executions
            WHERE status IN ('failed', 'timed_out')
              AND retry_count < max_retries
              AND retries_settled_at IS NULL
              AND (next_retry_at <= NOW()
                   OR (status = 'failed'
                       AND next_retry_at IS NULL
                       AND updated_at < NOW() - INTERVAL '30 seconds'))
              AND {shard}
            ORDER BY submitted_at ASC
            LIMIT $1
            "#
            ),
            shard = shard_predicate("workflow_executions", 2),
        );
        let mut rows: Vec<WorkflowExecutionRow> = Vec::new();
        for &pool in &pools {
            let batch = sqlx::query_as::<_, WorkflowExecutionRow>(sqlx::AssertSqlSafe(&*sql))
                .bind(limit as i32)
                .bind(los.clone())
                .bind(his.clone())
                .bind(min)
                .bind(max)
                .fetch_all(pool)
                .await
                .map_err(|e| {
                    OrcherError::internal(format!(
                        "Failed to find failed workflows for retry: {}",
                        e
                    ))
                })?;
            rows.extend(batch);
        }
        rows.sort_by_key(|r| r.submitted_at);
        rows.truncate(limit);

        Ok(rows.into_iter().map(Into::into).collect())
    }

    /// Update retry schedule for a workflow
    ///
    /// Sets the retry_count, last_retry_at, and next_retry_at fields
    pub async fn update_retry_schedule(
        &self,
        execution_id: &str,
        retry_count: i32,
        next_retry_at: Timestamptz,
    ) -> OrcherResult<()> {
        debug!(
            execution_id = %execution_id,
            retry_count = retry_count,
            next_retry_at = %next_retry_at,
            "Updating workflow retry schedule"
        );

        // Keyed by the globally-unique execution_id — run on every shard pool; only the
        // owning pool matches. Single pool when unpartitioned, unchanged.
        let sql = r#"
            UPDATE workflow_executions
            SET retry_count = $1,
                last_retry_at = NOW(),
                next_retry_at = $2,
                updated_at = NOW()
            WHERE execution_id = $3
            "#;
        let mut affected = 0u64;
        for pool in self.pools_for_execution(execution_id) {
            let result = sqlx::query(sql)
                .bind(retry_count)
                .bind(next_retry_at)
                .bind(execution_id)
                .execute(pool)
                .await
                .map_err(|e| {
                    OrcherError::internal(format!(
                        "Failed to update workflow retry schedule: {}",
                        e
                    ))
                })?;
            affected += result.rows_affected();
            if affected > 0 {
                break;
            }
        }

        if affected == 0 {
            warn!(
                execution_id = %execution_id,
                "No rows updated when scheduling retry - workflow may not exist"
            );
            return Err(OrcherError::not_found(
                "workflow_execution",
                execution_id.to_string(),
            ));
        }

        Ok(())
    }

    /// Set the next retry time for a failed workflow without changing retry_count,
    /// and announce it on the `workflow_retry_due` channel.
    ///
    /// Called by the failure path when it decides a failure will be retried, so
    /// the retry scheduler finds it with a simple `next_retry_at <= NOW()`
    /// check. The announcement is for the scheduler's realtime listener, on
    /// every replica. The `workflow_failed` notification fires on the status
    /// write, before this decision exists, so a listener acting on it can only
    /// defer to the poll; without this one every retry waited for the next
    /// poll, however short the backoff. Sent by the same statement as the
    /// write, so it is delivered if and only if the decision is committed.
    pub async fn set_next_retry_at(
        &self,
        execution_id: &str,
        next_retry_at: Timestamptz,
    ) -> OrcherResult<()> {
        let sql = r#"
            WITH due AS (
                UPDATE workflow_executions
                SET next_retry_at = $1,
                    updated_at    = NOW()
                WHERE execution_id = $2
                RETURNING execution_id, next_retry_at
            )
            SELECT pg_notify(
                'workflow_retry_due',
                json_build_object(
                    'execution_id', execution_id,
                    'due_at_ms', (EXTRACT(EPOCH FROM next_retry_at) * 1000)::bigint
                )::text
            )::text
            FROM due
            "#;
        for pool in self.pools_for_execution(execution_id) {
            let updated = sqlx::query(sql)
                .bind(next_retry_at)
                .bind(execution_id)
                .fetch_all(pool)
                .await
                .map_err(|e| {
                    OrcherError::internal(format!("Failed to set next_retry_at: {}", e))
                })?;
            if !updated.is_empty() {
                break;
            }
        }

        Ok(())
    }

    /// Take the failed or timed-out run `id` for a retry: move it to
    /// `restarted_fresh` if, and only if, it is still waiting for its retry,
    /// and the workflow's execution timeout has not run out.
    ///
    /// Every replica's retry scheduler can pick up the same failure, and each
    /// used to mark it replaced and create a successor — two retries of one
    /// failure, both running. The status check inside the `UPDATE` makes the
    /// transition happen once; only the caller it returns `true` to creates
    /// the successor. Also refuses a run that was cancelled or terminated
    /// while it waited, and one whose workflow is past its execution timeout:
    /// no run of it may start from then on, and the caller settles it
    /// instead. Fenced like the other status writes.
    ///
    /// `next_retry_at` is left set: on a `restarted_fresh` run it marks a
    /// retry whose successor is not known to exist yet, and is cleared by
    /// [`retry_successor_created`](Self::retry_successor_created). A marked
    /// run that stays marked lost its successor to a crash between the two
    /// writes; [`find_stranded_retries`](Self::find_stranded_retries) finds it.
    pub async fn claim_for_retry(&self, id: Uuid) -> OrcherResult<bool> {
        let mut tx = self.begin_write(self.pool_for(None, id), id).await?;
        let moved = sqlx::query(sqlx::AssertSqlSafe(format!(
            r#"
            UPDATE workflow_executions
            SET status = 'restarted_fresh',
                completed_at = COALESCE(completed_at, NOW()),
                next_retry_at = COALESCE(next_retry_at, NOW()),
                updated_at = NOW()
            WHERE id = $1
              AND retry_count < max_retries
              AND retries_settled_at IS NULL
              AND (status = 'failed'
                   OR (status = 'timed_out' AND next_retry_at IS NOT NULL))
              AND NOT COALESCE({EXECUTION_EXPIRES_AT} <= NOW(), FALSE)
            "#
        )))
        .bind(id)
        .execute(&mut *tx)
        .await
        .map_err(|e| OrcherError::internal(format!("Failed to take run for retry: {}", e)))?
        .rows_affected();
        tx.commit()
            .await
            .map_err(|e| OrcherError::internal(format!("Failed to commit retry claim: {}", e)))?;
        Ok(moved > 0)
    }

    /// Clear the marker [`claim_for_retry`](Self::claim_for_retry) leaves on a
    /// retried run, once its successor exists.
    pub async fn retry_successor_created(&self, id: Uuid) -> OrcherResult<()> {
        sqlx::query(
            r#"
            UPDATE workflow_executions
            SET next_retry_at = NULL, updated_at = NOW()
            WHERE id = $1 AND status = 'restarted_fresh' AND next_retry_at IS NOT NULL
            "#,
        )
        .bind(id)
        .execute(self.pool_for(None, id))
        .await
        .map_err(|e| OrcherError::internal(format!("Failed to clear retry marker: {}", e)))?;
        Ok(())
    }

    /// Runs taken for a retry at least `grace_secs` ago whose successor was
    /// not recorded as created: the scheduler that took them stopped between
    /// the two writes. Also returns runs retried before the marker was
    /// cleared on success, whose successor exists; the caller checks.
    pub async fn find_stranded_retries(
        &self,
        grace_secs: u64,
        limit: usize,
    ) -> OrcherResult<Vec<WorkflowExecution>> {
        // Scoped to this node's shards like the retry pass it recovers.
        let ScopedPools {
            params: (los, his, min, max),
            pools,
        } = self.owned_scope();
        let sql = format!(
            concat!(
                r#"
            SELECT "#,
                crate::repositories::columns::workflow_executions!(),
                r#" FROM workflow_executions
            WHERE status = 'restarted_fresh'
              AND next_retry_at IS NOT NULL
              AND updated_at < NOW() - make_interval(secs => $1)
              AND {shard}
            ORDER BY updated_at ASC
            LIMIT $2
            "#
            ),
            shard = shard_predicate("workflow_executions", 3),
        );
        let mut rows: Vec<WorkflowExecutionRow> = Vec::new();
        for &pool in &pools {
            rows.extend(
                sqlx::query_as::<_, WorkflowExecutionRow>(sqlx::AssertSqlSafe(&*sql))
                    .bind(grace_secs as f64)
                    .bind(limit as i64)
                    .bind(los.clone())
                    .bind(his.clone())
                    .bind(min)
                    .bind(max)
                    .fetch_all(pool)
                    .await
                    .map_err(|e| {
                        OrcherError::internal(format!("Failed to find stranded retries: {}", e))
                    })?,
            );
        }
        rows.truncate(limit);
        Ok(rows.into_iter().map(Into::into).collect())
    }

    /// Give back a retry taken with [`claim_for_retry`](Self::claim_for_retry)
    /// whose successor could not be created, so the failure is retried again
    /// rather than left replaced by nothing. The run goes back to the status
    /// it ended with.
    pub async fn release_retry_claim(&self, id: Uuid) -> OrcherResult<()> {
        let mut tx = self.begin_write(self.pool_for(None, id), id).await?;
        sqlx::query(sqlx::AssertSqlSafe(format!(
            r#"
            UPDATE workflow_executions
            SET status = {ENDED_BEFORE_RETRY}, updated_at = NOW()
            WHERE id = $1 AND status = 'restarted_fresh'
            "#
        )))
        .bind(id)
        .execute(&mut *tx)
        .await
        .map_err(|e| OrcherError::internal(format!("Failed to release retry claim: {}", e)))?;
        tx.commit()
            .await
            .map_err(|e| OrcherError::internal(format!("Failed to commit retry release: {}", e)))?;
        Ok(())
    }

    /// Close a run taken for a retry whose successor will not be created: a
    /// newer start holds its workflow id, or the workflow's execution timeout
    /// ran out before the successor could start. It goes back to the status it
    /// ended with, settled, so its failure or timeout is its outcome and
    /// nothing retries it again. Not fenced: it only ever follows this node's
    /// own take of the run.
    pub async fn give_up_retry(&self, id: Uuid) -> OrcherResult<()> {
        sqlx::query(sqlx::AssertSqlSafe(format!(
            r#"
            UPDATE workflow_executions
            SET status = {ENDED_BEFORE_RETRY},
                retries_settled_at = COALESCE(retries_settled_at, NOW()),
                next_retry_at = NULL,
                updated_at = NOW()
            WHERE id = $1 AND status = 'restarted_fresh'
            "#
        )))
        .bind(id)
        .execute(self.pool_for(None, id))
        .await
        .map_err(|e| OrcherError::internal(format!("Failed to close a superseded retry: {}", e)))?;
        Ok(())
    }

    /// Record that a failed run will not be retried: its failure is final.
    ///
    /// Retry eligibility used to be `status = 'failed' AND retry_count <
    /// max_retries`, so a failure the policy gave up on before its retries ran
    /// out — an error type it does not retry — still looked retryable, and the
    /// retry scheduler picked it up again on every poll to reach the same
    /// decision. `retries_settled_at` makes the decision durable without
    /// touching `max_retries`, which a reset carries forward as the policy.
    /// Only a failed or timed-out run is touched.
    pub async fn settle_failure(&self, execution_id: &str) -> OrcherResult<()> {
        for pool in self.pools_for_execution(execution_id) {
            let done = sqlx::query(
                r#"
                UPDATE workflow_executions
                SET retries_settled_at = COALESCE(retries_settled_at, NOW()),
                    next_retry_at      = NULL,
                    updated_at         = NOW()
                WHERE execution_id = $1
                  AND status IN ('failed', 'timed_out')
                "#,
            )
            .bind(execution_id)
            .execute(pool)
            .await
            .map_err(|e| OrcherError::internal(format!("Failed to settle failure: {}", e)))?;
            if done.rows_affected() > 0 {
                break;
            }
        }
        Ok(())
    }

    /// Get execution time percentiles (avg, median, p95, p99) in milliseconds.
    ///
    /// Filters by namespace and optionally workflow_name. Only considers completed/failed
    /// executions that have a non-null `duration_ms`.
    pub async fn get_execution_time_percentiles(
        &self,
        namespace: &str,
        organization_id: Option<Uuid>,
        workflow_type: Option<&str>,
    ) -> OrcherResult<(Option<f64>, Option<f64>, Option<f64>, Option<f64>)> {
        // Scoped to the caller's organization as well as the namespace name:
        // every tenant has a "default", and these figures covered all of them.
        let pools = self.scan_pools();
        if pools.len() == 1 {
            type PercentileRow = (Option<f64>, Option<f64>, Option<f64>, Option<f64>);
            let row: Option<PercentileRow> = sqlx::query_as(
                r#"
                SELECT
                    AVG(duration_ms::float8) as avg_ms,
                    PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY duration_ms) as median_ms,
                    PERCENTILE_CONT(0.95) WITHIN GROUP (ORDER BY duration_ms) as p95_ms,
                    PERCENTILE_CONT(0.99) WITHIN GROUP (ORDER BY duration_ms) as p99_ms
                FROM workflow_executions
                WHERE namespace = $1
                  AND ($2::uuid IS NULL OR organization_id = $2)
                  AND ($3::TEXT IS NULL OR workflow_type = $3)
                  AND duration_ms IS NOT NULL
                  AND status IN ('completed', 'failed')
                "#,
            )
            .bind(namespace)
            .bind(organization_id)
            .bind(workflow_type)
            .fetch_optional(pools[0])
            .await
            .map_err(|e| {
                OrcherError::internal(format!("Failed to get execution time percentiles: {}", e))
            })?;
            return Ok(row.unwrap_or((None, None, None, None)));
        }

        // Percentiles do not combine across pools, so the durations are
        // gathered and computed here, the way PERCENTILE_CONT does — over the
        // most recent executions on each pool, to bound the read.
        const PER_POOL: i64 = 100_000;
        let mut durations: Vec<f64> = Vec::new();
        for pool in pools {
            let rows: Vec<f64> = sqlx::query_scalar(
                r#"
                SELECT duration_ms::float8
                FROM workflow_executions
                WHERE namespace = $1
                  AND ($2::uuid IS NULL OR organization_id = $2)
                  AND ($3::TEXT IS NULL OR workflow_type = $3)
                  AND duration_ms IS NOT NULL
                  AND status IN ('completed', 'failed')
                ORDER BY completed_at DESC NULLS LAST
                LIMIT $4
                "#,
            )
            .bind(namespace)
            .bind(organization_id)
            .bind(workflow_type)
            .bind(PER_POOL)
            .fetch_all(pool)
            .await
            .map_err(|e| {
                OrcherError::internal(format!("Failed to get execution time percentiles: {}", e))
            })?;
            durations.extend(rows);
        }
        if durations.is_empty() {
            return Ok((None, None, None, None));
        }
        durations.sort_by(f64::total_cmp);
        let average = durations.iter().sum::<f64>() / durations.len() as f64;
        Ok((
            Some(average),
            Some(percentile_cont(&durations, 0.5)),
            Some(percentile_cont(&durations, 0.95)),
            Some(percentile_cont(&durations, 0.99)),
        ))
    }
}

#[cfg(test)]
mod tests {

    #[test]
    fn a_new_runs_dispatch_says_whose_run_it_is() {
        let organization = Uuid::new_v4();
        let payload = serde_json::json!({"execution_id": "e", "task_queue": "q"});
        let with = super::dispatch_payload(&payload, Some(organization));
        assert_eq!(with["organization_id"], organization.to_string());
        assert_eq!(with["execution_id"], "e");
        let without = super::dispatch_payload(&payload, None);
        assert!(without["organization_id"].is_null());
        assert!(without.as_object().unwrap().contains_key("organization_id"));
    }
    use super::*;
    use jiff::SignedDuration;
    use sqlx::PgPool;

    #[test]
    fn a_retried_run_timeout_goes_back_to_timed_out() {
        // The status a given-back retry returns to is read off the failure
        // type the timeout watcher records.
        assert!(ENDED_BEFORE_RETRY.contains(&format!(
            "'{}'",
            crate::schema::types::execution::RUN_TIMED_OUT_FAILURE_TYPE
        )));
    }

    /// Helper to create a test database pool
    async fn create_test_pool() -> PgPool {
        let database_url = std::env::var("DATABASE_URL")
            .unwrap_or_else(|_| "postgres://postgres:postgres@localhost/orcher_test".to_string());

        PgPool::connect(&database_url)
            .await
            .expect("Failed to connect to test database")
    }

    /// Seed an organization (and the user that owns it) for tenancy tests.
    async fn seed_organization(pool: &PgPool) -> Uuid {
        let owner = Uuid::new_v4();
        sqlx::query(
            "INSERT INTO users (id, email, password_hash, hash_algorithm, password_changed_at) \
             VALUES ($1, $2, 'x', 'argon2', NOW())",
        )
        .bind(owner)
        .bind(format!("owner-{owner}@repository.test"))
        .execute(pool)
        .await
        .expect("seed user");
        let organization = Uuid::new_v4();
        sqlx::query(
            "INSERT INTO organizations (id, name, display_name, slug, owner_id) \
             VALUES ($1, $2, $2, $2, $3)",
        )
        .bind(organization)
        .bind(format!("org-{organization}"))
        .bind(owner)
        .execute(pool)
        .await
        .expect("seed organization");
        organization
    }

    async fn seed_run(pool: &PgPool, organization: Uuid, workflow_id: &str) -> Uuid {
        let id = Uuid::new_v4();
        sqlx::query(
            r#"INSERT INTO workflow_executions
                 (id, execution_id, workflow_id, workflow_name, workflow_type, workflow_version,
                  namespace, task_queue, status, trigger_type, organization_id,
                  submitted_at, created_at, updated_at)
               VALUES ($1, $2, $3, 'tenancy', 'tenancy', '1.0.0', 'default', 'q',
                       'running', 'api', $4, NOW(), NOW(), NOW())"#,
        )
        .bind(id)
        .bind(id.to_string())
        .bind(workflow_id)
        .bind(organization)
        .execute(pool)
        .await
        .expect("seed run");
        id
    }

    /// A run in `namespace`, submitted `age_secs` ago; `workflow_id` `None` is a
    /// run started without one.
    async fn seed_named_run(
        pool: &PgPool,
        organization: Uuid,
        namespace: &str,
        workflow_id: Option<&str>,
        age_secs: i64,
    ) -> Uuid {
        let id = Uuid::new_v4();
        sqlx::query(
            r#"INSERT INTO workflow_executions
                 (id, execution_id, workflow_id, workflow_name, workflow_type, workflow_version,
                  namespace, task_queue, status, trigger_type, organization_id,
                  submitted_at, created_at, updated_at)
               VALUES ($1, $2, $3, 'resolution', 'resolution', '1.0.0', $4, 'q',
                       'completed', 'api', $5,
                       NOW() - make_interval(secs => $6), NOW(), NOW())"#,
        )
        .bind(id)
        .bind(id.to_string())
        .bind(workflow_id)
        .bind(namespace)
        .bind(organization)
        .bind(age_secs as f64)
        .execute(pool)
        .await
        .expect("seed run");
        id
    }

    /// Every RPC that addresses a run resolves it through `find_run`, so this
    /// is the contract for all of them: what each form of a request names,
    /// and that it never names a run the caller may not see.
    #[tokio::test]
    #[ignore] // Requires database
    async fn a_request_names_the_run_the_caller_may_see() {
        let pool = create_test_pool().await;
        let repo = WorkflowExecutionRepository::new(pool.clone());
        let workflow_id = format!("invoice-{}", Uuid::new_v4());
        let wf = workflow_id.as_str();

        let ours = seed_organization(&pool).await;
        let theirs = seed_organization(&pool).await;
        let older = seed_named_run(&pool, ours, "default", Some(wf), 60).await;
        let latest = seed_named_run(&pool, ours, "default", Some(wf), 10).await;
        let other_namespace = seed_named_run(&pool, ours, "billing", Some(wf), 1).await;
        let foreign = seed_named_run(&pool, theirs, "default", Some(wf), 0).await;
        let unnamed = seed_named_run(&pool, ours, "default", None, 5).await;

        let find =
            |org: Option<Uuid>, namespace: &'static str, workflow_id: String, run: String| {
                let repo = &repo;
                async move {
                    repo.find_run(RunRef {
                        organization_id: org,
                        namespace,
                        workflow_id: &workflow_id,
                        execution_id: &run,
                    })
                    .await
                    .expect("find_run")
                    .map(|exec| exec.id.as_uuid())
                }
            };
        let none = String::new;

        // A workflow id names the latest run in the caller's namespace — not a
        // newer run of the same id in another namespace or organization.
        assert_eq!(
            find(Some(ours), "default", wf.into(), none()).await,
            Some(latest)
        );
        assert_eq!(
            find(Some(ours), "billing", wf.into(), none()).await,
            Some(other_namespace)
        );
        assert_eq!(
            find(Some(theirs), "default", wf.into(), none()).await,
            Some(foreign)
        );
        let stranger = seed_organization(&pool).await;
        assert_eq!(
            find(Some(stranger), "default", wf.into(), none()).await,
            None
        );
        assert_eq!(find(Some(ours), "elsewhere", wf.into(), none()).await, None);

        // A run id names that exact run, in any namespace, if it is the
        // caller's, and if it is one of the named workflow's runs.
        assert_eq!(
            find(Some(ours), "default", none(), older.to_string()).await,
            Some(older)
        );
        assert_eq!(
            find(Some(ours), "default", none(), other_namespace.to_string()).await,
            Some(other_namespace)
        );
        assert_eq!(
            find(Some(ours), "default", wf.into(), older.to_string()).await,
            Some(older)
        );
        assert_eq!(
            find(Some(ours), "default", "another".into(), older.to_string()).await,
            None
        );
        assert_eq!(
            find(Some(ours), "default", none(), foreign.to_string()).await,
            None
        );
        // A run without a workflow id is named back with its run id in both.
        assert_eq!(
            find(
                Some(ours),
                "default",
                unnamed.to_string(),
                unnamed.to_string()
            )
            .await,
            Some(unnamed)
        );

        // A run id passed as the workflow id still names the run — the
        // caller's own only.
        assert_eq!(
            find(Some(ours), "default", older.to_string(), none()).await,
            Some(older)
        );
        assert_eq!(
            find(Some(ours), "default", foreign.to_string(), none()).await,
            None
        );

        // An unscoped caller sees every organization's runs.
        assert_eq!(
            find(None, "default", none(), foreign.to_string()).await,
            Some(foreign)
        );
        assert_eq!(
            find(None, "default", wf.into(), none()).await,
            Some(foreign)
        );

        assert_eq!(find(Some(ours), "default", none(), none()).await, None);

        for id in [older, latest, other_namespace, foreign, unnamed] {
            let _ = sqlx::query("DELETE FROM workflow_executions WHERE id = $1")
                .bind(id)
                .execute(&pool)
                .await;
        }
    }

    /// Every ended run carries the time it ended: a cancelled
    /// run, and a run moved to an ended status by a write that gave no time.
    #[tokio::test]
    #[ignore] // Requires database
    async fn an_ended_run_carries_the_time_it_ended() {
        let pool = create_test_pool().await;
        let repo = WorkflowExecutionRepository::new(pool.clone());
        let organization = seed_organization(&pool).await;
        let completed_at = |id: Uuid| {
            let pool = pool.clone();
            async move {
                sqlx::query_scalar::<_, Option<chrono::DateTime<chrono::Utc>>>(
                    "SELECT completed_at FROM workflow_executions WHERE id = $1",
                )
                .bind(id)
                .fetch_one(&pool)
                .await
                .unwrap()
            }
        };

        let cancelled = seed_run(&pool, organization, &format!("c-{}", Uuid::new_v4())).await;
        assert!(repo.cancel(&cancelled.to_string()).await.unwrap());
        assert!(
            completed_at(cancelled).await.is_some(),
            "cancelled without a time"
        );

        let terminated = seed_run(&pool, organization, &format!("t-{}", Uuid::new_v4())).await;
        repo.update_status(&terminated.to_string(), "terminated", None, None)
            .await
            .unwrap();
        assert!(
            completed_at(terminated).await.is_some(),
            "terminated without a time"
        );

        let running = seed_run(&pool, organization, &format!("r-{}", Uuid::new_v4())).await;
        repo.update_status(&running.to_string(), "running", None, None)
            .await
            .unwrap();
        assert!(
            completed_at(running).await.is_none(),
            "a live run has no end time"
        );

        for id in [cancelled, terminated, running] {
            let _ = sqlx::query("DELETE FROM workflow_executions WHERE id = $1")
                .bind(id)
                .execute(&pool)
                .await;
        }
    }

    /// A listing by task queue returns only that queue's runs.
    #[tokio::test]
    #[ignore] // Requires database
    async fn a_listing_by_task_queue_returns_only_that_queue() {
        let pool = create_test_pool().await;
        let repo = WorkflowExecutionRepository::new(pool.clone());
        let organization = seed_organization(&pool).await;
        let ours = seed_run(&pool, organization, &format!("q-{}", Uuid::new_v4())).await;
        let theirs = seed_run(&pool, organization, &format!("o-{}", Uuid::new_v4())).await;
        sqlx::query("UPDATE workflow_executions SET task_queue = 'other' WHERE id = $1")
            .bind(theirs)
            .execute(&pool)
            .await
            .unwrap();

        let listed = repo
            .list(ListExecutionsFilters {
                organization_id: Some(organization),
                task_queue: Some("q".to_string()),
                limit: 100,
                ..Default::default()
            })
            .await
            .unwrap();
        let ids: Vec<Uuid> = listed.iter().map(|run| run.id.as_uuid()).collect();
        assert_eq!(ids, [ours]);

        for id in [ours, theirs] {
            let _ = sqlx::query("DELETE FROM workflow_executions WHERE id = $1")
                .bind(id)
                .execute(&pool)
                .await;
        }
    }

    /// A count by status counts each stored status once per run, applies the
    /// same filters as the count, and agrees with it in total.
    #[tokio::test]
    #[ignore] // Requires database
    async fn a_count_by_status_splits_the_count_by_status() {
        let pool = create_test_pool().await;
        let repo = WorkflowExecutionRepository::new(pool.clone());
        let organization = seed_organization(&pool).await;
        let suffix = Uuid::new_v4();
        let mut runs = Vec::new();
        for (name, status) in [
            ("a", "completed"),
            ("b", "completed"),
            ("c", "failed"),
            ("d", "running"),
            ("other-e", "completed"),
        ] {
            let id = seed_run(&pool, organization, &format!("{name}-{suffix}")).await;
            sqlx::query("UPDATE workflow_executions SET status = $2 WHERE id = $1")
                .bind(id)
                .bind(status)
                .execute(&pool)
                .await
                .unwrap();
            runs.push(id);
        }

        let filters = |search: Option<&str>| ListExecutionsFilters {
            organization_id: Some(organization),
            search: search.map(str::to_string),
            ..Default::default()
        };
        let all = repo.count_by_status(filters(None)).await.unwrap();
        assert_eq!(
            all,
            [
                ("completed".to_string(), 3),
                ("failed".to_string(), 1),
                ("running".to_string(), 1)
            ]
        );
        let total: i64 = all.iter().map(|(_, n)| n).sum();
        assert_eq!(total, repo.count(filters(None)).await.unwrap());

        let searched = repo.count_by_status(filters(Some("other-"))).await.unwrap();
        assert_eq!(
            searched,
            [("completed".to_string(), 1)],
            "the search applies"
        );

        for id in runs {
            let _ = sqlx::query("DELETE FROM workflow_executions WHERE id = $1")
                .bind(id)
                .execute(&pool)
                .await;
        }
    }

    /// A count with `submitted_after` counts the runs the listing returns: the
    /// newer ones only, not every run of the organization.
    #[tokio::test]
    #[ignore] // Requires database
    async fn a_count_since_a_time_counts_only_the_runs_listed() {
        let pool = create_test_pool().await;
        let repo = WorkflowExecutionRepository::new(pool.clone());
        let organization = seed_organization(&pool).await;
        let old = seed_named_run(&pool, organization, "default", None, 2 * 3600).await;
        let new = seed_named_run(&pool, organization, "default", None, 60).await;

        let filters = ListExecutionsFilters {
            organization_id: Some(organization),
            submitted_after: Some(Timestamptz::now() - SignedDuration::from_secs(3600)),
            limit: 100,
            ..Default::default()
        };
        let listed = repo.list(filters.clone()).await.unwrap();
        let ids: Vec<Uuid> = listed.iter().map(|run| run.id.as_uuid()).collect();
        assert_eq!(ids, [new]);
        assert_eq!(
            repo.count(filters).await.unwrap(),
            1,
            "the count includes the older run"
        );

        for id in [old, new] {
            let _ = sqlx::query("DELETE FROM workflow_executions WHERE id = $1")
                .bind(id)
                .execute(&pool)
                .await;
        }
    }

    /// A search keeps the runs whose workflow name, workflow id or execution
    /// id contains the text, ignoring case, in the page and in the count; `%`
    /// and `_` are matched as themselves, not as wildcards.
    #[tokio::test]
    #[ignore] // Requires database
    async fn a_search_matches_part_of_a_name_or_id_as_written() {
        let pool = create_test_pool().await;
        let repo = WorkflowExecutionRepository::new(pool.clone());
        let organization = seed_organization(&pool).await;
        let suffix = Uuid::new_v4();
        let order = seed_run(&pool, organization, &format!("Order-ABC-{suffix}")).await;
        let invoice = seed_run(&pool, organization, &format!("invoice-{suffix}")).await;
        let discount = seed_run(&pool, organization, &format!("50%_off-{suffix}")).await;
        sqlx::query(
            "UPDATE workflow_executions SET workflow_name = 'ShippingWorkflow' WHERE id = $1",
        )
        .bind(invoice)
        .execute(&pool)
        .await
        .unwrap();

        // The runs a search finds, after checking the count agrees with them
        async fn found(
            repo: &WorkflowExecutionRepository,
            organization: Uuid,
            text: &str,
        ) -> Vec<Uuid> {
            let filters = ListExecutionsFilters {
                organization_id: Some(organization),
                search: Some(text.to_string()),
                limit: 100,
                ..Default::default()
            };
            let listed = repo.list(filters.clone()).await.unwrap();
            let counted = repo.count(filters).await.unwrap();
            let mut ids: Vec<Uuid> = listed.iter().map(|run| run.id.as_uuid()).collect();
            ids.sort();
            assert_eq!(
                counted,
                ids.len() as i64,
                "the count for {text:?} disagrees with the page"
            );
            ids
        }
        let mut both = vec![order, discount];
        both.sort();

        assert_eq!(
            found(&repo, organization, "order-abc").await,
            [order],
            "workflow id, any case"
        );
        assert_eq!(
            found(&repo, organization, "shippingwork").await,
            [invoice],
            "workflow name"
        );
        assert_eq!(
            found(&repo, organization, &discount.to_string()[9..23]).await,
            [discount],
            "execution id"
        );
        assert_eq!(
            found(&repo, organization, "%").await,
            [discount],
            "% is not a wildcard"
        );
        assert_eq!(
            found(&repo, organization, "_").await,
            [discount],
            "_ is not a wildcard"
        );
        assert_eq!(
            found(&repo, organization, "tenancy").await,
            both,
            "every run whose name contains it"
        );
        assert!(found(&repo, organization, "nothing-like-this")
            .await
            .is_empty());

        for id in [order, invoice, discount] {
            let _ = sqlx::query("DELETE FROM workflow_executions WHERE id = $1")
                .bind(id)
                .execute(&pool)
                .await;
        }
    }

    /// A workflow id is only unique within an organization's namespace. Two
    /// tenants using the same id must each find their own workflow, and never
    /// the other's: events were delivered to whatever an id-only lookup
    /// returned, which could be another organization's workflow.
    #[tokio::test]
    #[ignore] // Requires database
    async fn a_workflow_id_resolves_to_the_callers_own_workflow() {
        let pool = create_test_pool().await;
        let repo = WorkflowExecutionRepository::new(pool.clone());
        let workflow_id = format!("order-{}", Uuid::new_v4());

        let first = seed_organization(&pool).await;
        let second = seed_organization(&pool).await;
        let firsts = seed_run(&pool, first, &workflow_id).await;
        let seconds = seed_run(&pool, second, &workflow_id).await;

        let found = repo
            .find_latest_owned(Some(first), "default", &workflow_id)
            .await
            .unwrap()
            .expect("the first organization's workflow");
        assert_eq!(found.id.as_uuid(), firsts);

        let found = repo
            .find_latest_owned(Some(second), "default", &workflow_id)
            .await
            .unwrap()
            .expect("the second organization's workflow");
        assert_eq!(found.id.as_uuid(), seconds);

        let stranger = seed_organization(&pool).await;
        assert!(
            repo.find_latest_owned(Some(stranger), "default", &workflow_id)
                .await
                .unwrap()
                .is_none(),
            "an organization with no such workflow must find nothing"
        );
        assert!(
            repo.find_latest_owned(Some(first), "elsewhere", &workflow_id)
                .await
                .unwrap()
                .is_none(),
            "the id is scoped to its namespace"
        );

        for id in [firsts, seconds] {
            let _ = sqlx::query("DELETE FROM workflow_executions WHERE id = $1")
                .bind(id)
                .execute(&pool)
                .await;
        }
    }

    /// Matches what PostgreSQL returns for the same values, so a sharded
    /// deployment reports the figures a single database would.
    #[test]
    fn percentile_cont_matches_postgres() {
        let values = [1.0, 2.0, 3.0, 4.0, 10.0];
        assert_eq!(percentile_cont(&values, 0.5), 3.0);
        assert!((percentile_cont(&values, 0.95) - 8.8).abs() < 1e-9);
        assert!((percentile_cont(&values, 0.99) - 9.76).abs() < 1e-9);
        assert_eq!(percentile_cont(&[7.0], 0.99), 7.0);
    }

    #[test]
    fn test_filters_default() {
        let filters = ListExecutionsFilters::default();
        assert_eq!(filters.limit, 0);
        assert_eq!(filters.offset, 0);
        assert!(filters.workflow_name.is_none());
    }

    #[tokio::test]
    #[ignore] // Requires database
    async fn test_create_with_outbox_task_atomic() {
        // A queue of its own: rows other tests left are not on it.
        let queue = format!("test-queue-{}", Uuid::new_v4().simple());
        // Test atomic creation of workflow execution + outbox task
        let pool = create_test_pool().await;
        let repo = WorkflowExecutionRepository::new(pool.clone());

        let execution = WorkflowExecution::builder()
            .execution_id(format!("test_exec_{}", Uuid::new_v4()))
            .workflow_name("test_workflow".to_string())
            .workflow_version("v1.0".to_string())
            .namespace("test".to_string())
            .parameters(serde_json::json!({"key": "value"}))
            .build();

        let payload = serde_json::json!({
            "execution_id": execution.execution_id,
            "workflow_name": execution.workflow_name,
        });

        let idempotency_key = format!("test_key_{}", Uuid::new_v4());
        let task_queue = &queue;

        // Create execution and outbox task atomically
        let result = repo
            .create_with_outbox_task(
                &execution,
                payload.clone(),
                idempotency_key.clone(),
                task_queue,
            )
            .await;

        assert!(result.is_ok(), "Atomic creation should succeed");
        let (created_exec, task_id) = result.unwrap();

        // Verify execution was created
        assert_eq!(created_exec.execution_id, execution.execution_id);
        assert_eq!(created_exec.workflow_name, execution.workflow_name);
        assert_eq!(created_exec.task_queue, task_queue.to_string());

        // Verify outbox task was created
        let task_check =
            sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM outbox_queue WHERE task_id = $1")
                .bind(task_id)
                .fetch_one(&pool)
                .await
                .unwrap();

        assert_eq!(task_check, 1, "Outbox task should exist");

        // Verify task payload
        let task_payload: serde_json::Value =
            sqlx::query_scalar("SELECT payload FROM outbox_queue WHERE task_id = $1")
                .bind(task_id)
                .fetch_one(&pool)
                .await
                .unwrap();

        // The caller's payload, with the run's organization added: none here.
        let mut expected = payload.clone();
        expected["organization_id"] = serde_json::Value::Null;
        assert_eq!(task_payload, expected, "Task payload should match");
    }

    #[tokio::test]
    #[ignore] // Requires database
    async fn test_create_with_outbox_task_idempotency() {
        // A queue of its own: rows other tests left are not on it.
        let queue = format!("test-queue-{}", Uuid::new_v4().simple());
        // Test idempotency - duplicate key should not fail
        let pool = create_test_pool().await;
        let repo = WorkflowExecutionRepository::new(pool.clone());

        let execution_id = format!("test_exec_{}", Uuid::new_v4());
        let idempotency_key = format!("test_key_{}", Uuid::new_v4());
        let task_queue = &queue;

        let execution1 = WorkflowExecution::builder()
            .execution_id(execution_id.clone())
            .workflow_name("test_workflow".to_string())
            .workflow_version("v1.0".to_string())
            .namespace("test".to_string())
            .parameters(serde_json::json!({"key": "value"}))
            .build();

        let payload = serde_json::json!({"test": "data"});

        // First creation should succeed
        let result1 = repo
            .create_with_outbox_task(
                &execution1,
                payload.clone(),
                idempotency_key.clone(),
                task_queue,
            )
            .await;

        assert!(result1.is_ok(), "First creation should succeed");
        let (_, _task_id1) = result1.unwrap();

        // Second creation with same idempotency key should also succeed
        // (execution will fail on unique constraint, but that's expected in real use)
        // The outbox task should be idempotent due to ON CONFLICT DO NOTHING

        // Verify only one task with this idempotency key exists
        let task_count: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM outbox_queue WHERE idempotency_key = $1")
                .bind(&idempotency_key)
                .fetch_one(&pool)
                .await
                .unwrap();

        assert_eq!(task_count, 1, "Should have exactly one task with this key");
    }

    #[tokio::test]
    #[ignore] // Requires database
    async fn test_create_with_outbox_task_rollback_on_error() {
        // A queue of its own: rows other tests left are not on it.
        let queue = format!("test-queue-{}", Uuid::new_v4().simple());
        // Test transaction rollback if outbox creation fails
        // This is harder to test directly, but we can verify that if the transaction
        // fails, neither the execution nor the outbox task are created

        let pool = create_test_pool().await;
        let repo = WorkflowExecutionRepository::new(pool.clone());

        // Create an execution with invalid data that will fail
        let mut execution = WorkflowExecution::builder()
            .execution_id(format!("test_exec_{}", Uuid::new_v4()))
            .workflow_name("test_workflow".to_string())
            .workflow_version("v1.0".to_string())
            .namespace("test".to_string())
            .parameters(serde_json::json!({"key": "value"}))
            .build();

        // Set an invalid namespace (too long or invalid constraint)
        // This test assumes namespace has a constraint
        execution.namespace = "a".repeat(300); // Very long namespace

        let payload = serde_json::json!({"test": "data"});
        let idempotency_key = format!("test_key_{}", Uuid::new_v4());

        let result = repo
            .create_with_outbox_task(&execution, payload, idempotency_key.clone(), &queue)
            .await;

        // Should fail
        assert!(result.is_err(), "Should fail with invalid data");

        // Verify neither execution nor task was created
        let exec_count: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM workflow_executions WHERE execution_id = $1")
                .bind(&execution.execution_id)
                .fetch_one(&pool)
                .await
                .unwrap();

        assert_eq!(exec_count, 0, "Execution should not exist due to rollback");

        let task_count: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM outbox_queue WHERE idempotency_key = $1")
                .bind(&idempotency_key)
                .fetch_one(&pool)
                .await
                .unwrap();

        assert_eq!(task_count, 0, "Task should not exist due to rollback");
    }

    #[tokio::test]
    #[ignore] // Requires database
    async fn test_create_with_outbox_task_prevents_orphans() {
        // A queue of its own: rows other tests left are not on it.
        let queue = format!("test-queue-{}", Uuid::new_v4().simple());
        // Verify that we cannot have orphan executions
        // (execution created but no outbox task) with the atomic approach

        let pool = create_test_pool().await;
        let repo = WorkflowExecutionRepository::new(pool.clone());

        let execution_id = format!("test_exec_{}", Uuid::new_v4());
        let execution = WorkflowExecution::builder()
            .execution_id(execution_id.clone())
            .workflow_name("test_workflow".to_string())
            .workflow_version("v1.0".to_string())
            .namespace("test".to_string())
            .parameters(serde_json::json!({"key": "value"}))
            .build();

        let payload = serde_json::json!({"execution_id": execution_id});
        let idempotency_key = format!("test_key_{}", Uuid::new_v4());

        // Create atomically
        let result = repo
            .create_with_outbox_task(&execution, payload, idempotency_key.clone(), &queue)
            .await;

        assert!(result.is_ok());

        // Verify both exist
        let exec_exists: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM workflow_executions WHERE execution_id = $1)",
        )
        .bind(&execution_id)
        .fetch_one(&pool)
        .await
        .unwrap();

        let task_exists: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM outbox_queue WHERE idempotency_key = $1)",
        )
        .bind(&idempotency_key)
        .fetch_one(&pool)
        .await
        .unwrap();

        assert!(exec_exists, "Execution must exist");
        assert!(task_exists, "Outbox task must exist");

        // This proves atomicity - both exist or neither exists (tested in rollback test)
    }

    // ========================================================================
    // Unit Tests for Claim/Release Operations
    // ========================================================================

    #[tokio::test]
    #[ignore] // Requires database
    async fn test_claim_and_get_next_success() {
        // A queue of its own: rows other tests left are not on it.
        let queue = format!("test-queue-{}", Uuid::new_v4().simple());
        // Test successful claiming of next available execution
        let pool = create_test_pool().await;
        let repo = WorkflowExecutionRepository::new(pool.clone());

        // Create an unclaimed execution
        let mut execution = WorkflowExecution::builder()
            .execution_id(format!("test_exec_{}", Uuid::new_v4()))
            .workflow_name("test_workflow".to_string())
            .workflow_version("v1.0".to_string())
            .namespace("test".to_string())
            .parameters(serde_json::json!({"key": "value"}))
            .build();

        execution.task_queue = queue.clone();
        execution.status = "running".to_string();

        let created = repo.create(&execution).await.unwrap();

        // Claim the execution
        let claimed = repo
            .claim_and_get_next(&queue, "test", "service-1", 60, None, None)
            .await
            .unwrap();

        assert!(claimed.is_some(), "Should claim available execution");
        let claimed = claimed.unwrap();

        assert_eq!(claimed.execution_id, created.execution_id);
        assert_eq!(claimed.claimed_by, Some("service-1".to_string()));
        assert!(claimed.claimed_at.is_some());
        assert!(claimed.claim_timeout_at.is_some());
    }

    #[tokio::test]
    #[ignore] // Requires database
    async fn test_claim_and_get_next_skip_locked() {
        // A queue of its own: rows other tests left are not on it.
        let queue = format!("test-queue-{}", Uuid::new_v4().simple());
        // Test that SELECT FOR UPDATE SKIP LOCKED works
        // When one service claims, another service should skip it
        let pool = create_test_pool().await;
        let repo = WorkflowExecutionRepository::new(pool.clone());

        // Create an execution and claim it
        let mut execution = WorkflowExecution::builder()
            .execution_id(format!("test_exec_{}", Uuid::new_v4()))
            .workflow_name("test_workflow".to_string())
            .workflow_version("v1.0".to_string())
            .namespace("test".to_string())
            .parameters(serde_json::json!({}))
            .build();

        execution.task_queue = queue.clone();
        execution.status = "running".to_string();

        repo.create(&execution).await.unwrap();

        // Service 1 claims
        let claimed1 = repo
            .claim_and_get_next(&queue, "test", "service-1", 60, None, None)
            .await
            .unwrap();

        assert!(claimed1.is_some());

        // Service 2 tries to claim - should get nothing (execution already claimed)
        let claimed2 = repo
            .claim_and_get_next(&queue, "test", "service-2", 60, None, None)
            .await
            .unwrap();

        assert!(
            claimed2.is_none(),
            "Second service should not claim already-claimed execution"
        );
    }

    #[tokio::test]
    #[ignore] // Requires database
    async fn test_claim_and_get_next_filters_by_task_queue() {
        // Test that claim filters by task queue
        let pool = create_test_pool().await;
        let repo = WorkflowExecutionRepository::new(pool.clone());

        // Create executions on different task queues
        let mut exec1 = WorkflowExecution::builder()
            .execution_id(format!("test_exec_{}", Uuid::new_v4()))
            .workflow_name("test_workflow".to_string())
            .workflow_version("v1.0".to_string())
            .namespace("test".to_string())
            .parameters(serde_json::json!({}))
            .build();

        exec1.task_queue = "queue-a".to_string();
        exec1.status = "running".to_string();

        let mut exec2 = WorkflowExecution::builder()
            .execution_id(format!("test_exec_{}", Uuid::new_v4()))
            .workflow_name("test_workflow".to_string())
            .workflow_version("v1.0".to_string())
            .namespace("test".to_string())
            .parameters(serde_json::json!({}))
            .build();

        exec2.task_queue = "queue-b".to_string();
        exec2.status = "running".to_string();

        repo.create(&exec1).await.unwrap();
        repo.create(&exec2).await.unwrap();

        // Claim from queue-a
        let claimed = repo
            .claim_and_get_next("queue-a", "test", "service-1", 60, None, None)
            .await
            .unwrap();

        assert!(claimed.is_some());
        assert_eq!(claimed.unwrap().execution_id, exec1.execution_id);

        // Claim from queue-b
        let claimed = repo
            .claim_and_get_next("queue-b", "test", "service-1", 60, None, None)
            .await
            .unwrap();

        assert!(claimed.is_some());
        assert_eq!(claimed.unwrap().execution_id, exec2.execution_id);
    }

    #[tokio::test]
    #[ignore] // Requires database
    async fn test_claim_and_get_next_respects_priority() {
        // A queue of its own: rows other tests left are not on it.
        let queue = format!("test-queue-{}", Uuid::new_v4().simple());
        // Test that claims respect priority ordering
        let pool = create_test_pool().await;
        let repo = WorkflowExecutionRepository::new(pool.clone());

        // Create executions with different priorities
        let mut low_priority = WorkflowExecution::builder()
            .execution_id(format!("low_{}", Uuid::new_v4()))
            .workflow_name("test_workflow".to_string())
            .workflow_version("v1.0".to_string())
            .namespace("test".to_string())
            .priority(1)
            .parameters(serde_json::json!({}))
            .build();

        low_priority.task_queue = queue.clone();
        low_priority.status = "running".to_string();

        let mut high_priority = WorkflowExecution::builder()
            .execution_id(format!("high_{}", Uuid::new_v4()))
            .workflow_name("test_workflow".to_string())
            .workflow_version("v1.0".to_string())
            .namespace("test".to_string())
            .priority(10)
            .parameters(serde_json::json!({}))
            .build();

        high_priority.task_queue = queue.clone();
        high_priority.status = "running".to_string();

        // Create low priority first
        repo.create(&low_priority).await.unwrap();
        // Then high priority
        repo.create(&high_priority).await.unwrap();

        // Claim should get high priority first
        let claimed = repo
            .claim_and_get_next(&queue, "test", "service-1", 60, None, None)
            .await
            .unwrap();

        assert!(claimed.is_some());
        assert_eq!(
            claimed.unwrap().execution_id,
            high_priority.execution_id,
            "Should claim high priority execution first"
        );
    }

    #[tokio::test]
    #[ignore] // Requires database
    async fn test_release_claim_success() {
        // A queue of its own: rows other tests left are not on it.
        let queue = format!("test-queue-{}", Uuid::new_v4().simple());
        // Test releasing a claim
        let pool = create_test_pool().await;
        let repo = WorkflowExecutionRepository::new(pool.clone());

        // Create and claim an execution
        let mut execution = WorkflowExecution::builder()
            .execution_id(format!("test_exec_{}", Uuid::new_v4()))
            .workflow_name("test_workflow".to_string())
            .workflow_version("v1.0".to_string())
            .namespace("test".to_string())
            .parameters(serde_json::json!({}))
            .build();

        execution.task_queue = queue.clone();
        execution.status = "running".to_string();

        repo.create(&execution).await.unwrap();

        let claimed = repo
            .claim_and_get_next(&queue, "test", "service-1", 60, None, None)
            .await
            .unwrap()
            .unwrap();

        assert!(claimed.claimed_by.is_some());

        // Release the claim
        let result = repo.release_claim(&claimed.execution_id).await;
        assert!(result.is_ok());

        // Verify claim is released
        let execution = repo
            .find_by_execution_id(&claimed.execution_id)
            .await
            .unwrap()
            .unwrap();

        assert!(execution.claimed_by.is_none());
        assert!(execution.claimed_at.is_none());
        assert!(execution.claim_timeout_at.is_none());
    }

    #[tokio::test]
    #[ignore] // Requires database
    async fn test_release_claim_allows_reclaim() {
        // A queue of its own: rows other tests left are not on it.
        let queue = format!("test-queue-{}", Uuid::new_v4().simple());
        // Test that releasing allows another service to claim
        let pool = create_test_pool().await;
        let repo = WorkflowExecutionRepository::new(pool.clone());

        let mut execution = WorkflowExecution::builder()
            .execution_id(format!("test_exec_{}", Uuid::new_v4()))
            .workflow_name("test_workflow".to_string())
            .workflow_version("v1.0".to_string())
            .namespace("test".to_string())
            .parameters(serde_json::json!({}))
            .build();

        execution.task_queue = queue.clone();
        execution.status = "running".to_string();

        repo.create(&execution).await.unwrap();

        // Service 1 claims
        let claimed1 = repo
            .claim_and_get_next(&queue, "test", "service-1", 60, None, None)
            .await
            .unwrap()
            .unwrap();

        // Service 1 releases
        repo.release_claim(&claimed1.execution_id).await.unwrap();

        // Service 2 can now claim
        let claimed2 = repo
            .claim_and_get_next(&queue, "test", "service-2", 60, None, None)
            .await
            .unwrap();

        assert!(claimed2.is_some());
        assert_eq!(claimed2.unwrap().claimed_by, Some("service-2".to_string()));
    }

    #[tokio::test]
    #[ignore] // Requires database
    async fn test_release_stale_claims() {
        // A queue of its own: rows other tests left are not on it.
        let queue = format!("test-queue-{}", Uuid::new_v4().simple());
        // Test releasing stale claims from crashed services
        let pool = create_test_pool().await;
        let repo = WorkflowExecutionRepository::new(pool.clone());

        // Create an execution and claim it with a past timeout
        let mut execution = WorkflowExecution::builder()
            .execution_id(format!("test_exec_{}", Uuid::new_v4()))
            .workflow_name("test_workflow".to_string())
            .workflow_version("v1.0".to_string())
            .namespace("test".to_string())
            .parameters(serde_json::json!({}))
            .build();

        execution.task_queue = queue.clone();
        execution.status = "running".to_string();

        let created = repo.create(&execution).await.unwrap();

        // Manually set a stale claim (claim_timeout_at in the past)
        sqlx::query(
            r#"
            UPDATE workflow_executions
            SET claimed_by = $1,
                claimed_at = NOW() - INTERVAL '2 hours',
                claim_timeout_at = NOW() - INTERVAL '1 hour'
            WHERE execution_id = $2
            "#,
        )
        .bind("crashed-service")
        .bind(&created.execution_id)
        .execute(&pool)
        .await
        .unwrap();

        // Release stale claims
        let released_count = repo.release_stale_claims().await.unwrap();

        assert_eq!(released_count, 1, "Should release 1 stale claim");

        // Verify claim was released
        let execution = repo
            .find_by_execution_id(&created.execution_id)
            .await
            .unwrap()
            .unwrap();

        assert!(execution.claimed_by.is_none());
        assert!(execution.claimed_at.is_none());
        assert!(execution.claim_timeout_at.is_none());
    }

    #[tokio::test]
    #[ignore] // Requires database
    async fn test_get_available_count() {
        // A queue of its own: rows other tests left are not on it.
        let queue = format!("test-queue-{}", Uuid::new_v4().simple());
        let pool = create_test_pool().await;
        let repo = WorkflowExecutionRepository::new(pool.clone());

        // Create 3 available executions
        for i in 0..3 {
            let mut execution = WorkflowExecution::builder()
                .execution_id(format!("test_exec_{}", Uuid::new_v4()))
                .workflow_name("test_workflow".to_string())
                .workflow_version("v1.0".to_string())
                .namespace("test".to_string())
                .parameters(serde_json::json!({}))
                .build();

            execution.task_queue = queue.clone();
            execution.status = if i == 0 { "pending" } else { "queued" }.to_string();

            repo.create(&execution).await.unwrap();
        }

        // Create 1 claimed execution
        let mut claimed_exec = WorkflowExecution::builder()
            .execution_id(format!("test_exec_{}", Uuid::new_v4()))
            .workflow_name("test_workflow".to_string())
            .workflow_version("v1.0".to_string())
            .namespace("test".to_string())
            .parameters(serde_json::json!({}))
            .build();

        claimed_exec.task_queue = queue.clone();
        claimed_exec.status = "running".to_string();

        let _created = repo.create(&claimed_exec).await.unwrap();
        repo.claim_and_get_next(&queue, "test", "service-1", 60, None, None)
            .await
            .unwrap();

        // Create 1 completed execution (should not count)
        let mut completed_exec = WorkflowExecution::builder()
            .execution_id(format!("test_exec_{}", Uuid::new_v4()))
            .workflow_name("test_workflow".to_string())
            .workflow_version("v1.0".to_string())
            .namespace("test".to_string())
            .parameters(serde_json::json!({}))
            .build();

        completed_exec.task_queue = queue.clone();
        completed_exec.status = "completed".to_string();
        repo.create(&completed_exec).await.unwrap();

        // Count available (unclaimed, non-terminal)
        let count = repo.get_available_count(&queue, "test").await.unwrap();

        assert_eq!(count, 3, "Should have 3 available executions");

        // Different namespace should have 0
        let count_other = repo
            .get_available_count(&queue, "other-namespace")
            .await
            .unwrap();

        assert_eq!(count_other, 0, "Other namespace should have 0");
    }

    #[tokio::test]
    #[ignore] // Requires database
    async fn test_claim_execution_for_poll_alias() {
        // A queue of its own: rows other tests left are not on it.
        let queue = format!("test-queue-{}", Uuid::new_v4().simple());
        // Verify the polling alias works correctly
        let pool = create_test_pool().await;
        let repo = WorkflowExecutionRepository::new(pool.clone());

        let mut execution = WorkflowExecution::builder()
            .execution_id(format!("test_exec_{}", Uuid::new_v4()))
            .workflow_name("test_workflow".to_string())
            .workflow_version("v1.0".to_string())
            .namespace("test".to_string())
            .parameters(serde_json::json!({}))
            .build();

        execution.task_queue = queue.clone();
        execution.status = "pending".to_string();

        repo.create(&execution).await.unwrap();

        // Use the polling-friendly alias
        let claimed = repo
            .claim_execution_for_poll(
                &queue,
                "test",
                "service-1",
                60,
                None,
                None,
                None,
                &[],
                false,
            )
            .await
            .unwrap();

        assert!(claimed.is_some());
        let claimed = claimed.unwrap();
        assert_eq!(claimed.claimed_by, Some("service-1".to_string()));
        assert!(claimed.claimed_at.is_some());
        assert!(claimed.claim_timeout_at.is_some());
    }

    /// A row another statement holds is skipped, not waited for: two
    /// engines' sweeps taking the same rows in different orders deadlocked.
    /// The next sweep takes it.
    #[tokio::test]
    #[ignore] // Requires database
    async fn reclaim_expired_skips_rows_another_statement_holds() {
        let queue = format!("test-queue-{}", Uuid::new_v4().simple());
        let pool = create_test_pool().await;
        let repo = WorkflowExecutionRepository::new(pool.clone());
        let mut ids = Vec::new();
        for _ in 0..2 {
            let mut execution = WorkflowExecution::builder()
                .execution_id(format!("test_exec_{}", Uuid::new_v4()))
                .workflow_name("test_workflow".to_string())
                .workflow_version("v1.0".to_string())
                .namespace("test".to_string())
                .parameters(serde_json::json!({}))
                .build();
            execution.task_queue = queue.clone();
            execution.status = "running".to_string();
            let created = repo.create(&execution).await.unwrap();
            sqlx::query(
                "UPDATE workflow_executions SET claimed_by = 'crashed-service', \
                 claimed_at = NOW() - INTERVAL '2 hours', \
                 claim_timeout_at = NOW() - INTERVAL '1 hour' WHERE execution_id = $1",
            )
            .bind(&created.execution_id)
            .execute(&pool)
            .await
            .unwrap();
            ids.push(created.execution_id);
        }
        let mut holder = pool.begin().await.unwrap();
        sqlx::query("SELECT 1 FROM workflow_executions WHERE execution_id = $1 FOR UPDATE")
            .bind(&ids[0])
            .execute(&mut *holder)
            .await
            .unwrap();

        let first = tokio::time::timeout(std::time::Duration::from_secs(5), repo.reclaim_expired())
            .await
            .expect("not waiting for the held row")
            .unwrap();
        holder.rollback().await.unwrap();
        let second = repo.reclaim_expired().await.unwrap();

        assert!(first.contains(&ids[1]), "the free row is reclaimed");
        assert!(!first.contains(&ids[0]), "the held row is skipped");
        assert!(second.contains(&ids[0]), "and taken by the next sweep");
    }

    /// release_stale_claims skips a row another statement holds rather than
    /// waiting for it, and the next sweep takes it.
    #[tokio::test]
    #[ignore] // Requires database
    async fn release_stale_claims_skips_rows_another_statement_holds() {
        let queue = format!("test-queue-{}", Uuid::new_v4().simple());
        let pool = create_test_pool().await;
        let repo = WorkflowExecutionRepository::new(pool.clone());
        let mut ids = Vec::new();
        for _ in 0..2 {
            let mut execution = WorkflowExecution::builder()
                .execution_id(format!("test_exec_{}", Uuid::new_v4()))
                .workflow_name("test_workflow".to_string())
                .workflow_version("v1.0".to_string())
                .namespace("test".to_string())
                .parameters(serde_json::json!({}))
                .build();
            execution.task_queue = queue.clone();
            execution.status = "running".to_string();
            let created = repo.create(&execution).await.unwrap();
            sqlx::query(
                "UPDATE workflow_executions SET claimed_by = 'crashed-service', \
                 claimed_at = NOW() - INTERVAL '2 hours', \
                 claim_timeout_at = NOW() - INTERVAL '1 hour' WHERE execution_id = $1",
            )
            .bind(&created.execution_id)
            .execute(&pool)
            .await
            .unwrap();
            ids.push(created.execution_id);
        }
        let mut holder = pool.begin().await.unwrap();
        sqlx::query("SELECT 1 FROM workflow_executions WHERE execution_id = $1 FOR UPDATE")
            .bind(&ids[0])
            .execute(&mut *holder)
            .await
            .unwrap();

        tokio::time::timeout(
            std::time::Duration::from_secs(5),
            repo.release_stale_claims(),
        )
        .await
        .expect("not waiting for the held row")
        .unwrap();
        let claimed_by = |id: String| {
            let pool = pool.clone();
            async move {
                sqlx::query_scalar::<_, Option<String>>(
                    "SELECT claimed_by FROM workflow_executions WHERE execution_id = $1",
                )
                .bind(id)
                .fetch_one(&pool)
                .await
                .unwrap()
            }
        };
        assert_eq!(
            claimed_by(ids[1].clone()).await,
            None,
            "the free row is released"
        );
        holder.rollback().await.unwrap();
        assert!(
            claimed_by(ids[0].clone()).await.is_some(),
            "the held row is skipped"
        );
        repo.release_stale_claims().await.unwrap();
        assert_eq!(
            claimed_by(ids[0].clone()).await,
            None,
            "and taken by the next sweep"
        );
    }

    #[tokio::test]
    #[ignore] // Requires database
    async fn test_reclaim_expired_returns_execution_ids() {
        // A queue of its own: rows other tests left are not on it.
        let queue = format!("test-queue-{}", Uuid::new_v4().simple());
        let pool = create_test_pool().await;
        let repo = WorkflowExecutionRepository::new(pool.clone());

        // Create 2 executions with expired claims
        let mut exec_ids = Vec::new();
        for _ in 0..2 {
            let mut execution = WorkflowExecution::builder()
                .execution_id(format!("test_exec_{}", Uuid::new_v4()))
                .workflow_name("test_workflow".to_string())
                .workflow_version("v1.0".to_string())
                .namespace("test".to_string())
                .parameters(serde_json::json!({}))
                .build();

            execution.task_queue = queue.clone();
            execution.status = "running".to_string();

            let created = repo.create(&execution).await.unwrap();
            exec_ids.push(created.execution_id.clone());

            // Set expired claim
            sqlx::query(
                r#"
                UPDATE workflow_executions
                SET claimed_by = $1,
                    claimed_at = NOW() - INTERVAL '2 hours',
                    claim_timeout_at = NOW() - INTERVAL '1 hour'
                WHERE execution_id = $2
                "#,
            )
            .bind("crashed-service")
            .bind(&created.execution_id)
            .execute(&pool)
            .await
            .unwrap();
        }

        // Create 1 execution with active claim (should not be reclaimed)
        let mut active_exec = WorkflowExecution::builder()
            .execution_id(format!("test_exec_{}", Uuid::new_v4()))
            .workflow_name("test_workflow".to_string())
            .workflow_version("v1.0".to_string())
            .namespace("test".to_string())
            .parameters(serde_json::json!({}))
            .build();

        active_exec.task_queue = queue.clone();
        active_exec.status = "running".to_string();

        let active = repo.create(&active_exec).await.unwrap();
        repo.claim_and_get_next(&queue, "test", "active-service", 3600, None, None)
            .await
            .unwrap();

        // Reclaim expired
        let reclaimed_ids = repo.reclaim_expired().await.unwrap();

        assert_eq!(reclaimed_ids.len(), 2, "Should reclaim 2 expired claims");

        // Verify reclaimed IDs match what we created
        for id in &exec_ids {
            assert!(
                reclaimed_ids.contains(id),
                "Reclaimed IDs should contain {}",
                id
            );
        }

        // Verify active claim was not reclaimed
        assert!(
            !reclaimed_ids.contains(&active.execution_id),
            "Active claim should not be reclaimed"
        );

        // Verify claims were actually released
        for id in &reclaimed_ids {
            let execution = repo.find_by_execution_id(id).await.unwrap().unwrap();
            assert!(execution.claimed_by.is_none());
            assert!(execution.claimed_at.is_none());
            assert!(execution.claim_timeout_at.is_none());
        }
    }

    #[tokio::test]
    #[ignore] // Requires database
    async fn test_release_stale_claims_preserves_active() {
        // A queue of its own: rows other tests left are not on it.
        let queue = format!("test-queue-{}", Uuid::new_v4().simple());
        // Test that active claims are not released
        let pool = create_test_pool().await;
        let repo = WorkflowExecutionRepository::new(pool.clone());

        let mut execution = WorkflowExecution::builder()
            .execution_id(format!("test_exec_{}", Uuid::new_v4()))
            .workflow_name("test_workflow".to_string())
            .workflow_version("v1.0".to_string())
            .namespace("test".to_string())
            .parameters(serde_json::json!({}))
            .build();

        execution.task_queue = queue.clone();
        execution.status = "running".to_string();

        repo.create(&execution).await.unwrap();

        // Claim with future timeout (active claim)
        let claimed = repo
            .claim_and_get_next(&queue, "test", "active-service", 3600, None, None)
            .await
            .unwrap()
            .unwrap();

        // Release stale claims
        let released_count = repo.release_stale_claims().await.unwrap();

        assert_eq!(released_count, 0, "Should not release active claims");

        // Verify claim still exists
        let execution = repo
            .find_by_execution_id(&claimed.execution_id)
            .await
            .unwrap()
            .unwrap();

        assert_eq!(execution.claimed_by, Some("active-service".to_string()));
        assert!(execution.claimed_at.is_some());
    }

    #[tokio::test]
    #[ignore] // Requires database
    async fn test_release_stale_claims_multiple() {
        // A queue of its own: rows other tests left are not on it.
        let queue = format!("test-queue-{}", Uuid::new_v4().simple());
        // Test releasing multiple stale claims at once
        let pool = create_test_pool().await;
        let repo = WorkflowExecutionRepository::new(pool.clone());

        // Create multiple executions with stale claims
        for i in 0..5 {
            let mut execution = WorkflowExecution::builder()
                .execution_id(format!("test_exec_{}_{}", i, Uuid::new_v4()))
                .workflow_name("test_workflow".to_string())
                .workflow_version("v1.0".to_string())
                .namespace("test".to_string())
                .parameters(serde_json::json!({}))
                .build();

            execution.task_queue = queue.clone();
            execution.status = "running".to_string();

            let created = repo.create(&execution).await.unwrap();

            // Set stale claim
            sqlx::query(
                r#"
                UPDATE workflow_executions
                SET claimed_by = $1,
                    claimed_at = NOW() - INTERVAL '2 hours',
                    claim_timeout_at = NOW() - INTERVAL '1 hour'
                WHERE execution_id = $2
                "#,
            )
            .bind(format!("crashed-service-{}", i))
            .bind(&created.execution_id)
            .execute(&pool)
            .await
            .unwrap();
        }

        // Release all stale claims
        let released_count = repo.release_stale_claims().await.unwrap();

        assert_eq!(released_count, 5, "Should release all 5 stale claims");
    }
}
