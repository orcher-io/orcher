//! Release Handlers
//!
//! Operator endpoints for workflow versioning. A worker declares the code
//! release it runs; an execution binds to the release that first claimed it and
//! never moves. These endpoints cover the three questions that leaves open:
//!
//! * **where does new work go** while two releases are deployed side by side
//! * **what is still running** on a release I want to retire
//! * **how do I unstick** an execution bound to a release nobody runs any more
//!
//! All three are operator actions rather than anything a workflow author calls,
//! which is why they live in the REST surface and not in the SDKs.

use crate::error::{Result, ServerError};
use crate::state::AppState;
use axum::{
    extract::{Path, Query, State},
    Json,
};
use serde::{Deserialize, Serialize};
use tracing::info;

/// Which queue an operation applies to. The namespace defaults, since most
/// deployments only ever use one.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct QueueQuery {
    #[serde(default = "default_namespace")]
    pub namespace: String,
}

fn default_namespace() -> String {
    "default".to_string()
}

/// The release new executions on a queue bind to.
#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct CurrentReleaseResponse {
    pub task_queue: String,
    pub namespace: String,
    /// `null` means no policy: any release may take new work.
    pub current_version_id: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SetCurrentReleaseRequest {
    /// `null` or blank clears the policy and reopens the queue to any release.
    pub version_id: Option<String>,
}

/// A release with executions still waiting for it.
#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct WaitingRelease {
    pub version_id: String,
    pub waiting: i64,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DrainageResponse {
    pub task_queue: String,
    pub namespace: String,
    /// Empty means nothing is bound and waiting — every release on this queue
    /// has drained and old workers can be retired.
    pub releases: Vec<WaitingRelease>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RebindRequest {
    /// The release to move this execution onto. `null` unbinds it, so any
    /// release may pick it up.
    pub version_id: Option<String>,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RebindResponse {
    pub execution_id: String,
    pub version_id: Option<String>,
    pub rebound: bool,
}

/// `GET /task-queues/:task_queue/current-release`
pub async fn get_current_release(
    State(state): State<AppState>,
    Path(task_queue): Path<String>,
    Query(query): Query<QueueQuery>,
) -> Result<Json<CurrentReleaseResponse>> {
    let current = state
        .execution_repository()
        .current_release(
            &task_queue,
            &query.namespace,
            orcher_core::grpc::tenant::current_organization(),
        )
        .await
        .map_err(|e| ServerError::Internal(e.to_string()))?;

    Ok(Json(CurrentReleaseResponse {
        task_queue,
        namespace: query.namespace,
        current_version_id: current,
    }))
}

/// `PUT /task-queues/:task_queue/current-release`
///
/// Point new executions at a release. Run this as the last step of a deploy:
/// from then on the outgoing release drains monotonically instead of taking new
/// work until its workers stop.
///
/// Executions already bound are untouched — this decides where new work goes,
/// never where running work continues.
pub async fn set_current_release(
    State(state): State<AppState>,
    Path(task_queue): Path<String>,
    Query(query): Query<QueueQuery>,
    Json(body): Json<SetCurrentReleaseRequest>,
) -> Result<Json<CurrentReleaseResponse>> {
    state
        .execution_repository()
        // Scoped to the caller. A namespace name is unique per organisation,
        // not per deployment, so an unscoped policy let one tenant's deploy
        // point another tenant's queue at a release that has no workers —
        // their new executions then bind to it and are never claimed.
        .set_current_release(
            &task_queue,
            &query.namespace,
            body.version_id.as_deref(),
            orcher_core::grpc::tenant::current_organization(),
        )
        .await
        .map_err(|e| ServerError::Internal(e.to_string()))?;

    // Read it back rather than echoing the request: blank normalises to "no
    // policy", so what was stored is not always what was sent.
    let current = state
        .execution_repository()
        .current_release(
            &task_queue,
            &query.namespace,
            orcher_core::grpc::tenant::current_organization(),
        )
        .await
        .map_err(|e| ServerError::Internal(e.to_string()))?;

    info!(
        task_queue = %task_queue,
        namespace = %query.namespace,
        version_id = ?current,
        "Current release set for task queue"
    );

    Ok(Json(CurrentReleaseResponse {
        task_queue,
        namespace: query.namespace,
        current_version_id: current,
    }))
}

/// `GET /task-queues/:task_queue/releases`
///
/// Which releases still have executions waiting, and how many. This is the
/// question to answer before retiring a release: an empty list means everything
/// bound to it has finished.
pub async fn list_waiting_releases(
    State(state): State<AppState>,
    Path(task_queue): Path<String>,
    Query(query): Query<QueueQuery>,
) -> Result<Json<DrainageResponse>> {
    let rows = state
        .execution_repository()
        .releases_with_waiting_work(
            &task_queue,
            &query.namespace,
            orcher_core::grpc::tenant::current_organization(),
        )
        .await
        .map_err(|e| ServerError::Internal(e.to_string()))?;

    Ok(Json(DrainageResponse {
        task_queue,
        namespace: query.namespace,
        releases: rows
            .into_iter()
            .map(|(version_id, waiting)| WaitingRelease {
                version_id,
                waiting,
            })
            .collect(),
    }))
}

/// `POST /executions/:execution_id/rebind`
///
/// Move a stalled execution onto a release that is actually running, or unbind
/// it so any release may take it.
///
/// This is the escape hatch for the one failure mode routing introduces: an
/// execution bound to a retired release simply waits. Starting a worker on that
/// release is the first answer; this is for when that build is gone.
///
/// Deliberately a manual action. Replay against different code is exactly what
/// binding prevents, and whether the new release is compatible with the journal
/// already written is something only the operator can judge.
pub async fn rebind_execution(
    State(state): State<AppState>,
    Path(execution_id): Path<String>,
    Json(body): Json<RebindRequest>,
) -> Result<Json<RebindResponse>> {
    let rebound = state
        .execution_repository()
        // Rebinding another organisation's execution moves running work onto
        // code the operator asking for it cannot see — or onto a release that
        // does not exist, which stalls it for good.
        .rebind_execution(
            &execution_id,
            body.version_id.as_deref(),
            orcher_core::grpc::tenant::current_organization(),
        )
        .await
        .map_err(|e| ServerError::Internal(e.to_string()))?;

    if !rebound {
        return Err(ServerError::NotFound(format!(
            "No running execution '{execution_id}' to rebind (it may have already finished)"
        )));
    }

    info!(
        execution_id = %execution_id,
        version_id = ?body.version_id,
        "Execution rebound to a different release"
    );

    Ok(Json(RebindResponse {
        execution_id,
        version_id: body.version_id,
        rebound,
    }))
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StartReleaseCheckRequest {
    /// Check this many of the queue's runs, picked at random, instead of all.
    pub sample: Option<usize>,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct StartReleaseCheckResponse {
    pub check_id: uuid::Uuid,
    pub task_queue: String,
    pub namespace: String,
    pub version_id: String,
    /// How many runs the check covers.
    pub runs: usize,
}

/// How many of a check's runs have each verdict.
#[derive(Debug, Default, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct VerdictCounts {
    pub replays: usize,
    pub diverged: usize,
    pub failed: usize,
    pub ended: usize,
    /// Not judged yet: no worker of the release has answered for them.
    pub pending: usize,
}

/// Runs that diverge at the same call, for the same reason.
#[derive(Debug, Serialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct DivergenceGroup {
    pub workflow_type: String,
    pub kind: String,
    pub step_id: String,
    pub description: String,
    pub expected: String,
    pub actual: String,
    pub runs: usize,
    /// A few of them, to look at.
    pub example_execution_ids: Vec<String>,
}

/// A patch the release answers false for some runs: those runs need the
/// old branch kept until they finish.
#[derive(Debug, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct OldBranchUse {
    pub patch_id: String,
    pub runs: usize,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ReleaseCheckReport {
    pub check_id: uuid::Uuid,
    pub task_queue: String,
    pub namespace: String,
    pub version_id: String,
    pub created_at: chrono::DateTime<chrono::Utc>,
    /// Every run is judged.
    pub complete: bool,
    /// Complete, and no run diverged or failed: promoting the release moves
    /// no run onto code that cannot replay it.
    pub safe: bool,
    pub counts: VerdictCounts,
    pub divergences: Vec<DivergenceGroup>,
    pub old_branches: Vec<OldBranchUse>,
    pub runs: Vec<orcher_storage::repositories::domains::workflow_execution::ReleaseCheckRun>,
}

/// Where and why a run diverged: workflow type, kind, step id, description,
/// expected, actual.
type DivergenceKey = (String, String, String, String, String, String);

/// How many example runs a divergence group lists.
const EXAMPLES_PER_GROUP: usize = 5;

impl ReleaseCheckReport {
    fn of(
        task_queue: String,
        namespace: String,
        check: orcher_storage::repositories::domains::workflow_execution::ReleaseCheck,
    ) -> Self {
        use std::collections::BTreeMap;
        let mut counts = VerdictCounts::default();
        let mut groups: BTreeMap<DivergenceKey, Vec<String>> = BTreeMap::new();
        let mut patches: BTreeMap<String, usize> = BTreeMap::new();
        for run in &check.runs {
            match run.verdict.as_deref() {
                Some("replays") => {
                    counts.replays += 1;
                    for patch in &run.old_branch_patches {
                        *patches.entry(patch.clone()).or_default() += 1;
                    }
                }
                Some("diverged") => {
                    counts.diverged += 1;
                    let field = |name: &str| {
                        run.detail
                            .as_ref()
                            .and_then(|detail| detail.get(name))
                            .and_then(|value| value.as_str())
                            .unwrap_or_default()
                            .to_string()
                    };
                    groups
                        .entry((
                            run.workflow_type.clone(),
                            field("kind"),
                            field("stepId"),
                            field("description"),
                            field("expected"),
                            field("actual"),
                        ))
                        .or_default()
                        .push(run.execution_id.clone());
                }
                Some("failed") => counts.failed += 1,
                Some("ended") => counts.ended += 1,
                _ => counts.pending += 1,
            }
        }
        let mut divergences: Vec<DivergenceGroup> = groups
            .into_iter()
            .map(
                |((workflow_type, kind, step_id, description, expected, actual), ids)| {
                    DivergenceGroup {
                        workflow_type,
                        kind,
                        step_id,
                        description,
                        expected,
                        actual,
                        runs: ids.len(),
                        example_execution_ids: ids.into_iter().take(EXAMPLES_PER_GROUP).collect(),
                    }
                },
            )
            .collect();
        divergences.sort_by_key(|group| std::cmp::Reverse(group.runs));
        let mut old_branches: Vec<OldBranchUse> = patches
            .into_iter()
            .map(|(patch_id, runs)| OldBranchUse { patch_id, runs })
            .collect();
        old_branches.sort_by_key(|patch| std::cmp::Reverse(patch.runs));
        let complete = counts.pending == 0;
        Self {
            check_id: check.check_id,
            task_queue,
            namespace,
            version_id: check.version_id,
            created_at: check.created_at,
            complete,
            safe: complete && counts.diverged == 0 && counts.failed == 0,
            counts,
            divergences,
            old_branches,
            runs: check.runs,
        }
    }
}

/// `POST /task-queues/:task_queue/releases/:version_id/checks`
///
/// Check whether a release can take over the queue's open runs: each run
/// bound to another release is replayed, without running anything, by a
/// worker of this one, and judged. Workers of the release must be running
/// (with verify activations on, which current SDKs ask for by default).
/// Read the result with `GET .../check`.
pub async fn start_release_check(
    State(state): State<AppState>,
    Path((task_queue, version_id)): Path<(String, String)>,
    Query(query): Query<QueueQuery>,
    body: Option<Json<StartReleaseCheckRequest>>,
) -> Result<Json<StartReleaseCheckResponse>> {
    if version_id.trim().is_empty() {
        return Err(ServerError::BadRequest("version_id is required".into()));
    }
    let sample = body.and_then(|Json(body)| body.sample);
    if sample == Some(0) {
        return Err(ServerError::BadRequest("sample must be at least 1".into()));
    }
    let started = state
        .execution_repository()
        .start_release_check(
            &task_queue,
            &query.namespace,
            &version_id,
            sample,
            orcher_core::grpc::tenant::current_organization(),
        )
        .await
        .map_err(|e| ServerError::Internal(e.to_string()))?;

    info!(
        task_queue = %task_queue,
        namespace = %query.namespace,
        version_id = %version_id,
        runs = started.selected,
        "Release check started"
    );

    Ok(Json(StartReleaseCheckResponse {
        check_id: started.check_id,
        task_queue,
        namespace: query.namespace,
        version_id,
        runs: started.selected,
    }))
}

/// `GET /task-queues/:task_queue/releases/:version_id/check`
///
/// The latest check of a release on a queue: a verdict per run, the runs
/// that diverge grouped by where and why, and the patches whose old branch
/// some runs still take.
pub async fn get_release_check(
    State(state): State<AppState>,
    Path((task_queue, version_id)): Path<(String, String)>,
    Query(query): Query<QueueQuery>,
) -> Result<Json<ReleaseCheckReport>> {
    let check = state
        .execution_repository()
        .latest_release_check(
            &task_queue,
            &query.namespace,
            &version_id,
            orcher_core::grpc::tenant::current_organization(),
        )
        .await
        .map_err(|e| ServerError::Internal(e.to_string()))?
        .ok_or_else(|| {
            ServerError::NotFound(format!(
                "Release '{version_id}' has not been checked on task queue '{task_queue}'"
            ))
        })?;
    Ok(Json(ReleaseCheckReport::of(
        task_queue,
        query.namespace,
        check,
    )))
}

#[cfg(test)]
mod tests {
    use super::*;
    use orcher_storage::repositories::domains::workflow_execution::{
        ReleaseCheck, ReleaseCheckRun,
    };

    fn run(id: &str, verdict: Option<&str>, detail: Option<serde_json::Value>) -> ReleaseCheckRun {
        ReleaseCheckRun {
            execution_id: id.to_string(),
            workflow_id: id.to_string(),
            workflow_type: "order".to_string(),
            bound_version_id: Some("release-1".to_string()),
            verdict: verdict.map(str::to_string),
            old_branch_patches: Vec::new(),
            detail,
            checked_entry_id: None,
            judged_at: None,
        }
    }

    fn check(runs: Vec<ReleaseCheckRun>) -> ReleaseCheck {
        ReleaseCheck {
            check_id: uuid::Uuid::nil(),
            version_id: "release-2".to_string(),
            created_at: chrono::Utc::now(),
            runs,
        }
    }

    fn divergence(step_id: &str) -> serde_json::Value {
        serde_json::json!({
            "kind": "task type",
            "stepId": step_id,
            "entryId": 4,
            "description": "the code schedules a different task",
            "expected": "charge",
            "actual": "reserve",
        })
    }

    fn report(runs: Vec<ReleaseCheckRun>) -> ReleaseCheckReport {
        ReleaseCheckReport::of("q".to_string(), "default".to_string(), check(runs))
    }

    #[test]
    fn a_check_with_every_run_replaying_is_safe() {
        let mut clean = run("a", Some("replays"), None);
        clean.old_branch_patches = vec!["new-pricing".to_string()];
        let report = report(vec![clean, run("b", Some("ended"), None)]);
        assert!(report.complete);
        assert!(report.safe);
        assert_eq!(
            report.old_branches,
            vec![OldBranchUse {
                patch_id: "new-pricing".to_string(),
                runs: 1
            }]
        );
    }

    #[test]
    fn a_check_with_runs_unjudged_is_not_safe_yet() {
        let report = report(vec![run("a", Some("replays"), None), run("b", None, None)]);
        assert!(!report.complete);
        assert!(!report.safe);
        assert_eq!(report.counts.pending, 1);
    }

    #[test]
    fn a_failed_replay_makes_a_check_unsafe() {
        let report = report(vec![run(
            "a",
            Some("failed"),
            Some(serde_json::json!({"message": "boom"})),
        )]);
        assert!(report.complete);
        assert!(!report.safe);
    }

    #[test]
    fn runs_diverging_at_the_same_call_are_grouped_largest_first() {
        let report = report(vec![
            run("a", Some("diverged"), Some(divergence("3"))),
            run("b", Some("diverged"), Some(divergence("7"))),
            run("c", Some("diverged"), Some(divergence("7"))),
            run("d", Some("replays"), None),
        ]);
        assert!(!report.safe);
        assert_eq!(report.counts.diverged, 3);
        assert_eq!(report.divergences.len(), 2);
        assert_eq!(report.divergences[0].step_id, "7");
        assert_eq!(report.divergences[0].runs, 2);
        assert_eq!(report.divergences[0].example_execution_ids, vec!["b", "c"]);
        assert_eq!(report.divergences[1].step_id, "3");
    }
}
