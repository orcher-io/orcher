//! Release service: which release takes new work on a task queue, and release
//! checks.
//!
//! A run binds to the release that first activated it and stays there. A
//! release check asks a release's workers to replay each open run bound to
//! another release, without running anything (verify activations, see
//! [`super::execution`]), and keeps one verdict per run. The report built
//! here from those verdicts is the same one the REST API returns.

use std::collections::BTreeMap;
use std::sync::Arc;

use orcher_common::error::OrcherError;
use orcher_proto::orcher::v1::{
    release_service_server::{ReleaseService as ReleaseServiceTrait, ReleaseServiceServer},
    GetCurrentReleaseRequest, GetCurrentReleaseResponse, GetMovePolicyRequest,
    GetMovePolicyResponse, GetReleaseCheckRequest, GetReleaseCheckResponse,
    MovePolicy as ProtoMovePolicy, MoveRunsRequest, MoveRunsResponse, ReleaseRunVerdict,
    ReplayDiverged, SetCurrentReleaseRequest, SetCurrentReleaseResponse, SetMovePolicyRequest,
    SetMovePolicyResponse, StartReleaseCheckRequest, StartReleaseCheckResponse,
};
use orcher_proto::tonic::{Request, Response, Status};
use orcher_storage::repositories::domains::workflow_execution::{
    MovePolicies, MovePolicy, ReleaseCheck, ReleaseCheckRun, WorkflowExecutionRepository,
};
use serde::Serialize;
use tracing::{error, info};

use crate::grpc::tenant::organization_from_metadata;

/// How many example runs a divergence group lists.
const EXAMPLES_PER_GROUP: usize = 5;

/// How many of a check's runs have each verdict.
#[derive(Debug, Default, Clone, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct VerdictCounts {
    /// The release's code replays the run's whole history.
    pub replays: usize,
    /// The release's code disagrees with the run's history.
    pub diverged: usize,
    /// The replay could not be judged.
    pub failed: usize,
    /// The run finished before it was checked.
    pub ended: usize,
    /// Not judged yet: no worker of the release has answered for them.
    pub pending: usize,
}

/// Where and why a run diverged, as its worker reported it.
#[derive(Debug, Default, Clone, Serialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(rename_all = "camelCase")]
pub struct Divergence {
    /// What disagrees: a task type, a timer's duration, the order of steps…
    pub kind: String,
    /// The step the code and the history disagree at.
    pub step_id: String,
    /// The history entry the disagreement is at.
    pub entry_id: i64,
    /// For a person to read.
    pub description: String,
    /// What the history holds.
    pub expected: String,
    /// What the code did.
    pub actual: String,
}

impl Divergence {
    fn of(run: &ReleaseCheckRun) -> Self {
        let detail = run.detail.as_ref();
        let text = |name: &str| {
            detail
                .and_then(|detail| detail.get(name))
                .and_then(|value| value.as_str())
                .unwrap_or_default()
                .to_string()
        };
        Self {
            kind: text("kind"),
            step_id: text("stepId"),
            entry_id: detail
                .and_then(|detail| detail.get("entryId"))
                .and_then(|value| value.as_i64())
                .unwrap_or_default(),
            description: text("description"),
            expected: text("expected"),
            actual: text("actual"),
        }
    }

    fn into_proto(self) -> ReplayDiverged {
        ReplayDiverged {
            kind: self.kind,
            step_id: self.step_id,
            entry_id: self.entry_id,
            description: self.description,
            expected: self.expected,
            actual: self.actual,
        }
    }
}

/// Runs of one workflow type that diverge at the same call, for the same
/// reason.
#[derive(Debug, Clone, Serialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct DivergenceGroup {
    /// The runs' workflow type.
    pub workflow_type: String,
    /// Where and why, as the first run of the group reported it.
    pub divergence: Divergence,
    /// How many runs.
    pub runs: usize,
    /// A few of them, to look at.
    pub example_execution_ids: Vec<String>,
}

/// A patch the release answers false for some runs: those runs need the old
/// branch kept until they finish.
#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct OldBranchUse {
    /// The patch's id.
    pub patch_id: String,
    /// How many runs take its old branch.
    pub runs: usize,
}

/// What a release check found, for an operator to decide on.
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ReleaseCheckReport {
    /// The check.
    pub check_id: uuid::Uuid,
    /// The queue checked.
    pub task_queue: String,
    /// The queue's namespace.
    pub namespace: String,
    /// The release checked.
    pub version_id: String,
    /// When the check began.
    pub created_at: chrono::DateTime<chrono::Utc>,
    /// Every run is judged.
    pub complete: bool,
    /// Complete, and no run diverged or failed: making the release current
    /// moves no run onto code that cannot replay it.
    pub safe: bool,
    /// How many runs have each verdict.
    pub counts: VerdictCounts,
    /// The runs that diverge, grouped by where and why, largest group first.
    pub divergences: Vec<DivergenceGroup>,
    /// The patches whose old branch some runs take, most used first.
    pub old_branches: Vec<OldBranchUse>,
    /// Every run the check covers.
    pub runs: Vec<ReleaseCheckRun>,
}

impl ReleaseCheckReport {
    /// The report of `check`, of a release on `task_queue`.
    pub fn of(task_queue: String, namespace: String, check: ReleaseCheck) -> Self {
        let mut counts = VerdictCounts::default();
        let mut groups: BTreeMap<(String, Divergence), Vec<String>> = BTreeMap::new();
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
                    // Grouped by where and why, not by which entry: the same
                    // change meets each run at its own position.
                    let divergence = Divergence {
                        entry_id: 0,
                        ..Divergence::of(run)
                    };
                    groups
                        .entry((run.workflow_type.clone(), divergence))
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
            .map(|((workflow_type, divergence), ids)| {
                let first = check
                    .runs
                    .iter()
                    .find(|run| run.execution_id == ids[0])
                    .map(Divergence::of)
                    .unwrap_or(divergence);
                DivergenceGroup {
                    workflow_type,
                    divergence: first,
                    runs: ids.len(),
                    example_execution_ids: ids.into_iter().take(EXAMPLES_PER_GROUP).collect(),
                }
            })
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

    /// The report as the release service sends it.
    pub fn into_proto(self) -> orcher_proto::orcher::v1::ReleaseCheck {
        use orcher_proto::orcher::v1 as pb;
        let timestamp = |at: chrono::DateTime<chrono::Utc>| prost_types::Timestamp {
            seconds: at.timestamp(),
            nanos: at.timestamp_subsec_nanos() as i32,
        };
        let count = |n: usize| u32::try_from(n).unwrap_or(u32::MAX);
        pb::ReleaseCheck {
            check_id: self.check_id.to_string(),
            namespace: self.namespace,
            task_queue: self.task_queue,
            version_id: self.version_id,
            created_at: Some(timestamp(self.created_at)),
            complete: self.complete,
            safe: self.safe,
            counts: Some(pb::ReleaseCheckCounts {
                replays: count(self.counts.replays),
                diverged: count(self.counts.diverged),
                failed: count(self.counts.failed),
                ended: count(self.counts.ended),
                pending: count(self.counts.pending),
            }),
            divergences: self
                .divergences
                .into_iter()
                .map(|group| pb::DivergenceGroup {
                    workflow_type: group.workflow_type,
                    divergence: Some(group.divergence.into_proto()),
                    runs: count(group.runs),
                    example_execution_ids: group.example_execution_ids,
                })
                .collect(),
            old_branches: self
                .old_branches
                .into_iter()
                .map(|patch| pb::OldBranchUse {
                    patch_id: patch.patch_id,
                    runs: count(patch.runs),
                })
                .collect(),
            runs: self
                .runs
                .into_iter()
                .map(|run| {
                    let verdict = match run.verdict.as_deref() {
                        Some("replays") => ReleaseRunVerdict::Replays,
                        Some("diverged") => ReleaseRunVerdict::Diverged,
                        Some("failed") => ReleaseRunVerdict::Failed,
                        Some("ended") => ReleaseRunVerdict::Ended,
                        _ => ReleaseRunVerdict::Unspecified,
                    };
                    let divergence = (verdict == ReleaseRunVerdict::Diverged)
                        .then(|| Divergence::of(&run).into_proto());
                    let failure = if verdict == ReleaseRunVerdict::Failed {
                        run.detail
                            .as_ref()
                            .and_then(|detail| detail.get("message"))
                            .and_then(|message| message.as_str())
                            .unwrap_or_default()
                            .to_string()
                    } else {
                        String::new()
                    };
                    pb::ReleaseCheckRun {
                        execution_id: run.execution_id,
                        workflow_id: run.workflow_id,
                        workflow_type: run.workflow_type,
                        bound_version_id: run.bound_version_id.unwrap_or_default(),
                        verdict: verdict as i32,
                        old_branch_patches: run.old_branch_patches,
                        divergence,
                        failure,
                        checked_entry_id: run.checked_entry_id.unwrap_or_default(),
                        judged_at: run.judged_at.map(timestamp),
                    }
                })
                .collect(),
        }
    }
}

/// A move policy as the protocol names it.
pub fn policy_to_proto(policy: MovePolicy) -> ProtoMovePolicy {
    match policy {
        MovePolicy::Checked => ProtoMovePolicy::Checked,
        MovePolicy::Pinned => ProtoMovePolicy::Pinned,
        MovePolicy::Manual => ProtoMovePolicy::Manual,
    }
}

/// A move policy the protocol names; `None` for UNSPECIFIED.
pub fn policy_from_proto(policy: ProtoMovePolicy) -> Option<MovePolicy> {
    match policy {
        ProtoMovePolicy::Unspecified => None,
        ProtoMovePolicy::Checked => Some(MovePolicy::Checked),
        ProtoMovePolicy::Pinned => Some(MovePolicy::Pinned),
        ProtoMovePolicy::Manual => Some(MovePolicy::Manual),
    }
}

fn policies_to_proto(policies: MovePolicies) -> GetMovePolicyResponse {
    GetMovePolicyResponse {
        policy: policy_to_proto(policies.queue) as i32,
        workflow_types: policies
            .workflow_types
            .into_iter()
            .map(|(workflow_type, policy)| (workflow_type, policy_to_proto(policy) as i32))
            .collect(),
    }
}

/// The release service over gRPC.
pub struct ReleaseServiceImpl {
    repository: Arc<WorkflowExecutionRepository>,
}

impl ReleaseServiceImpl {
    /// A release service over the engine's run repository.
    pub fn new(repository: Arc<WorkflowExecutionRepository>) -> Self {
        Self { repository }
    }

    /// A gRPC server for this service.
    pub fn into_server(self) -> ReleaseServiceServer<Self> {
        ReleaseServiceServer::new(self)
    }
}

/// The namespace a request names; `default` when it names none, as the REST
/// API defaults it.
fn namespace_of(namespace: String) -> String {
    if namespace.is_empty() {
        "default".to_string()
    } else {
        namespace
    }
}

#[allow(clippy::result_large_err)]
fn required(value: &str, name: &str) -> Result<(), Status> {
    if value.trim().is_empty() {
        return Err(Status::invalid_argument(format!("{name} is required")));
    }
    Ok(())
}

fn internal(what: &'static str) -> impl Fn(OrcherError) -> Status {
    move |e| {
        error!(error = %e, "Failed to {what}");
        Status::internal(format!("failed to {what}"))
    }
}

#[tonic::async_trait]
impl ReleaseServiceTrait for ReleaseServiceImpl {
    async fn get_current_release(
        &self,
        request: Request<GetCurrentReleaseRequest>,
    ) -> Result<Response<GetCurrentReleaseResponse>, Status> {
        let organization = organization_from_metadata(request.metadata());
        let req = request.into_inner();
        required(&req.task_queue, "task_queue")?;
        let current = self
            .repository
            .current_release(&req.task_queue, &namespace_of(req.namespace), organization)
            .await
            .map_err(internal("read the current release"))?;
        Ok(Response::new(GetCurrentReleaseResponse {
            version_id: current.unwrap_or_default(),
        }))
    }

    async fn set_current_release(
        &self,
        request: Request<SetCurrentReleaseRequest>,
    ) -> Result<Response<SetCurrentReleaseResponse>, Status> {
        let organization = organization_from_metadata(request.metadata());
        let req = request.into_inner();
        required(&req.task_queue, "task_queue")?;
        let namespace = namespace_of(req.namespace);
        let version_id = Some(req.version_id.trim()).filter(|v| !v.is_empty());
        self.repository
            .set_current_release(&req.task_queue, &namespace, version_id, organization)
            .await
            .map_err(internal("set the current release"))?;
        let current = self
            .repository
            .current_release(&req.task_queue, &namespace, organization)
            .await
            .map_err(internal("read the current release"))?;
        info!(
            task_queue = %req.task_queue,
            namespace = %namespace,
            version_id = ?current,
            "Current release set for task queue"
        );
        Ok(Response::new(SetCurrentReleaseResponse {
            version_id: current.unwrap_or_default(),
        }))
    }

    async fn start_release_check(
        &self,
        request: Request<StartReleaseCheckRequest>,
    ) -> Result<Response<StartReleaseCheckResponse>, Status> {
        let organization = organization_from_metadata(request.metadata());
        let req = request.into_inner();
        required(&req.task_queue, "task_queue")?;
        required(&req.version_id, "version_id")?;
        let namespace = namespace_of(req.namespace);
        let sample = (req.sample > 0).then_some(req.sample as usize);
        let started = self
            .repository
            .start_release_check(
                &req.task_queue,
                &namespace,
                &req.version_id,
                sample,
                organization,
            )
            .await
            .map_err(internal("start a release check"))?;
        info!(
            task_queue = %req.task_queue,
            namespace = %namespace,
            version_id = %req.version_id,
            runs = started.selected,
            "Release check started"
        );
        Ok(Response::new(StartReleaseCheckResponse {
            check_id: started.check_id.to_string(),
            runs: u32::try_from(started.selected).unwrap_or(u32::MAX),
        }))
    }

    async fn get_release_check(
        &self,
        request: Request<GetReleaseCheckRequest>,
    ) -> Result<Response<GetReleaseCheckResponse>, Status> {
        let organization = organization_from_metadata(request.metadata());
        let req = request.into_inner();
        required(&req.task_queue, "task_queue")?;
        required(&req.version_id, "version_id")?;
        let namespace = namespace_of(req.namespace);
        let check = self
            .repository
            .latest_release_check(&req.task_queue, &namespace, &req.version_id, organization)
            .await
            .map_err(internal("read a release check"))?
            .ok_or_else(|| {
                Status::not_found(format!(
                    "release '{}' has not been checked on task queue '{}'",
                    req.version_id, req.task_queue
                ))
            })?;
        Ok(Response::new(GetReleaseCheckResponse {
            check: Some(ReleaseCheckReport::of(req.task_queue, namespace, check).into_proto()),
        }))
    }

    async fn get_move_policy(
        &self,
        request: Request<GetMovePolicyRequest>,
    ) -> Result<Response<GetMovePolicyResponse>, Status> {
        let organization = organization_from_metadata(request.metadata());
        let req = request.into_inner();
        required(&req.task_queue, "task_queue")?;
        let policies = self
            .repository
            .move_policy(&req.task_queue, &namespace_of(req.namespace), organization)
            .await
            .map_err(internal("read the move policy"))?;
        Ok(Response::new(policies_to_proto(policies)))
    }

    async fn set_move_policy(
        &self,
        request: Request<SetMovePolicyRequest>,
    ) -> Result<Response<SetMovePolicyResponse>, Status> {
        let organization = organization_from_metadata(request.metadata());
        let req = request.into_inner();
        required(&req.task_queue, "task_queue")?;
        let namespace = namespace_of(req.namespace.clone());
        let policy = policy_from_proto(req.policy());
        let workflow_type = Some(req.workflow_type.trim()).filter(|t| !t.is_empty());
        let policies = self
            .repository
            .set_move_policy(
                &req.task_queue,
                &namespace,
                workflow_type,
                policy,
                organization,
            )
            .await
            .map_err(internal("set the move policy"))?;
        info!(
            task_queue = %req.task_queue,
            namespace = %namespace,
            workflow_type = ?workflow_type,
            policy = ?policy,
            "Move policy set"
        );
        Ok(Response::new(SetMovePolicyResponse {
            policy: Some(policies_to_proto(policies)),
        }))
    }

    async fn move_runs(
        &self,
        request: Request<MoveRunsRequest>,
    ) -> Result<Response<MoveRunsResponse>, Status> {
        let organization = organization_from_metadata(request.metadata());
        let req = request.into_inner();
        required(&req.task_queue, "task_queue")?;
        required(&req.version_id, "version_id")?;
        let namespace = namespace_of(req.namespace);
        let moved = self
            .repository
            .move_checked_runs(&req.task_queue, &namespace, &req.version_id, organization)
            .await
            .map_err(internal("move runs"))?
            .ok_or_else(|| {
                Status::failed_precondition(format!(
                    "release '{}' has no finished check on task queue '{}': run \
                     `orcher release check` first",
                    req.version_id, req.task_queue
                ))
            })?;
        info!(
            task_queue = %req.task_queue,
            namespace = %namespace,
            version_id = %req.version_id,
            moved = moved.moved,
            changed_since_check = moved.changed_since_check,
            "Runs moved to a release"
        );
        Ok(Response::new(MoveRunsResponse {
            moved: u32::try_from(moved.moved).unwrap_or(u32::MAX),
            changed_since_check: u32::try_from(moved.changed_since_check).unwrap_or(u32::MAX),
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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

    fn report(runs: Vec<ReleaseCheckRun>) -> ReleaseCheckReport {
        ReleaseCheckReport::of(
            "q".to_string(),
            "default".to_string(),
            ReleaseCheck {
                check_id: uuid::Uuid::nil(),
                version_id: "release-2".to_string(),
                created_at: chrono::Utc::now(),
                runs,
            },
        )
    }

    fn divergence(step_id: &str, entry_id: i64) -> serde_json::Value {
        serde_json::json!({
            "kind": "task type",
            "stepId": step_id,
            "entryId": entry_id,
            "description": "the code schedules a different task",
            "expected": "charge",
            "actual": "reserve",
        })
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
        let proto = report.into_proto();
        assert_eq!(proto.runs[0].failure, "boom");
        assert_eq!(proto.runs[0].verdict(), ReleaseRunVerdict::Failed);
    }

    #[test]
    fn runs_diverging_at_the_same_call_are_grouped_largest_first() {
        let report = report(vec![
            run("a", Some("diverged"), Some(divergence("3", 4))),
            run("b", Some("diverged"), Some(divergence("7", 9))),
            // The same change, met at another position in this run's history.
            run("c", Some("diverged"), Some(divergence("7", 12))),
            run("d", Some("replays"), None),
        ]);
        assert!(!report.safe);
        assert_eq!(report.counts.diverged, 3);
        assert_eq!(report.divergences.len(), 2);
        assert_eq!(report.divergences[0].divergence.step_id, "7");
        assert_eq!(report.divergences[0].divergence.entry_id, 9);
        assert_eq!(report.divergences[0].runs, 2);
        assert_eq!(report.divergences[0].example_execution_ids, vec!["b", "c"]);
        assert_eq!(report.divergences[1].divergence.step_id, "3");

        let proto = report.into_proto();
        assert_eq!(proto.divergences[0].runs, 2);
        let diverged = proto
            .runs
            .iter()
            .find(|run| run.execution_id == "c")
            .unwrap();
        assert_eq!(diverged.verdict(), ReleaseRunVerdict::Diverged);
        assert_eq!(diverged.divergence.as_ref().unwrap().entry_id, 12);
    }
}
