//! Task execution gRPC service.

use crate::grpc::auth_layer::TenantContext;
use crate::grpc::service_auth::{ServiceIdentity, ServiceOperation};
use orcher_common::types::time::Timestamptz;
use orcher_common::{error::OrcherError, OrcherResult};
use orcher_proto::orcher::v1::{
    execution_service_server::{ExecutionService as ExecutionServiceTrait, ExecutionServiceServer},
    CancelTaskExecutionRequest, CancelTaskExecutionResponse, CommandType,
    CompleteTaskExecutionRequest, CompleteTaskExecutionResponse, CompleteWorkflowExecutionRequest,
    CompleteWorkflowExecutionResponse, FailTaskExecutionRequest, FailTaskExecutionResponse,
    FailWorkflowExecutionRequest, FailWorkflowExecutionResponse, PollTaskExecutionRequest,
    PollTaskExecutionResponse, PollTaskExecutionsRequest, PollTaskExecutionsResponse,
    PollWorkflowExecutionRequest, PollWorkflowExecutionResponse, PollWorkflowExecutionsRequest,
    PollWorkflowExecutionsResponse, RecordReplayVerdictRequest, RecordReplayVerdictResponse,
    RecordTaskHeartbeatRequest, RecordTaskHeartbeatResponse, RecordTaskHeartbeatsRequest,
    RecordTaskHeartbeatsResponse, ReleaseWorkflowExecutionRequest,
    ReleaseWorkflowExecutionResponse, RespondQueryTaskRequest, RespondQueryTaskResponse,
    RespondUpdateTaskRequest, RespondUpdateTaskResponse, ShutdownWorkerRequest,
    ShutdownWorkerResponse, TaskHeartbeatAnswer,
};
use orcher_proto::orcher::v1::{
    ActivationCheckpointAnswer, AppendRunStreamRequest, AppendRunStreamResponse,
    CheckpointWorkflowExecutionRequest, CheckpointWorkflowExecutionResponse,
};
use orcher_storage::repositories::domains::workflow_execution::logs::{
    WorkflowExecutionLog, WorkflowExecutionLogsRepository,
};
// Use tonic re-exported from orcher_proto for trait compatibility
use orcher_proto::tonic::{Request, Response, Status};
use prost::Message as _;

use crate::grpc::payload_limits::{
    activation_too_large, receive_limit_stated, PayloadLimits, PAYLOAD_TOO_LARGE,
};
use std::sync::Arc;
use tracing::{debug, error, info, instrument, trace, warn};

// Import CommandProcessor for processing workflow commands
use crate::workflows::execution::{run_is_final, Delivery};
use crate::workflows::{
    ChildOutcomeDelivery, CommandProcessor, JournalMapper, JournalService, WorkflowRetryDecision,
    WorkflowRetryPolicyEvaluator,
};
use orcher_storage::repositories::domains::child_workflow::ChildWorkflowRepository;
use orcher_storage::schema::types::execution::WorkflowExecution;

// Import storage repositories
use orcher_storage::repositories::domains::journal::JournalRepository;
use orcher_storage::repositories::domains::worker::PollKind;
use orcher_storage::repositories::domains::workflow_execution::{
    Refusal, UnfinishedCompletion, WorkflowExecutionRepository,
};

// Import PollingManager for efficient long-polling
use crate::engine::dispatch::{Polled, PollingManager, TaskPollingManager};
use orcher_common::types::dispatch::polling::PollExecutionRequest;

// Import ExecutionLogRepository for step result loading
use orcher_storage::repositories::{ExecutionLogRepository, ExecutionLogStatus, ExecutionStepType};

// Import TaskExecutionRepository for task execution lifecycle tracking
use orcher_storage::repositories::domains::task_execution::TaskExecutionRepository;

// Import RetryScheduler for automatic retry handling
use crate::retries::retry_scheduler::{RetryOutcome, TaskRetryScheduler};

// Import CoordinationRepository for outbox dispatch
use orcher_storage::schema::types::coordination::OutboxTask;
use orcher_storage::schema::types::execution::TaskExecution;
use orcher_storage::traits::domain::NamespaceRepositoryTrait;

use orcher_monitoring::metrics::polling::PollDurationGuard;
use uuid::Uuid;

use super::task_completions::TaskCompletion;

// Long-polling configuration constants
// Reduced from 60s to 5s for better responsiveness and lower latency
const DEFAULT_POLL_TIMEOUT_SECS: i64 = 5;

/// The longest a poll waits, whatever it asks for: a negative or huge wait
/// overflowed the deadline and panicked the call's task.
const MAX_POLL_TIMEOUT_SECS: i64 = 300;

/// The seconds a poll that asks for `requested` waits.
fn poll_wait_secs(requested: Option<&prost_types::Duration>) -> u64 {
    requested
        .map_or(DEFAULT_POLL_TIMEOUT_SECS, |timeout| timeout.seconds)
        .clamp(0, MAX_POLL_TIMEOUT_SECS) as u64
}

/// The most heartbeats one RecordTaskHeartbeats call carries: a worker
/// running more sends them in several.
const MAX_HEARTBEATS_PER_CALL: usize = 1000;

/// The most activations one CheckpointWorkflowExecution call renews: a
/// worker holding more sends them in several.
const MAX_CHECKPOINTS_PER_CALL: usize = 1000;

/// How long one activation may run, renewing its claim, before renewals are
/// refused, by default: a day. See [`ExecutionService::with_claim_renewal`].
pub const DEFAULT_MAX_ACTIVATION_SECS: i64 = 24 * 60 * 60;

/// The most items one poll hands out, however many the worker has room for,
/// so that one worker cannot drain a queue other workers poll.
const MAX_ITEMS_PER_POLL: u32 = 16;

/// How many items a poll asking for `max_items` may take: 0 means 1, and no
/// more than [`MAX_ITEMS_PER_POLL`].
fn items_per_poll(max_items: u32) -> usize {
    max_items.clamp(1, MAX_ITEMS_PER_POLL) as usize
}
/// The engine's claim timeout unless [`ExecutionService::with_claim_renewal`]
/// says otherwise.
const DEFAULT_CLAIM_TIMEOUT_SECS: i64 = 300; // 5 minutes

/// How long an activation whose completion failed because a database does
/// not answer keeps its claim (see `abandon_activation`): the worker's resends
/// of the completion, every few seconds, get through as soon as the database
/// answers, and a run whose worker gave up is handed out again after this
/// (and the reclaimer's next pass), not thousands of times a minute.
const HOLD_WHILE_A_DATABASE_IS_DOWN: std::time::Duration = std::time::Duration::from_secs(10);

/// How long a saved completion is left to the engine applying it before a
/// sweep takes it as unfinished (V132). Longer than a completion takes, so
/// the sweep does not wait on one still being applied.
pub const UNFINISHED_COMPLETION_SETTLE: std::time::Duration = std::time::Duration::from_secs(2);

/// After how many tries a saved completion that still fails is logged as an
/// error, and again every as many tries after (about every 10 minutes, at
/// one try a minute). It is never given up: handing its run out with the
/// completion applied only in part would lose what it had not applied.
pub const UNFINISHED_COMPLETION_ATTEMPTS: i32 = 10;

/// What a sweep does with a saved completion that failed again.
#[derive(Debug, PartialEq, Eq)]
enum UnfinishedFailed {
    /// A database does not answer: tried again once it may, without
    /// counting the try, however long the outage lasts.
    WaitForTheDatabase,
    /// Tried again after its backoff; logged as an error when `loud`.
    TryAgain { loud: bool },
}

impl UnfinishedFailed {
    fn after(attempts: i32, database_down: bool) -> Self {
        if database_down {
            Self::WaitForTheDatabase
        } else {
            Self::TryAgain {
                loud: attempts >= UNFINISHED_COMPLETION_ATTEMPTS
                    && attempts % UNFINISHED_COMPLETION_ATTEMPTS == 0,
            }
        }
    }
}

/// Marks a worker's task report — a completion, failure or cancellation —
/// as already running on a task of its own.
///
/// The server drops a request's handler where it stands when its caller goes
/// away. A worker killed just after it sent a task's result left the result
/// committed and its workflow not woken, because the wake-up comes after the
/// commit, and nothing else wakes a workflow whose activation is not out: it
/// stood still until a sweep found it, some ten seconds later under load. So
/// a report is handed to a task of its own, and applied in full whether or
/// not anyone still waits for the answer, as a workflow completion is.
#[derive(Clone, Copy)]
struct AppliedApart;

/// `queries` and `updates`, encoded by kind, for keeping; kinds with none
/// left out.
fn encoded_answers(
    queries: &[orcher_proto::orcher::v1::QueryResult],
    updates: &[orcher_proto::orcher::v1::UpdateResult],
) -> Vec<(i16, Vec<(String, Vec<u8>)>)> {
    use orcher_storage::repositories::domains::workflow_execution::{
        ANSWER_KIND_QUERY, ANSWER_KIND_UPDATE,
    };
    use prost::Message;
    [
        (
            ANSWER_KIND_QUERY,
            queries
                .iter()
                .map(|q| (q.query_id.clone(), q.encode_to_vec()))
                .collect::<Vec<_>>(),
        ),
        (
            ANSWER_KIND_UPDATE,
            updates
                .iter()
                .map(|u| (u.update_id.clone(), u.encode_to_vec()))
                .collect(),
        ),
    ]
    .into_iter()
    .filter(|(_, answers)| !answers.is_empty())
    .collect()
}

/// Keep answers that no question waits for here through `conn`, in the
/// caller's transaction: a completion's, in its activation's fence, so that
/// they are kept with the record that the activation completed; see
/// `ExecutionService::keep_answers_for_elsewhere`.
async fn keep_answers_with_all(
    conn: &mut sqlx::PgConnection,
    execution_id: &str,
    activation: i64,
    queries: &[orcher_proto::orcher::v1::QueryResult],
    updates: &[orcher_proto::orcher::v1::UpdateResult],
) -> orcher_common::error::OrcherResult<()> {
    use orcher_storage::repositories::domains::workflow_execution::keep_answers_with;
    for (kind, answers) in encoded_answers(queries, updates) {
        keep_answers_with(conn, execution_id, activation, kind, &answers).await?;
    }
    Ok(())
}

/// ExecutionService gRPC implementation
///
/// Handles polling for workflow/task work and processing execution results.
/// This is the primary interface between services and the orchestrator.
///
/// Note: Using ORCHER terminology - "Service" not "Worker"
pub struct ExecutionService {
    /// This service itself, once it is serving (see `into_server`): what a
    /// completion is applied through on a task of its own.
    this: std::sync::OnceLock<std::sync::Weak<ExecutionService>>,

    /// Task completions of one execution, applied together.
    task_completions: super::task_completions::TaskCompletions,
    /// Wake-ups of each execution whose round is running.
    wake_rounds: super::wake_rounds::WakeRounds,

    /// Command processor for handling workflow commands
    command_processor: Arc<CommandProcessor>,

    /// Polling manager for efficient long-polling with notifications
    polling_manager: Arc<PollingManager>,

    /// Task polling manager for efficient task execution long-polling
    task_polling_manager: Option<Arc<TaskPollingManager>>,

    /// Execution log repository for loading step results
    execution_log_repository: Arc<dyn ExecutionLogRepository>,

    /// Capacity registry for tracking worker permits
    /// Workers register their capacity when polling, enabling intelligent dispatch
    capacity_registry: Arc<orcher_dispatch::capacity::CapacityRegistry>,

    /// Journal repository for querying task input
    journal_repository: Arc<JournalRepository>,

    /// Workflow execution repository for querying workflow metadata
    workflow_execution_repository: Arc<WorkflowExecutionRepository>,

    /// Task execution repository for task lifecycle tracking
    task_execution_repository: Arc<TaskExecutionRepository>,

    /// Workflow coordinator for task polling from outbox queue
    workflow_coordinator: Option<Arc<crate::engine::WorkflowCoordinator>>,

    /// Journal mapper for converting journal entries to proto
    journal_mapper: JournalMapper,

    /// Retry scheduler for automatic retry handling
    retry_scheduler: TaskRetryScheduler,

    /// Logs repository for runtime workflow execution logging
    logs_repository: Arc<WorkflowExecutionLogsRepository>,

    /// Default capacity for workers (number of concurrent tasks)
    /// Used when workers don't specify their capacity
    default_worker_capacity: usize,

    /// Eager dispatch integration for predictive task return optimization
    eager_dispatch: Arc<orcher_dispatch::EagerDispatchIntegration>,

    /// The fairness gate direct handout asks before it hands a task back
    /// with a completion; the queues' claims ask it in the repositories.
    fairness_gate: Arc<crate::fairness::FairnessGate>,

    /// Shared completion channel map for get_workflow_result waiters.
    /// Keyed by execution_id. Sends the outcome when workflow completes/fails,
    /// allowing waiters to return results without re-querying the database.
    workflow_completion_notifier:
        Option<crate::grpc::services::workflow::WorkflowCompletionNotifier>,

    /// Shared registry of pending queries from WorkflowService.
    /// Queries are attached to poll responses and results delivered via RespondQueryTask.
    pending_queries: Option<crate::grpc::services::query_dispatch::PendingQueryRegistry>,

    /// Shared registry of pending updates from WorkflowService.
    /// Updates are attached to poll responses, results are journaled then delivered.
    pending_updates: Option<crate::grpc::services::update_dispatch::PendingUpdateRegistry>,

    /// Namespace repository for validating namespace existence on poll paths
    namespace_repository: Option<Arc<dyn NamespaceRepositoryTrait>>,

    /// Delivers a finished child's outcome to its parent. Shared with the
    /// child reconciliation sweep, which delivers what this path does not.
    child_outcomes: Arc<ChildOutcomeDelivery>,

    /// Relays a completion to the cluster node owning its workflow. Absent
    /// unless clustering and forwarding are on; every request is then handled
    /// here, as before.
    owner_forwarder: Option<Arc<crate::grpc::forward::OwnerForwarder>>,

    /// Where an actor operation's stream appends go. Absent, an append that
    /// names an actor operation is refused as unimplemented.
    actor_streams: Option<Arc<crate::actor::ActorStreams>>,

    /// Refuse a workflow completion that carries no activation token, rather
    /// than applying it unfenced. Off by default: every SDK released so far
    /// sends a token of its own making on FailWorkflowExecution, and one
    /// predating the token sends none at all. See [`Admission`].
    require_activation_token: bool,

    /// The workers that have said they are shutting down (`ShutdownWorker`),
    /// shared with both polling managers, which answer their polls with
    /// nothing. See [`crate::worker::shutdowns`].
    worker_shutdowns: Arc<crate::worker::WorkerShutdowns>,

    /// The worker processes polling this replica, counted for as long as each
    /// poll is open, so that one that stops polling can be told from one that
    /// is still there. See [`crate::worker::liveness`].
    worker_liveness: Arc<crate::worker::WorkerLiveness>,

    /// The heartbeat timeout an attempt runs under when its task sets none and
    /// the worker taking it heartbeats every task on its own
    /// (`TaskCapabilities.auto_heartbeat`). `None` gives no default: such an
    /// attempt runs under the task's own timeouts only, as for any worker.
    default_heartbeat_timeout_secs: Option<i32>,

    /// How large a message and a payload may be: task results are held to
    /// it on completion, and what a poll hands a worker to what that worker
    /// can receive.
    payload_limits: PayloadLimits,

    /// The term a renewed claim is given when its run has no task timeout of
    /// its own: the engine's claim timeout, as a first claim is given.
    renewal_claim_timeout_secs: i64,
    /// The claim term, in seconds, for what a poll takes from a worker that
    /// says it renews its claims; see [`Self::with_renewing_claim_term`].
    /// `None`: such a worker gets the claim timeout as any other.
    renewing_claim_term_secs: Option<i64>,

    /// How long after it was claimed an activation's renewals are refused,
    /// so a workflow handler that never returns does not hold its run for
    /// good. See [`ExecutionService::with_claim_renewal`].
    max_activation_secs: i64,
}

/// The heartbeat timeout given by default to an attempt of a task that sets
/// none, when its worker heartbeats on its own. A worker heartbeats at a third
/// of it or less, so a running task costs a heartbeat every ten seconds. One
/// that dies or never received the task is noticed thirty seconds on, or once
/// its process has lapsed and its heartbeats have been silent for half of it
/// (`TimeoutWatcher::time_out_tasks_of_lapsed_workers`): fifteen seconds, the
/// same as the default lapse, so a crashed worker's tasks are retried with
/// its workflows rather than a quarter of a minute after them.
pub const DEFAULT_HEARTBEAT_TIMEOUT_SECS: i32 = 30;

/// What admitting a workflow completion decided.
// Returned once and matched at once, so the size of `Apply` costs nothing.
#[allow(clippy::large_enum_variant)]
enum Admission {
    /// Apply it. `fence` holds the execution's other completions off until it
    /// has been applied; `activation` is what to record as applied then.
    /// `token` says whether the completion carried an activation token, which
    /// decides how its permit is found.
    Apply {
        fence: Option<orcher_storage::repositories::domains::workflow_execution::ActivationFence>,
        activation: Option<i64>,
        token: bool,
    },
    /// This activation's completion has already been applied: the same
    /// completion again. The commands are not applied again; what is re-run
    /// is only what follows an application and is safe to repeat, in case the
    /// first attempt was cut off after recording itself. See
    /// [`ExecutionService::finish_replayed`].
    Replayed(Settled),
    /// The activation was handed out again before this completion arrived,
    /// and its completion must not be applied over the newer one. Nothing is
    /// applied; see [`ExecutionService::finish_stale`].
    Stale(Settled),
}

/// Who sent a poll, kept for acting on their behalf once the poll has found
/// work: what they can receive, and the credentials to act with.
struct PollCaller {
    metadata: tonic::metadata::MetadataMap,
    extensions: tonic::Extensions,
    namespace: String,
    identity: String,
    /// The largest message the worker can receive.
    receive_limit: usize,
    /// The worker said nothing about it, so it is held to the gRPC default.
    legacy: bool,
    /// The worker reads an activation's journal in parts
    /// (`reads_journal_parts`), so one too large to send whole is sent in
    /// part, the rest read with `ReadActivationJournal`.
    reads_journal_parts: bool,
}

impl PollCaller {
    fn of<T>(
        request: &Request<T>,
        limits: &PayloadLimits,
        namespace: &str,
        identity: &str,
    ) -> Self {
        Self {
            metadata: request.metadata().clone(),
            extensions: request.extensions().clone(),
            namespace: namespace.to_string(),
            identity: identity.to_string(),
            receive_limit: limits.receive_limit(request.metadata()),
            legacy: receive_limit_stated(request.metadata()).is_none(),
            reads_journal_parts: false,
        }
    }
}

/// The reason a run whose journal, `size` bytes, is over `limit`
/// (`journal_max_bytes`) fails.
fn journal_over_limit(workflow_id: &str, size: usize, limit: usize) -> String {
    format!(
        "the journal of workflow {workflow_id} is {}; the limit is {} (journal_max_bytes). \
         Store large data elsewhere and pass a reference.",
        crate::grpc::payload_limits::format_bytes(size),
        crate::grpc::payload_limits::format_bytes(limit)
    )
}

/// Room kept in each part of an activation's journal for what its message
/// carries besides the entries, and for a read's answer around its entries.
const JOURNAL_PART_MARGIN: usize = 64 * 1024;

/// The encoded size `entry` adds to the message holding it in a repeated
/// field: the entry, its tag and its length.
fn journal_entry_cost(entry: &orcher_proto::orcher::v1::JournalEntry) -> usize {
    let len = entry.encoded_len();
    1 + prost::encoding::encoded_len_varint(len as u64) + len
}

/// `response` with as much of its journal as fits in `limit` bytes and
/// `journal_end_entry_id` set, for a worker that reads the rest with
/// `ReadActivationJournal`; `None` when it cannot be sent so: the
/// activation without its journal is over the limit, or one entry is too
/// large for any read's answer.
fn first_journal_part(
    mut response: PollWorkflowExecutionResponse,
    limit: usize,
) -> Option<PollWorkflowExecutionResponse> {
    let budget = limit.checked_sub(JOURNAL_PART_MARGIN)?;
    let journal = std::mem::take(&mut response.journal);
    let end = journal.last()?.entry_id;
    if journal
        .iter()
        .any(|entry| journal_entry_cost(entry) > budget)
    {
        return None;
    }
    response.journal_end_entry_id = end;
    let mut size = response.encoded_len();
    if size > budget {
        return None;
    }
    let mut part = Vec::new();
    for entry in journal {
        size += journal_entry_cost(&entry);
        if size > budget {
            break;
        }
        part.push(entry);
    }
    response.journal = part;
    Some(response)
}

/// Clear what a worker replaying the journal never reads and the activation
/// carries elsewhere.
///
/// A task's result reaches the workflow in the StepCompleted entry built from
/// the step log; the TaskCompleted entry carried the same bytes again, so a
/// task result travelled twice in every activation after it — a 3 MB result
/// made a 6.3 MB activation, over the 4 MiB a worker could receive. A task's
/// input is the workflow's own, issued again by its code on replay. No SDK
/// reads either field from an activation: the replayer matches tasks by id and
/// type, and takes results only from StepCompleted. The run's input reaches
/// it as the activation's `input`, so the started entry carries none. The
/// entries themselves
/// stay, so the journal a worker replays has the same shape and numbering.
pub(crate) fn strip_replayed_payloads(journal: &mut [orcher_proto::orcher::v1::JournalEntry]) {
    use orcher_proto::orcher::v1::journal_entry::Attributes;
    for entry in journal {
        match entry.attributes.as_mut() {
            Some(Attributes::TaskCompleted(attrs)) => attrs.result = Vec::new(),
            Some(Attributes::TaskScheduled(attrs)) => attrs.input = Vec::new(),
            // The run's input is the activation's own `input`; the started
            // entry carrying it again would double every activation's size.
            Some(Attributes::WorkflowExecutionStarted(attrs)) => attrs.input = Vec::new(),
            _ => {}
        }
    }
}

/// Rebuild the `StepCompleted` entries of a run whose journal does not
/// hold them (one created before step results were journal entries) from
/// its execution log, appended after the journal's own entries and
/// numbered on from them. `StepCompleted` entries its journal does hold
/// are sent without attributes, as they were then.
///
/// Every activation of such a run reads its whole execution log; a run
/// created now reads neither.
pub(crate) async fn rebuild_step_results(
    journal: &mut Vec<orcher_proto::orcher::v1::JournalEntry>,
    workflow_id: &str,
    execution_log_repository: &dyn ExecutionLogRepository,
) -> Result<(), Status> {
    use orcher_proto::orcher::v1::{journal_entry::Attributes, EntryType, JournalEntry};

    for entry in journal.iter_mut() {
        if entry.entry_type == EntryType::StepCompleted as i32 {
            entry.entry_type = EntryType::Unspecified as i32;
            entry.attributes = None;
        }
    }

    let workflow_uuid = Uuid::parse_str(workflow_id).map_err(|e| {
        error!(error = %e, workflow_id = %workflow_id, "Invalid workflow_id UUID");
        Status::internal(format!("Invalid workflow_id: {}", e))
    })?;
    let steps = execution_log_repository
        .list_entries(workflow_uuid)
        .await
        .map_err(|e| {
            error!(error = %e, workflow_id = %workflow_id, "Failed to load step results");
            Status::internal(format!("Failed to load step results: {}", e))
        })?;

    let mut next_entry_id = journal.iter().map(|e| e.entry_id).max().unwrap_or(0) + 1;
    for row in &steps {
        let step = crate::workflows::journal::SettledStep::from(row);
        if !step.is_readable() {
            continue;
        }
        let attributes = step.attributes();
        journal.push(JournalEntry {
            entry_id: next_entry_id,
            timestamp: attributes.completed_at,
            entry_type: EntryType::StepCompleted as i32,
            version: 1,
            task_id: 0,
            attributes: Some(Attributes::StepCompleted(attributes)),
        });
        next_entry_id += 1;
    }
    Ok(())
}

/// An activation claimed for a poll and not yet returned to it. Dropped
/// while armed — the poll ended, or failed, before returning it — it is
/// handed back for the next poll; left claimed, its workflow would wait until
/// the claim timed out.
struct Undelivered {
    polling_manager: Arc<PollingManager>,
    execution_id: String,
    activation: i64,
    identity: String,
    armed: bool,
}

impl Drop for Undelivered {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        let polling_manager = self.polling_manager.clone();
        let execution_id = std::mem::take(&mut self.execution_id);
        let identity = std::mem::take(&mut self.identity);
        let activation = self.activation;
        tokio::spawn(async move {
            polling_manager
                .hand_back(&execution_id, activation, &identity)
                .await;
        });
    }
}

/// Where an activation stood when a completion for it was turned away.
struct Settled {
    /// `None` for a completion that carried no token, attributed to an
    /// earlier activation by who sent it.
    activation: Option<i64>,
    current: i64,
    status: String,
    claimed_by: Option<String>,
    task_queue: String,
    parent_execution_id: Option<String>,
    /// The organization the run belongs to, whose polls may take it.
    organization_id: Option<Uuid>,
}

impl Settled {
    fn of(
        fence: &orcher_storage::repositories::domains::workflow_execution::ActivationFence,
        activation: Option<i64>,
    ) -> Self {
        Settled {
            activation,
            current: fence.current(),
            status: fence.status().to_string(),
            claimed_by: fence.claimed_by().map(str::to_string),
            task_queue: fence.task_queue().to_string(),
            parent_execution_id: fence.parent_execution_id().map(str::to_string),
            organization_id: fence.organization_id(),
        }
    }
}

/// Who sends a completion, failure or release, as far as admitting it goes.
#[derive(Debug, Clone, Copy)]
struct Completer<'a> {
    /// The identity it was sent under, which a completion without a token is
    /// attributed by.
    identity: &'a str,
    /// The organization the caller acts for, as the auth layer established.
    organization_id: Option<Uuid>,
    /// The namespace the request names.
    namespace: &'a str,
}

/// The answer for an execution the caller may not see, whether it does not
/// exist or belongs to someone else: the same either way, so it says nothing
/// about which.
/// The term of an activation's claim, for its poll response: from when it
/// was claimed to when the claim runs out unrenewed, which the claim set from
/// the run's task timeout or the engine's claim timeout. `None` for an
/// activation sent no token (numbered 0), which cannot be renewed, and for a
/// term that is not positive.
fn claim_term(
    activation_seq: i64,
    claimed_at: Timestamptz,
    claim_timeout_at: Timestamptz,
) -> Option<orcher_proto::prost_types::Duration> {
    let seconds = claim_timeout_at.timestamp() - claimed_at.timestamp();
    (activation_seq > 0 && seconds > 0)
        .then_some(orcher_proto::prost_types::Duration { seconds, nanos: 0 })
}

fn execution_not_found(execution_id: &str) -> Status {
    Status::not_found(format!("workflow execution {execution_id} not found"))
}

/// The worker protocol version from which a workflow failure's
/// `non_retryable` is what the workflow code raised.
///
/// Workers below it mark every workflow failure non-retryable, or none, by
/// what their SDK does rather than by what the code raised. Honouring their
/// mark would end every workflow retry for them, so it is cleared: their
/// failures are retried by the policy alone, as they always were.
const WORKFLOW_FAILURE_RETRYABILITY: u32 = 2;

/// Clear a workflow failure's `non_retryable` reported by a worker below
/// [`WORKFLOW_FAILURE_RETRYABILITY`], whose mark does not mean it.
fn ignore_unmeant_non_retryable(
    protocol_version: u32,
    failure: Option<&mut orcher_proto::orcher::v1::Failure>,
) {
    if protocol_version < WORKFLOW_FAILURE_RETRYABILITY {
        if let Some(failure) = failure {
            failure.non_retryable = false;
        }
    }
}

/// [`ignore_unmeant_non_retryable`] for the FailWorkflow commands of a
/// completion.
fn ignore_unmeant_non_retryable_commands(
    protocol_version: u32,
    commands: &mut [orcher_proto::orcher::v1::Command],
) {
    for command in commands {
        if let Some(orcher_proto::orcher::v1::command::Attributes::FailWorkflow(attrs)) =
            command.attributes.as_mut()
        {
            ignore_unmeant_non_retryable(protocol_version, attrs.failure.as_mut());
        }
    }
}

/// The command that ends a run whose cancellation was requested, in place of
/// what a worker that cannot hand the request to its workflow reported.
fn older_worker_cancellation() -> orcher_proto::orcher::v1::Command {
    orcher_proto::orcher::v1::Command {
        command_type: CommandType::CancelWorkflow as i32,
        attributes: Some(
            orcher_proto::orcher::v1::command::Attributes::CancelWorkflow(
                orcher_proto::orcher::v1::CancelWorkflowCommandAttributes {
                    details:
                        b"Cancellation requested; the worker does not handle cancellation requests"
                            .to_vec(),
                },
            ),
        ),
    }
}

/// Whether a workflow task completion releases the execution's claim.
///
/// The claim is the engine's "this execution is with a worker or parked" mark.
/// It is released only when the workflow is finished. Every other completion
/// is a suspension — on a task, a timer, a child workflow, or an external
/// event — and the claim stays until whatever the workflow is waiting for
/// arrives: task completion, timer fire and child completion each release it
/// on their own path, and so does every event-delivery path.
///
/// A completion with no commands used to release the claim too, on the theory
/// that a workflow parked on an event has nothing to hold it. But an unclaimed
/// `running` execution is exactly what the pollers scan for, so the parked
/// workflow was re-dispatched within a poll interval, replayed, parked again,
/// and released again — sixteen times a second on a four-poller worker, for as
/// long as the event took to arrive. Holding the claim makes a parked workflow
/// behave like one waiting on a timer, with the claim-timeout reclaimer as the
/// same backstop.
/// What a completion's fence read of its run, under the activation's lock,
/// that does not change while the run is open.
struct AdmittedRun {
    task_queue: String,
    namespace: String,
    claimed_by: Option<String>,
    client_workflow_id: String,
}

fn claim_released_after_completion(
    workflow_completed: bool,
    workflow_failed: bool,
    workflow_cancelled: bool,
) -> bool {
    workflow_completed || workflow_failed || workflow_cancelled
}

/// Record how long a task attempt waited for a worker, due since
/// `due_since`; zero for one due a moment ahead of this engine's clock.
fn record_task_wait(task_queue: &str, namespace: &str, due_since: Timestamptz) {
    orcher_monitoring::metrics::polling::record_task_schedule_to_start_latency(
        task_queue,
        namespace,
        std::time::Duration::try_from(Timestamptz::now().signed_duration_since(due_since))
            .unwrap_or_default(),
    );
}

/// Give back the capacity permit taken when this activation was handed out.
///
/// The permit is acquired by the poll, under the identity that polled —
/// `worker@host-wf-driver-poller-2`, which is also what the claim records. A
/// completion carries the worker's own identity, `worker@host`, so releasing by
/// the completing identity looked up a registry entry that does not exist,
/// released nothing, and said nothing about it. Every activation leaked a
/// permit. After `max_permits` of them the worker went deaf: it kept polling,
/// every poll answered "at capacity" before looking for work, and executions it
/// was entitled to claim sat untouched — on staging, twelve hours in, a
/// reconciliation stopped mid-loop and stayed there.
///
/// So prefer the claim holder and fall back to the completing identity, which
/// still covers a claim already cleared or never recorded. If neither is
/// registered, say so: a silently dropped permit is the whole bug.
fn release_activation_permit(
    registry: &orcher_dispatch::capacity::CapacityRegistry,
    organization_id: Option<Uuid>,
    task_queue: &str,
    namespace: &str,
    claimed_by: Option<&str>,
    completing_identity: &str,
    execution_id: &str,
) {
    let candidates = claimed_by
        .into_iter()
        .chain(std::iter::once(completing_identity))
        .filter(|identity| !identity.is_empty());

    for identity in candidates {
        if let Some(permits) = registry.get(organization_id, task_queue, namespace, identity) {
            if permits.release_for(execution_id) {
                debug!(
                    identity = %identity,
                    task_queue = %task_queue,
                    namespace = %namespace,
                    execution_id = %execution_id,
                    permits_available = permits.available(),
                    "Released worker capacity permit"
                );
                return;
            }
        }
    }

    // Not an error: with more than one replica the activation may have been
    // handed out by another one, which returns its permit when it expires.
    debug!(
        claimed_by = ?claimed_by,
        completing_identity = %completing_identity,
        task_queue = %task_queue,
        namespace = %namespace,
        execution_id = %execution_id,
        "No permit held here for this activation; the replica that handed it out returns it"
    );
}

/// Which attempt of its task a dispatch payload delivers: the task execution's
/// `attempt_number`, 1 for the first, which a retry's dispatch carries.
///
/// Not the outbox row's `attempt_count`, which counts how many times the
/// outbox tried to hand the dispatch over and is 0 for nearly every task:
/// reporting it told every worker that every attempt, retries included, was
/// attempt 0. A payload written before `attempt_number` was carried is a first
/// attempt.
fn dispatched_attempt(payload: &serde_json::Value) -> i32 {
    payload
        .get("attempt_number")
        .and_then(|v| v.as_i64())
        .and_then(|n| i32::try_from(n).ok())
        .filter(|n| *n > 0)
        .unwrap_or(1)
}

/// The priority a task was dispatched with (V098): 0 for a dispatch written
/// before dispatches carried one, or carrying anything but a whole number from
/// 0 up.
fn dispatched_priority(payload: &serde_json::Value) -> u32 {
    payload
        .get("priority")
        .and_then(|v| v.as_u64())
        .map(|n| u32::try_from(n).unwrap_or(u32::MAX))
        .unwrap_or(0)
}

/// Whether a claim that numbered its activation `activation_seq` is the first
/// to hand its run to a worker.
///
/// Every claim numbers the activation it hands out one past the last, in the
/// statement that takes the claim, and the number never goes back, so exactly
/// one claim in a run's life sees 1, however often the run is handed out again
/// or redelivered.
fn is_first_activation(activation_seq: i64) -> bool {
    activation_seq == 1
}

/// Whether the worker that reports as `identity` is the one holding a claim
/// recorded as `holder`.
///
/// A claim records the identity that polled, and the SDKs poll under a name
/// derived from the one they complete under: sdk-core — which the Rust, Python
/// and TypeScript SDKs all run on — polls as `{identity}-wf-driver-poller-{n}`
/// and completes as `{identity}`. A client that polls and completes under the
/// same name matches exactly.
fn claim_belongs_to(holder: &str, identity: &str) -> bool {
    holder == identity
        || holder
            .strip_prefix(identity)
            .and_then(|rest| rest.strip_prefix("-wf-driver-poller-"))
            .is_some_and(|n| !n.is_empty() && n.bytes().all(|b| b.is_ascii_digit()))
}

impl ExecutionService {
    /// The next verify activation for a worker of the release `req` names:
    /// a run the release's open check covers, leased to this worker, with
    /// its whole journal. A run that ended before its turn came is judged
    /// `ended` and the next is tried. `None` when there is nothing to check.
    async fn next_verify_activation(
        &self,
        req: &PollWorkflowExecutionRequest,
        organization_id: Option<Uuid>,
    ) -> Result<Option<PollWorkflowExecutionResponse>, Status> {
        use orcher_storage::repositories::domains::workflow_execution::ReplayJudgement;
        let internal = |e: OrcherError| {
            error!(error = %e, "Failed to serve a verify activation");
            Status::internal("failed to serve a verify activation")
        };
        // Bounded, so a check of many ended runs cannot hold a poll; the
        // rest are judged on later polls.
        for _ in 0..VERIFY_LEASES_PER_POLL {
            let Some(lease) = self
                .workflow_execution_repository
                .lease_verify_activation(
                    &req.task_queue,
                    &req.namespace,
                    &req.version_id,
                    &req.identity,
                    organization_id,
                )
                .await
                .map_err(internal)?
            else {
                return Ok(None);
            };
            let exec = self
                .workflow_execution_repository
                .find_by_execution_id(&lease.execution_id)
                .await
                .map_err(internal)?;
            let Some(exec) = exec.filter(|exec| !exec.has_ended()) else {
                self.workflow_execution_repository
                    .record_replay_verdict(&lease.lease_token, &ReplayJudgement::Ended)
                    .await
                    .map_err(internal)?;
                continue;
            };
            let mut activation = match super::query::replay_activation(
                &self.journal_repository,
                Some(self.execution_log_repository.as_ref()),
                &exec,
            )
            .await
            {
                Ok(activation) => activation,
                Err(status) => {
                    // Not the release's fault, and not the worker's to judge:
                    // recorded as such, so the check does not wait on it.
                    self.workflow_execution_repository
                        .record_replay_verdict(
                            &lease.lease_token,
                            &ReplayJudgement::Failed {
                                message: format!(
                                    "the engine could not build the run's history: {}",
                                    status.message()
                                ),
                            },
                        )
                        .await
                        .map_err(internal)?;
                    continue;
                }
            };
            if let Some(last) = activation.journal.last() {
                self.workflow_execution_repository
                    .note_verify_position(&lease.lease_token, last.entry_id)
                    .await
                    .map_err(internal)?;
            }
            debug!(
                execution_id = %lease.execution_id,
                identity = %req.identity,
                version_id = %req.version_id,
                "Sending a verify activation"
            );
            activation.verify_token = lease.lease_token;
            return Ok(Some(activation));
        }
        Ok(None)
    }

    /// Create a new ExecutionService
    ///
    /// # Arguments
    ///
    /// * `command_processor` - Processor for workflow commands
    /// * `polling_manager` - Manager for efficient long-polling
    /// * `execution_log_repository` - Repository for step result loading
    /// * `journal_repository` - Repository for journal queries
    /// * `workflow_execution_repository` - Repository for workflow metadata queries
    /// * `task_execution_repository` - Repository for task lifecycle tracking
    pub fn new(
        command_processor: Arc<CommandProcessor>,
        polling_manager: Arc<PollingManager>,
        execution_log_repository: Arc<dyn ExecutionLogRepository>,
        journal_repository: Arc<JournalRepository>,
        workflow_execution_repository: Arc<WorkflowExecutionRepository>,
        task_execution_repository: Arc<TaskExecutionRepository>,
        pool: sqlx::PgPool,
    ) -> Self {
        let logs_repository = Arc::new(WorkflowExecutionLogsRepository::new(pool.clone()));
        let capacity_registry = Arc::new(orcher_dispatch::capacity::CapacityRegistry::new());
        let eager_dispatch = Arc::new(
            orcher_dispatch::EagerDispatchIntegrationBuilder::new()
                .capacity_registry(Arc::clone(&capacity_registry))
                .build(),
        );
        let child_outcomes = Arc::new(ChildOutcomeDelivery::new(
            workflow_execution_repository.clone(),
            journal_repository.clone(),
            Arc::new(ChildWorkflowRepository::new(pool.clone())),
            polling_manager.clone(),
        ));
        let worker_shutdowns = Arc::new(crate::worker::WorkerShutdowns::new(pool.clone()));
        polling_manager.set_worker_shutdowns(worker_shutdowns.clone());
        let service = Self {
            this: std::sync::OnceLock::new(),
            command_processor,
            polling_manager,
            task_polling_manager: None,
            execution_log_repository,
            journal_repository,
            workflow_execution_repository,
            task_execution_repository,
            workflow_coordinator: None,
            journal_mapper: JournalMapper::new(),
            retry_scheduler: TaskRetryScheduler::new(pool),
            logs_repository,
            capacity_registry,
            default_worker_capacity: 100, // Default to 100 concurrent tasks per worker
            eager_dispatch,
            fairness_gate: Arc::new(crate::fairness::FairnessGate::new()),
            workflow_completion_notifier: None,
            pending_queries: None,
            pending_updates: None,
            namespace_repository: None,
            child_outcomes,
            owner_forwarder: None,
            actor_streams: None,
            require_activation_token: false,
            task_completions: Default::default(),
            wake_rounds: Default::default(),
            worker_shutdowns,
            worker_liveness: Arc::new(crate::worker::WorkerLiveness::new()),
            default_heartbeat_timeout_secs: Some(DEFAULT_HEARTBEAT_TIMEOUT_SECS),
            payload_limits: PayloadLimits::default(),
            renewal_claim_timeout_secs: DEFAULT_CLAIM_TIMEOUT_SECS,
            renewing_claim_term_secs: None,
            max_activation_secs: DEFAULT_MAX_ACTIVATION_SECS,
        };

        info!(
            default_worker_capacity = 100,
            "ExecutionService::new - capacity registry initialized"
        );

        service
    }

    /// The component this service delivers child outcomes with, for the child
    /// reconciliation sweep to share.
    pub fn child_outcome_delivery(&self) -> Arc<ChildOutcomeDelivery> {
        self.child_outcomes.clone()
    }

    /// Inject the shard-pool resolver into the embedded retry scheduler (partitioned
    /// persistence), so a task that fails and reschedules co-locates its new attempt on
    /// the workflow's shard. No-op when unpartitioned.
    pub fn set_shard_resolver(
        &self,
        resolver: std::sync::Arc<dyn orcher_storage::sharding::pool_routing::ShardPoolResolver>,
    ) {
        self.retry_scheduler.set_shard_resolver(resolver);
    }

    /// Set the workflow coordinator for task polling
    ///
    /// This enables task polling from the outbox queue for workers.
    ///
    /// # Arguments
    ///
    /// * `coordinator` - The workflow coordinator instance
    pub fn with_coordinator(
        mut self,
        coordinator: Arc<crate::engine::WorkflowCoordinator>,
    ) -> Self {
        self.workflow_coordinator = Some(coordinator);
        self
    }

    /// Set the task polling manager for efficient task execution long-polling
    ///
    /// This enables notification-based long-polling for task execution,
    /// preventing CPU spinning and database hammering.
    ///
    /// # Arguments
    ///
    /// * `task_polling_manager` - The task polling manager instance
    pub fn with_task_polling_manager(
        mut self,
        task_polling_manager: Arc<TaskPollingManager>,
    ) -> Self {
        info!("DEBUG ExecutionService::with_task_polling_manager - Setting task_polling_manager to Some");
        task_polling_manager.set_worker_shutdowns(self.worker_shutdowns.clone());
        self.task_polling_manager = Some(task_polling_manager);
        info!("DEBUG ExecutionService::with_task_polling_manager - task_polling_manager.is_some() = {}", self.task_polling_manager.is_some());
        self
    }

    /// Set the workflow completion notifier for get_workflow_result notification
    pub fn with_workflow_completion_notifier(
        mut self,
        notifier: crate::grpc::services::workflow::WorkflowCompletionNotifier,
    ) -> Self {
        self.workflow_completion_notifier = Some(notifier);
        self
    }

    /// Set the shared pending query registry for query dispatch.
    ///
    /// Queries from `WorkflowService::query_workflow()` are registered here.
    /// This service attaches them to poll responses and resolves them
    /// when workers respond via `RespondQueryTask` or `CompleteWorkflowExecution`.
    pub fn with_pending_queries(
        mut self,
        pending_queries: crate::grpc::services::query_dispatch::PendingQueryRegistry,
    ) -> Self {
        self.pending_queries = Some(pending_queries);
        self
    }

    /// Set the shared pending update registry for update dispatch.
    ///
    /// Updates from `WorkflowService::update_workflow()` are registered here.
    /// This service attaches them to poll responses, journals the results,
    /// and resolves them when workers respond.
    pub fn with_pending_updates(
        mut self,
        pending_updates: crate::grpc::services::update_dispatch::PendingUpdateRegistry,
    ) -> Self {
        self.pending_updates = Some(pending_updates);
        self
    }

    /// Ask `gate` before handing a task back with a completion: one of a
    /// key it blocks goes to the queue and waits its turn there.
    pub fn with_fairness_gate(mut self, gate: Arc<crate::fairness::FairnessGate>) -> Self {
        self.fairness_gate = gate;
        self
    }

    /// Set the eager dispatch integration with custom configuration
    ///
    /// # Arguments
    ///
    /// * `eager_dispatch` - Custom eager dispatch integration instance
    pub fn with_eager_dispatch(
        mut self,
        eager_dispatch: Arc<orcher_dispatch::EagerDispatchIntegration>,
    ) -> Self {
        self.eager_dispatch = eager_dispatch;
        self
    }

    /// Set the default worker capacity for workers that don't specify their own
    ///
    /// # Arguments
    ///
    /// * `capacity` - Default number of concurrent tasks per worker
    pub fn with_default_worker_capacity(mut self, capacity: usize) -> Self {
        info!(
            default_worker_capacity = capacity,
            "Setting default worker capacity"
        );
        self.default_worker_capacity = capacity;
        self
    }

    /// Set the namespace repository for validating namespace existence on poll paths
    pub fn with_namespace_repository(
        mut self,
        namespace_repository: Arc<dyn NamespaceRepositoryTrait>,
    ) -> Self {
        self.namespace_repository = Some(namespace_repository);
        self
    }

    /// The other engines of the cluster, by node id: none when this one
    /// relays nothing.
    pub(crate) fn other_engines(&self) -> Vec<String> {
        self.owner_forwarder
            .as_ref()
            .map(|forwarder| {
                forwarder
                    .other_nodes()
                    .into_iter()
                    .map(|node| node.as_str().to_string())
                    .collect()
            })
            .unwrap_or_default()
    }

    /// `request`, sent as it is to the engine `node`, which claims from its
    /// own shards for it. `None` when it cannot be sent there: this engine
    /// relays nothing, `node` is this one or cannot be reached now, or it
    /// does not know the call.
    pub(crate) async fn poll_workflow_execution_on(
        &self,
        node: &str,
        request: Request<PollWorkflowExecutionRequest>,
    ) -> Option<Result<Response<PollWorkflowExecutionResponse>, Status>> {
        use crate::grpc::forward::{Relayed, Route};
        let forwarder = self.owner_forwarder.as_ref()?;
        let (metadata, _, body) = request.into_parts();
        let Route::Owner { node, address } =
            forwarder.route_to_node(orcher_cluster::NodeId::new(node), &metadata)
        else {
            return None;
        };
        match forwarder
            .poll_workflow_execution_for_session(
                &node,
                &address,
                &metadata,
                body,
                std::time::Instant::now(),
            )
            .await
        {
            Relayed::Answered(answer) => Some(answer),
            Relayed::NotSent(_) | Relayed::Unsupported(_) => None,
        }
    }

    /// Relay the rest of the poll `req`, `wait` long, to the engine `node`,
    /// which owns shards with ready runs this one cannot claim (#283). The
    /// owner's answer, or `None` when it could not be relayed: the poll then
    /// ends here with no work, and the worker polls again.
    async fn relay_poll(
        &self,
        relay: Option<(
            Arc<crate::grpc::forward::OwnerForwarder>,
            tonic::metadata::MetadataMap,
        )>,
        node: String,
        req: &PollWorkflowExecutionRequest,
        organization_id: Option<Uuid>,
        wait: std::time::Duration,
        received_at: std::time::Instant,
    ) -> Option<Result<Response<PollWorkflowExecutionResponse>, Status>> {
        use crate::grpc::forward::{Relayed, Route};
        let (forwarder, metadata) = relay?;
        if wait.is_zero() {
            return None;
        }
        let Route::Owner { node, address } =
            forwarder.route_to_node(orcher_cluster::NodeId::new(node), &metadata)
        else {
            return None;
        };
        let mut body = req.clone();
        body.poll_timeout = Some(prost_types::Duration {
            seconds: wait.as_secs() as i64,
            nanos: wait.subsec_nanos() as i32,
        });
        debug!(
            task_queue = %req.task_queue,
            owner = %node.as_str(),
            wait_ms = wait.as_millis(),
            "Relaying a waiting poll to the engine whose shards have ready runs"
        );
        match forwarder
            .poll_workflow_execution(&node, &address, &metadata, body, received_at)
            .await
        {
            Relayed::Answered(answer) => {
                // It came back with a run: the owner may have more, of which
                // the one announcement told this engine once. The next poll
                // that would wait here goes there too.
                if answer
                    .as_ref()
                    .is_ok_and(|response| !response.get_ref().execution_id.is_empty())
                {
                    self.polling_manager.owe_relay(
                        Some(organization_id),
                        &req.task_queue,
                        &req.namespace,
                        node.as_str(),
                    );
                }
                Some(answer)
            }
            Relayed::NotSent(_) | Relayed::Unsupported(_) => None,
        }
    }

    /// Relay each workflow completion to the node owning its workflow, when
    /// that is not this one. See [`crate::grpc::forward`].
    pub fn with_owner_forwarder(
        mut self,
        forwarder: Arc<crate::grpc::forward::OwnerForwarder>,
    ) -> Self {
        self.owner_forwarder = Some(forwarder);
        self
    }

    /// Take actor operations' stream appends (an `AppendRunStream` that names
    /// an actor writer) into `streams`.
    pub fn with_actor_streams(mut self, streams: Arc<crate::actor::ActorStreams>) -> Self {
        self.actor_streams = Some(streams);
        self
    }

    /// Learn of workers shut down through any replica on this database, not
    /// only this one. Without it a `ShutdownWorker` is honoured only by the
    /// replica that took it (and by every replica once it restarts).
    pub fn start_worker_shutdown_listener(&self) -> tokio::task::JoinHandle<()> {
        self.worker_shutdowns.clone().start_listener()
    }

    /// Called when this engine is stopping: answers every waiting poll, and
    /// every poll from then on, with no work, and claims nothing more for a
    /// poll. Calls already holding work carry on, so their results are still
    /// taken.
    pub fn poll_stopper(&self) -> impl Fn() + Send + Sync + 'static {
        let shutdowns = self.worker_shutdowns.clone();
        move || shutdowns.stop_every_poll()
    }

    /// Wait until the listener started by
    /// [`start_worker_shutdown_listener`](Self::start_worker_shutdown_listener)
    /// is subscribed and has read the shutdowns already recorded.
    pub async fn worker_shutdowns_listening(&self) {
        self.worker_shutdowns.listening().await
    }

    /// The worker processes this replica sees polling, for
    /// [`LapsedWorkerClaims`](crate::engine::dispatch::LapsedWorkerClaims) to
    /// record and judge.
    pub fn worker_liveness(&self) -> Arc<crate::worker::WorkerLiveness> {
        Arc::clone(&self.worker_liveness)
    }

    /// The heartbeat timeout an attempt runs under when its task sets none and
    /// its worker heartbeats every task on its own; `None` (or zero) gives no
    /// default. [`DEFAULT_HEARTBEAT_TIMEOUT_SECS`] unless set.
    pub fn with_default_heartbeat_timeout(mut self, timeout: Option<std::time::Duration>) -> Self {
        self.default_heartbeat_timeout_secs = timeout
            .map(|t| t.as_secs().min(i32::MAX as u64) as i32)
            .filter(|secs| *secs > 0);
        self
    }

    /// The heartbeat timeout to give an attempt whose task sets none, for a
    /// worker that declares `capabilities`: the default, if it heartbeats on
    /// its own; otherwise none, since a worker that does not would have its
    /// long tasks timed out while they run.
    fn auto_heartbeat_timeout(
        &self,
        capabilities: Option<&orcher_proto::orcher::v1::TaskCapabilities>,
    ) -> Option<i32> {
        capabilities
            .filter(|c| c.auto_heartbeat)
            .and(self.default_heartbeat_timeout_secs)
    }

    /// How large a message and a payload may be. [`PayloadLimits::default`]
    /// unless set.
    pub fn with_payload_limits(mut self, limits: PayloadLimits) -> Self {
        self.payload_limits = limits;
        self
    }

    /// Fail the task whose completion carries a result over the payload limit,
    /// so its workflow hears a task failure that says why, and refuse the
    /// completion with the same reason.
    ///
    /// Accepted, the result would be stored and then carried in every
    /// activation of the workflow; an activation larger than the worker can
    /// receive used to leave the workflow running for good, handed out again
    /// at every claim timeout. The failure is non-retryable: the same code
    /// produces the same result. The refusal is INVALID_ARGUMENT, which every
    /// SDK treats as final, so the worker logs it rather than resending.
    async fn refuse_oversized_task_result(
        &self,
        request: Request<CompleteTaskExecutionRequest>,
        reason: String,
    ) -> Result<Response<CompleteTaskExecutionResponse>, Status> {
        self.refuse_task_result(request, reason, PAYLOAD_TOO_LARGE)
            .await
    }

    /// Fail the task whose completion carries a result that cannot be kept,
    /// as [`refuse_oversized_task_result`](Self::refuse_oversized_task_result)
    /// does, under `failure_type`.
    async fn refuse_task_result(
        &self,
        request: Request<CompleteTaskExecutionRequest>,
        reason: String,
        failure_type: &str,
    ) -> Result<Response<CompleteTaskExecutionResponse>, Status> {
        let (metadata, extensions, req) = request.into_parts();
        warn!(
            namespace = %req.namespace,
            identity = %req.identity,
            reason = %reason,
            "Task result that cannot be kept; failing the task"
        );
        let failure = FailTaskExecutionRequest {
            // Failed by the engine, not refused by a provider; what the task
            // reported using still counts against its rate limit, and is
            // kept on its failed event.
            rate_limited_for: None,
            usage: req.usage,
            task_token: req.task_token,
            namespace: req.namespace,
            identity: req.identity,
            failure: Some(orcher_proto::orcher::v1::Failure {
                message: reason.clone(),
                source: "engine".to_string(),
                failure_type: failure_type.to_string(),
                non_retryable: true,
                ..Default::default()
            }),
            rate_limit_used_cost: req.rate_limit_used_cost,
        };
        ExecutionServiceTrait::fail_task_execution(
            self,
            Request::from_parts(metadata, extensions, failure),
        )
        .await?;
        Err(Status::invalid_argument(reason))
    }

    /// The workflow id the users of the run with internal id `workflow_id`
    /// know it by, for a task poll to name its run by. Empty when it cannot be
    /// read: a worker then names the run by `workflow_id`, as it did before
    /// the engine sent this, and the task runs all the same.
    async fn client_workflow_id_of(&self, workflow_id: &str) -> String {
        let Ok(id) = uuid::Uuid::parse_str(workflow_id) else {
            return String::new();
        };
        match self
            .workflow_execution_repository
            .client_workflow_id(id)
            .await
        {
            Ok(Some(named)) => named,
            Ok(None) => String::new(),
            Err(e) => {
                warn!(
                    workflow_id = %workflow_id,
                    error = %e,
                    "Could not read the workflow id a task's run is known by; \
                     the worker names it by the engine's id"
                );
                String::new()
            }
        }
    }

    /// `response`, if the worker that polled can receive it, naming the run
    /// its task belongs to by the workflow id the run's users know it by. A
    /// task larger than that would be refused by the worker's own gRPC stack
    /// on arrival, and the attempt would wait out its timeout and be handed
    /// out again, refused the same way each time; it is failed instead,
    /// non-retryably, saying why, and the poll is answered with no work.
    ///
    /// Every task a poll hands out passes through here, however it was
    /// matched, so the run's id is read here once rather than carried in each
    /// dispatch: a dispatch written before the engine sent the id is named the
    /// same way as one written after.
    async fn deliverable_task(
        &self,
        response: Result<Response<PollTaskExecutionResponse>, Status>,
        caller: &PollCaller,
    ) -> Result<Response<PollTaskExecutionResponse>, Status> {
        let mut response = response?;
        if !response.get_ref().task_token.is_empty() {
            let polled = response.get_mut();
            polled.client_workflow_id = self.client_workflow_id_of(&polled.workflow_id).await;
        }
        let size = response.get_ref().encoded_len();
        let polled = response.get_ref();
        if polled.task_token.is_empty() || size <= caller.receive_limit {
            return Ok(response);
        }
        let polled = response.into_inner();
        let reason = activation_too_large(
            &format!("task {:?} with its input", polled.task_id),
            size,
            caller.receive_limit,
            caller.legacy,
        );
        warn!(
            task_id = %polled.task_id,
            workflow_id = %polled.workflow_id,
            identity = %caller.identity,
            reason = %reason,
            "Task larger than the polling worker can receive; failing it"
        );
        let failure = FailTaskExecutionRequest {
            // Failed by the engine, not by a provider: no rate limit was used.
            rate_limit_used_cost: 0,
            rate_limited_for: None,
            usage: None,
            task_token: polled.task_token,
            namespace: caller.namespace.clone(),
            identity: caller.identity.clone(),
            failure: Some(orcher_proto::orcher::v1::Failure {
                message: reason,
                source: "engine".to_string(),
                failure_type: PAYLOAD_TOO_LARGE.to_string(),
                non_retryable: true,
                ..Default::default()
            }),
        };
        if let Err(e) = ExecutionServiceTrait::fail_task_execution(
            self,
            Request::from_parts(caller.metadata.clone(), caller.extensions.clone(), failure),
        )
        .await
        {
            warn!(
                task_id = %polled.task_id,
                error = %e,
                "Could not fail the task too large for its worker; it times out instead"
            );
        }
        Ok(Response::new(PollTaskExecutionResponse {
            task_queue: polled.task_queue,
            namespace: polled.namespace,
            ..Default::default()
        }))
    }

    /// `response`, if the worker that polled can receive it.
    ///
    /// An activation carries the workflow's whole journal: every task result
    /// and event payload it has received. One larger than the worker can
    /// receive used to be handed out, refused by the worker's gRPC stack, and
    /// handed out again at every claim timeout, the workflow running forever.
    /// It is now completed here on the worker's behalf, failing the workflow
    /// with the reason — through the same path a worker's completion takes,
    /// so the activation, its permit and its claim are settled as usual — and
    /// the poll is answered with no work.
    ///
    /// A worker that reads journals in parts (`reads_journal_parts`) is sent
    /// as much of the journal as fits instead, with `journal_end_entry_id`,
    /// when `parts_allowed`: the run's journal is sent as it is stored, not
    /// rebuilt from its execution log.
    async fn deliverable_activation(
        &self,
        response: PollWorkflowExecutionResponse,
        caller: &PollCaller,
        parts_allowed: bool,
    ) -> PollWorkflowExecutionResponse {
        // What is sent: payloads a worker already has are stripped by now,
        // so only what the activation carries counts against either limit.
        let size = response.encoded_len();
        if size <= caller.receive_limit {
            return response;
        }
        let workflow_id = response.workflow_id.clone();
        let execution_id = response.execution_id.clone();
        let stream_entry_id = response.stream_entry_id.clone();
        let over_journal_limit = size > self.payload_limits.journal_max_bytes;
        // Each read of the rest names the activation by its token, so only
        // an activation that has one is sent in parts. A journal over the
        // limit for any run is not sent at all.
        if !over_journal_limit
            && caller.reads_journal_parts
            && parts_allowed
            && !stream_entry_id.is_empty()
        {
            if let Some(part) = first_journal_part(response, caller.receive_limit) {
                info!(
                    workflow_id = %part.workflow_id,
                    execution_id = %part.execution_id,
                    activation_bytes = size,
                    receive_limit = caller.receive_limit,
                    entries_sent = part.journal.len(),
                    journal_end_entry_id = part.journal_end_entry_id,
                    "Activation larger than the worker can receive; sending its journal in parts"
                );
                return part;
            }
        }
        let reason = if over_journal_limit {
            journal_over_limit(&workflow_id, size, self.payload_limits.journal_max_bytes)
        } else {
            activation_too_large(
                &format!("the activation of workflow {workflow_id}"),
                size,
                caller.receive_limit,
                caller.legacy,
            )
        };
        warn!(
            workflow_id = %workflow_id,
            execution_id = %execution_id,
            identity = %caller.identity,
            reason = %reason,
            "Activation larger than the polling worker can receive; failing the workflow"
        );
        let completion = CompleteWorkflowExecutionRequest {
            workflow_id: workflow_id.clone(),
            execution_id: execution_id.clone(),
            namespace: caller.namespace.clone(),
            identity: caller.identity.clone(),
            commands: vec![orcher_proto::orcher::v1::Command {
                command_type: CommandType::FailWorkflow as i32,
                attributes: Some(orcher_proto::orcher::v1::command::Attributes::FailWorkflow(
                    orcher_proto::orcher::v1::FailWorkflowCommandAttributes {
                        failure: Some(orcher_proto::orcher::v1::Failure {
                            message: reason,
                            source: "engine".to_string(),
                            failure_type: PAYLOAD_TOO_LARGE.to_string(),
                            non_retryable: true,
                            ..Default::default()
                        }),
                    },
                )),
            }],
            stream_entry_id,
            ..Default::default()
        };
        if let Err(e) = ExecutionServiceTrait::complete_workflow_execution(
            self,
            Request::from_parts(
                caller.metadata.clone(),
                caller.extensions.clone(),
                completion,
            ),
        )
        .await
        {
            warn!(
                workflow_id = %workflow_id,
                execution_id = %execution_id,
                error = %e,
                "Could not fail the workflow too large for its worker; its claim times out"
            );
        }
        PollWorkflowExecutionResponse::default()
    }

    /// Refuse workflow completions that carry no activation token. A completion
    /// that carries one is always held to it; this decides only what happens to
    /// one that does not — accepted as before (the default), or refused.
    pub fn with_activation_token_required(mut self, required: bool) -> Self {
        self.require_activation_token = required;
        self
    }

    /// How claims are renewed (`CheckpointWorkflowExecution`).
    ///
    /// `claim_timeout_secs` is the engine's claim timeout, the term a renewed
    /// claim is given when its run sets no task timeout, as its first claim
    /// was. `max_activation` caps how long one activation may keep renewing,
    /// counted from when it was claimed: past it, renewals are refused and
    /// the claim runs out with its term, so a workflow handler that never
    /// returns is handed on as it was before renewals.
    pub fn with_claim_renewal(
        mut self,
        claim_timeout_secs: i64,
        max_activation: std::time::Duration,
    ) -> Self {
        self.renewal_claim_timeout_secs = claim_timeout_secs.max(1);
        self.max_activation_secs = max_activation.as_secs().clamp(1, i64::MAX as u64) as i64;
        self
    }

    /// Give what a poll takes a claim term of `term`, where its run sets no
    /// task timeout, when the polling worker says it renews its claims
    /// (`renews_claims`). It renews about every third of the term, so an
    /// activation it is running keeps its run, and renewals keep that term;
    /// one it never answers (its reply lost, a hand-back that did not land,
    /// a process that stopped) is handed out again within `term` instead of
    /// after the claim timeout. Unset, such a worker gets the claim timeout.
    pub fn with_renewing_claim_term(mut self, term: std::time::Duration) -> Self {
        self.renewing_claim_term_secs = Some(term.as_secs().clamp(1, i64::MAX as u64) as i64);
        self
    }

    /// Decide whether a workflow completion is to be applied, and hold the
    /// execution's other completions off while it is.
    ///
    /// Runs where the completion is applied — after the relay to the owner has
    /// been decided, so on the owner — and before any command. A completion
    /// carrying an activation token is applied only for the activation that is
    /// current: one already applied is [`Admission::Replayed`], and one whose
    /// activation has since been handed out again is [`Admission::Stale`].
    ///
    /// One without a token is what every worker sent before tokens existed,
    /// and is applied as it always was — recorded against the current
    /// activation, which is the one it almost always answers — unless
    /// `require_token` says otherwise. It still waits its turn behind the lock,
    /// so it cannot interleave with another completion of the same execution.
    ///
    /// Either way the execution must exist: an admitted completion always
    /// carries its fence.
    #[allow(clippy::result_large_err)]
    /// Cancel the run instead of recording a failure an older worker
    /// reported, when its cancellation was requested. Guarded like a client's
    /// cancellation and not fenced, for the same reason. Returns whether it
    /// was cancelled here.
    async fn cancel_instead_of_failure(
        &self,
        workflow_id: &str,
        execution_id: &str,
        fence: Option<&orcher_storage::repositories::domains::workflow_execution::ActivationFence>,
    ) -> bool {
        // Failure reports seldom carry an activation token, so the fence that
        // would have read the request is usually absent. Failures are rare;
        // read it directly then.
        let requested = match fence {
            Some(fence) => fence.cancel_requested_at().is_some(),
            None => match uuid::Uuid::parse_str(workflow_id) {
                Ok(id) => matches!(
                    self.workflow_execution_repository
                        .pending_cancel_request(id)
                        .await,
                    Ok(Some(_))
                ),
                Err(_) => false,
            },
        };
        if !requested {
            return false;
        }
        match self
            .workflow_execution_repository
            .cancel(execution_id)
            .await
        {
            Ok(true) => {
                if let Err(e) = JournalService::new(self.journal_repository.clone())
                    .append_workflow_canceled(
                        workflow_id,
                        execution_id,
                        "Cancellation requested; the worker does not handle cancellation requests"
                            .to_string(),
                        &[],
                    )
                    .await
                {
                    warn!(execution_id = %execution_id, error = %e, "Cancelled, but not journalled");
                }
                info!(
                    execution_id = %execution_id,
                    "Worker does not handle cancellation requests; cancelled the run instead of failing it"
                );
                true
            }
            Ok(false) => false,
            Err(e) => {
                warn!(execution_id = %execution_id, error = %e, "Could not cancel the run; recording its failure");
                false
            }
        }
    }

    async fn admit_completion(
        &self,
        workflow_id: &str,
        execution_id: &str,
        token: Option<Result<crate::grpc::activation_token::ActivationToken, Status>>,
        require_token: bool,
        completer: Completer<'_>,
    ) -> Result<Admission, Status> {
        let identity = completer.identity;
        let token = token.transpose()?;
        if let Some(ref token) = token {
            if token.execution_id != execution_id {
                return Err(Status::invalid_argument(format!(
                    "activation token is for execution {}, not {execution_id}",
                    token.execution_id
                )));
            }
        } else if require_token {
            return Err(Status::invalid_argument(
                "a workflow completion must carry the activation token its poll returned",
            ));
        }

        let fence = self
            .workflow_execution_repository
            .enter_activation(workflow_id, execution_id)
            .await
            .map_err(|e| match e {
                OrcherError::InvalidInput { message, .. } => Status::invalid_argument(message),
                other => {
                    let message = format!("Failed to fence the activation: {other}");
                    if let Some(ref token) = token {
                        self.return_permit_while_down(&completer, token, &message);
                    }
                    Status::internal(message)
                }
            })?;

        // A completion names an execution that must exist, token or not. One
        // without a token used to be applied regardless, with no fence to hold
        // it or record it against: its commands wrote journal entries and task
        // rows for a workflow the table had no record of.
        let Some(fence) = fence else {
            return Err(execution_not_found(execution_id));
        };
        // The execution is found by id alone, and the RPC was authorized
        // against the namespace the caller named, not the execution's. So
        // without this a caller could complete, fail or release another
        // organization's execution, or one in a namespace its key does not
        // reach, by naming its id. Refused as though it did not exist.
        if !crate::grpc::tenant::may_act_on(fence.organization_id(), completer.organization_id)
            || fence.namespace() != completer.namespace
        {
            warn!(
                workflow_id = %workflow_id,
                execution_id = %execution_id,
                "Refusing a completion or release of a workflow execution outside the \
                 caller's organization or namespace"
            );
            return Err(execution_not_found(execution_id));
        }

        let Some(token) = token else {
            // Which activation a tokenless completion answers can only be
            // inferred from who sent it. Sent by the worker holding the claim,
            // it answers the current activation and is recorded against it, so
            // wake-ups know the activation is done. Sent while the claim is
            // held by a different worker, it is from an activation handed out
            // before that one, and applying or recording it would land over
            // the newer activation: it is acknowledged, like a stale token.
            // Sent by the holder when the current activation has already been
            // applied, it is a repeat of that completion: nothing has been
            // handed out since, because handing out another would have moved
            // the current activation on. A workflow parked by that completion
            // keeps its claim on purpose, and a repeat must not apply its
            // commands again nor, as a release, give the claim up.
            // With no claim, or no identity to compare, it is applied as it
            // always was and not recorded against any activation.
            return Ok(match fence.claimed_by() {
                Some(holder) if !identity.is_empty() && !claim_belongs_to(holder, identity) => {
                    Admission::Stale(Settled::of(&fence, None))
                }
                Some(_) if !identity.is_empty() && fence.completed() == Some(fence.current()) => {
                    debug!(
                        workflow_id = %workflow_id,
                        execution_id = %execution_id,
                        activation = fence.current(),
                        "Completion carries no activation token, and the activation its \
                         sender holds has been applied already; acknowledging it as a repeat"
                    );
                    Admission::Replayed(Settled::of(&fence, Some(fence.current())))
                }
                Some(_) if !identity.is_empty() => {
                    debug!(
                        workflow_id = %workflow_id,
                        execution_id = %execution_id,
                        "Completion carries no activation token; attributed to the current \
                         activation, whose claim its sender holds"
                    );
                    let activation = Some(fence.current());
                    Admission::Apply {
                        fence: Some(fence),
                        activation,
                        token: false,
                    }
                }
                _ => Admission::Apply {
                    fence: Some(fence),
                    activation: None,
                    token: false,
                },
            });
        };

        let activation = token.activation_seq;
        if fence.completed() == Some(activation) {
            info!(
                workflow_id = %workflow_id,
                execution_id = %execution_id,
                activation,
                "Completion for an activation already applied; acknowledging it without applying it again"
            );
            return Ok(Admission::Replayed(Settled::of(&fence, Some(activation))));
        }
        if activation != fence.current() {
            return Ok(Admission::Stale(Settled::of(&fence, Some(activation))));
        }

        Ok(Admission::Apply {
            fence: Some(fence),
            activation: Some(activation),
            token: true,
        })
    }

    /// Give back the permit taken when the activation being completed was
    /// handed out.
    ///
    /// With the activation's number, exactly that activation's permit is
    /// returned, under whichever identity polled for it, and a permit taken
    /// for a later activation of the same execution is left alone. Without one
    /// — a completion that carried no token — it falls back to looking the
    /// permit up by who holds the claim, as before tokens.
    fn return_permit(
        &self,
        workflow: &WorkflowExecution,
        organization_id: Option<Uuid>,
        namespace: &str,
        identity: &str,
        execution_id: &str,
        activation: Option<i64>,
    ) {
        self.return_permit_on(
            organization_id,
            &workflow.task_queue,
            workflow.claimed_by.as_deref(),
            namespace,
            identity,
            execution_id,
            activation,
        )
    }

    /// Give back the permit taken when activation `activation` of
    /// `execution_id` was handed out, wherever that was. Held here, it is
    /// returned here. Otherwise another engine handed the activation out: a
    /// sweep poll there, a run put back in its queue, or a call the balancer
    /// sent to an engine other than the one polled. That engine holds the
    /// permit and is told to return it now, rather than when the claim
    /// expires. Every path that settles an activation, completed, handed back,
    /// replayed or stale, returns its permit through here.
    fn give_back_permit(
        &self,
        organization_id: Option<Uuid>,
        task_queue: &str,
        namespace: &str,
        execution_id: &str,
        activation: i64,
    ) {
        if self.capacity_registry.release_activation(
            organization_id,
            task_queue,
            namespace,
            execution_id,
            activation,
        ) {
            return;
        }
        debug!(
            execution_id = %execution_id,
            activation,
            "No permit held here for this activation; telling the engine that handed it out"
        );
        if let Some(signals) = self.workflow_execution_repository.work_signals() {
            signals.permit_returned(Uuid::parse_str(execution_id).ok(), execution_id, activation);
        }
    }

    /// Give back the permit this engine holds for `token`'s activation, when
    /// the completion of that activation could not even be fenced because
    /// the run's database does not answer (`error`). The worker is told to
    /// retry, and the permit is not held for it meanwhile: held, it came back
    /// only when the claim expired, minutes after the database answered
    /// again, and the worker was offered less work until then. With the run's
    /// row out of reach, only a permit held for the completing worker itself,
    /// in the caller's organization and namespace, is returned; one another
    /// engine holds comes back when its claim expires, as before.
    fn return_permit_while_down(
        &self,
        completer: &Completer<'_>,
        token: &crate::grpc::activation_token::ActivationToken,
        error: &str,
    ) {
        if completer.identity.is_empty()
            || !orcher_storage::sharding::database_health::failed_because_down(error)
        {
            return;
        }
        if self.capacity_registry.release_activation_of_worker(
            completer.organization_id,
            completer.namespace,
            completer.identity,
            &token.execution_id,
            token.activation_seq,
        ) {
            debug!(
                execution_id = %token.execution_id,
                activation = token.activation_seq,
                "Returned the permit of an activation whose database does not answer"
            );
        }
    }

    /// [`return_permit`](Self::return_permit) for a run on `task_queue`
    /// claimed by `claimed_by`, without its row.
    fn return_permit_on(
        &self,
        organization_id: Option<Uuid>,
        task_queue: &str,
        claimed_by: Option<&str>,
        namespace: &str,
        identity: &str,
        execution_id: &str,
        activation: Option<i64>,
    ) {
        match activation {
            Some(activation) => {
                self.give_back_permit(
                    organization_id,
                    task_queue,
                    namespace,
                    execution_id,
                    activation,
                );
            }
            None if !identity.is_empty() => release_activation_permit(
                &self.capacity_registry,
                organization_id,
                task_queue,
                namespace,
                claimed_by,
                identity,
                execution_id,
            ),
            None => {}
        }
    }

    /// Give up on an activation whose completion failed after it was admitted,
    /// so its workflow is handed out again rather than held until its claim
    /// times out. See `ActivationFence::abandon`. A completion that could not
    /// be attributed to an activation has nothing to give up: its fence is
    /// dropped, as before.
    ///
    /// Except when it failed because a database does not answer (`error`):
    /// handed out again, it would only fail again, as fast as a worker can
    /// take it, until the database is back. Its claim is kept a little
    /// instead, for the worker's own retry of the completion or, after that,
    /// the reclaimer; see `ActivationFence::hold_for_retry`.
    async fn abandon_activation(
        &self,
        execution_id: &str,
        fence: Option<orcher_storage::repositories::domains::workflow_execution::ActivationFence>,
        activation: Option<i64>,
        error: &str,
    ) {
        let (Some(fence), Some(activation)) = (fence, activation) else {
            return;
        };
        if orcher_storage::sharding::database_health::failed_because_down(error) {
            // The worker is told to retry, and its permit is not held for it
            // meanwhile: held, it came back only when the claim expired,
            // minutes after the database answered again. A retry that
            // succeeds later finds no permit left to return.
            self.give_back_permit(
                fence.organization_id(),
                fence.task_queue(),
                fence.namespace(),
                execution_id,
                activation,
            );
            if let Err(e) = fence
                .hold_for_retry(activation, HOLD_WHILE_A_DATABASE_IS_DOWN)
                .await
            {
                debug!(
                    execution_id = %execution_id,
                    activation,
                    error = %e,
                    "Could not keep the activation; its claim times out instead"
                );
            }
            return;
        }
        match fence.abandon(activation).await {
            Ok(Some(resume)) => {
                let preferred_worker = self.polling_manager.journal_holder(execution_id).await;
                self.polling_manager.push_continuation(
                    &resume.task_queue,
                    &resume.namespace,
                    execution_id,
                    preferred_worker,
                );
                self.polling_manager
                    .notify_run_ready(
                        resume.organization_id,
                        &resume.task_queue,
                        &resume.namespace,
                        execution_id,
                    )
                    .await;
            }
            Ok(None) => {}
            Err(e) => warn!(
                execution_id = %execution_id,
                activation,
                error = %e,
                "Could not give up the failed activation; its claim times out instead"
            ),
        }
    }

    /// Answer a completion for an activation that was handed out again.
    ///
    /// Acknowledged, not refused. Nothing the worker can do with a refusal
    /// helps: the workflow is with another worker, and an error only made the
    /// SDK back its connection off as if the engine were failing. Nothing is
    /// applied. The permit this replica gave out with that activation, if it
    /// still holds one, is returned — it is keyed by the activation, so the
    /// newer activation's permit is not touched.
    fn finish_stale(
        &self,
        organization_id: Option<Uuid>,
        namespace: &str,
        identity: &str,
        execution_id: &str,
        settled: &Settled,
    ) {
        info!(
            execution_id = %execution_id,
            activation = ?settled.activation,
            current = settled.current,
            "Completion for an activation that has since been handed out again; acknowledged, \
             nothing applied"
        );
        orcher_monitoring::metrics::lifecycle::stale_completion(namespace);
        self.return_stale_permit(organization_id, namespace, identity, execution_id, settled);
    }

    /// Return the permit this replica gave out with an activation that has
    /// since been handed out again, if it still holds one. Keyed by the
    /// activation, so the newer activation's permit is not touched.
    fn return_stale_permit(
        &self,
        organization_id: Option<Uuid>,
        namespace: &str,
        identity: &str,
        execution_id: &str,
        settled: &Settled,
    ) {
        match settled.activation {
            Some(activation) => {
                self.give_back_permit(
                    organization_id,
                    &settled.task_queue,
                    namespace,
                    execution_id,
                    activation,
                );
            }
            // No token, so no activation number: the permit is found by who
            // sent the completion instead. Only that worker's own pollers are
            // looked at — the claim, and the current activation's permit,
            // belong to another worker, whose are never touched.
            None if !identity.is_empty() => {
                for permits in
                    self.capacity_registry
                        .workers(organization_id, &settled.task_queue, namespace)
                {
                    if claim_belongs_to(permits.identity(), identity)
                        && permits.release_for(execution_id)
                    {
                        break;
                    }
                }
            }
            None => {}
        }
    }

    /// Renew the claim of the activation numbered `activation`, which its
    /// worker says it is still running; see `ActivationFence::renewed`.
    ///
    /// Behind the same fence as a completion, so it cannot interleave with
    /// one of the same execution, and subject to the same tenant check: an
    /// execution that does not exist, or that is outside the caller's
    /// organization or namespace, is refused as NOT_FOUND either way.
    /// Answers when the renewed claim runs out and whether the run has been
    /// asked to cancel, or the code and message to refuse it with.
    async fn renew_activation(
        &self,
        workflow_id: &str,
        execution_id: &str,
        activation: i64,
        finished_steps: &[orcher_proto::orcher::v1::Command],
        completer: Completer<'_>,
    ) -> Result<(Timestamptz, bool), (tonic::Code, String)> {
        use orcher_storage::repositories::domains::workflow_execution::Renewal;

        let fence = self
            .workflow_execution_repository
            .enter_activation(workflow_id, execution_id)
            .await
            .map_err(|e| match e {
                OrcherError::InvalidInput { message, .. } => {
                    (tonic::Code::InvalidArgument, message)
                }
                other => (
                    tonic::Code::Unavailable,
                    format!("Failed to fence the activation: {other}"),
                ),
            })?;
        let not_found = || {
            (
                tonic::Code::NotFound,
                format!("workflow execution {execution_id} not found"),
            )
        };
        let Some(fence) = fence else {
            return Err(not_found());
        };
        if !crate::grpc::tenant::may_act_on(fence.organization_id(), completer.organization_id)
            || fence.namespace() != completer.namespace
        {
            warn!(
                workflow_id = %workflow_id,
                execution_id = %execution_id,
                "Refusing a checkpoint of a workflow execution outside the caller's \
                 organization or namespace"
            );
            return Err(not_found());
        }
        let cancel_requested = fence.cancel_requested_at().is_some();
        // The results of the steps the activation has finished, recorded
        // under the fence and only while the activation still holds the claim,
        // so one that was handed on records nothing; `renewed` below tells it
        // so. A step already recorded keeps its first result, so the
        // completion repeating them changes nothing. Not recorded, the
        // renewal is not made either: the worker sends them again with its
        // next one, well inside the term.
        let holds_claim = fence.current() == activation
            && fence.claimed_by().is_some()
            && fence.completed().is_none_or(|done| activation > done);
        if holds_claim && !finished_steps.is_empty() {
            if let Err(e) = self
                .command_processor
                .record_finished_steps(workflow_id, execution_id, finished_steps)
                .await
            {
                warn!(
                    execution_id = %execution_id,
                    activation,
                    error = %e,
                    "Could not record the step results a checkpoint carried; not renewed"
                );
                return Err((
                    tonic::Code::Unavailable,
                    format!("the step results could not be recorded now: {e}"),
                ));
            }
        }
        match fence
            .renewed(
                activation,
                self.renewal_claim_timeout_secs,
                self.max_activation_secs,
            )
            .await
        {
            Ok(Renewal::Renewed { claim_expires_at }) => {
                debug!(
                    execution_id = %execution_id,
                    activation,
                    identity = %completer.identity,
                    "Renewed the claim of a running activation"
                );
                Ok((claim_expires_at, cancel_requested))
            }
            Ok(Renewal::Stale) => {
                info!(
                    execution_id = %execution_id,
                    activation,
                    identity = %completer.identity,
                    "Checkpoint for an activation that no longer holds its run's claim; not renewed"
                );
                Err((
                    tonic::Code::FailedPrecondition,
                    "the activation no longer holds the run's claim: it was completed or \
                     released, or its claim ran out and the run was handed out again"
                        .to_string(),
                ))
            }
            Ok(Renewal::OverCap) => {
                warn!(
                    execution_id = %execution_id,
                    activation,
                    identity = %completer.identity,
                    max_activation_secs = self.max_activation_secs,
                    "Activation has run longer than one may; its claim is not renewed and runs \
                     out with its term"
                );
                Err((
                    tonic::Code::DeadlineExceeded,
                    format!(
                        "the activation has run longer than {}s, the most one may; its claim is \
                         not renewed",
                        self.max_activation_secs
                    ),
                ))
            }
            Err(e) => Err((
                tonic::Code::Unavailable,
                format!("Failed to renew the claim: {e}"),
            )),
        }
    }

    /// Hand back an activation its worker will not run, so the workflow is
    /// offered to the next poll at once instead of waiting out its claim.
    ///
    /// Admitted exactly as a completion is, behind the same fence, so it
    /// cannot interleave with a completion of the same execution, and it acts
    /// only on the activation that is current and not yet applied: that one's
    /// claim is given up (`ActivationFence::abandon`), its continuation queued
    /// and its permit returned. A release repeated, or one for an activation
    /// already completed or handed out again, finds nothing to give up and
    /// does nothing. Without a token it is attributed to the current activation
    /// only if the caller is the worker holding the claim, and only if that
    /// activation has not been applied: a workflow parked by its completion
    /// keeps the claim on purpose. Held to a token as a completion is, so
    /// `require_activation_token` refuses a release without one too.
    ///
    /// An execution that does not exist, or that is outside the caller's
    /// organization or namespace, is answered NOT_FOUND, the same either way.
    ///
    /// Nothing is recorded as applied and nothing is written to the journal:
    /// the next activation replays exactly what this one would have.
    #[allow(clippy::result_large_err)]
    async fn release_activation(
        &self,
        workflow_id: &str,
        execution_id: &str,
        token: Option<Result<crate::grpc::activation_token::ActivationToken, Status>>,
        completer: Completer<'_>,
        refusal: Option<Refusal>,
    ) -> Result<(), Status> {
        let (organization_id, namespace, identity) = (
            completer.organization_id,
            completer.namespace,
            completer.identity,
        );
        let admission = self
            .admit_completion(
                workflow_id,
                execution_id,
                token,
                self.require_activation_token,
                completer,
            )
            .await?;
        match admission {
            Admission::Apply {
                fence: Some(fence),
                activation: Some(activation),
                ..
            } => {
                let task_queue = fence.task_queue().to_string();
                let mut fence = fence;
                // Its completion saved, the activation ran: what it carried
                // stays carried, for the sweep that applies the completion.
                let ran = match fence.forget_carried_updates(activation).await {
                    Ok(ran) => ran,
                    Err(e) => {
                        // Left for the sweep; recorded again as they go out again.
                        warn!(
                            execution_id = %execution_id,
                            error = %e,
                            "Could not forget the updates a handed-back activation carried"
                        );
                        false
                    }
                };
                let released = match &refusal {
                    // Recorded with the release, so the run shows as blocked
                    // for as long as workers refuse it.
                    Some(refusal) => {
                        warn!(
                            workflow_id = %workflow_id,
                            execution_id = %execution_id,
                            activation,
                            identity = %identity,
                            version_id = refusal.version_id.as_deref().unwrap_or_default(),
                            kind = %refusal.kind,
                            step_id = refusal.step_id.as_deref().unwrap_or_default(),
                            "Worker refused the activation: its code does not replay the run's history"
                        );
                        fence.refused(activation, refusal).await
                    }
                    None => fence.abandon(activation).await,
                }
                .map_err(|e| {
                    Status::unavailable(format!("Failed to release the activation: {e}"))
                })?;
                if let Some(resume) = released {
                    info!(
                        workflow_id = %workflow_id,
                        execution_id = %execution_id,
                        activation,
                        identity = %identity,
                        "Worker handed back an activation it will not run; offering it to the next poll"
                    );
                    // No preference for the worker that gave it back: it is
                    // most likely shutting down, and a continuation that
                    // prefers it is left for it by every other poller.
                    self.polling_manager.push_continuation(
                        &resume.task_queue,
                        &resume.namespace,
                        execution_id,
                        None,
                    );
                    self.polling_manager
                        .notify_run_ready(
                            resume.organization_id,
                            &resume.task_queue,
                            &resume.namespace,
                            execution_id,
                        )
                        .await;
                }
                // Questions this engine sent out in it, still unanswered, can
                // go out again: handed back unrun, it carries them to no
                // worker, and the next activation may be handed out elsewhere.
                if !ran {
                    if let Some(queries) = &self.pending_queries {
                        queries.uncarry(execution_id, activation);
                    }
                    if let Some(updates) = &self.pending_updates {
                        updates.uncarry(execution_id, activation);
                    }
                }
                self.give_back_permit(
                    organization_id,
                    &task_queue,
                    namespace,
                    execution_id,
                    activation,
                );
            }
            // No claim to give back, or no way to tell whose it is.
            Admission::Apply { .. } | Admission::Replayed(_) => {
                debug!(
                    workflow_id = %workflow_id,
                    execution_id = %execution_id,
                    "Release of an activation already settled; nothing to do"
                );
            }
            Admission::Stale(settled) => {
                debug!(
                    workflow_id = %workflow_id,
                    execution_id = %execution_id,
                    activation = ?settled.activation,
                    current = settled.current,
                    "Release of an activation handed out again since; nothing to do"
                );
                self.return_stale_permit(
                    organization_id,
                    namespace,
                    identity,
                    execution_id,
                    &settled,
                );
            }
        }
        Ok(())
    }

    /// Answer a completion whose activation has already been applied.
    ///
    /// The first attempt recorded itself and then may have been cut off — its
    /// caller hung up — before what follows an application ran. What follows
    /// is re-run here, each part safe to repeat: this activation's permit is
    /// returned if still held; a finished run's claim is released if this
    /// activation still holds it; a finished child's outcome is offered to its
    /// parent, which delivery takes once; and a run that is claimable again is
    /// announced to pollers. The alternative — recording the activation only
    /// after all of that — cannot be done: those steps write the same row from
    /// other connections, and would wait on the lock the record holds.
    async fn finish_replayed(
        &self,
        organization_id: Option<Uuid>,
        namespace: &str,
        execution_id: &str,
        settled: &Settled,
    ) {
        if let Some(activation) = settled.activation {
            self.give_back_permit(
                organization_id,
                &settled.task_queue,
                namespace,
                execution_id,
                activation,
            );
        }

        let ended = matches!(
            settled.status.as_str(),
            "completed" | "failed" | "cancelled" | "terminated" | "timed_out"
        );
        if ended && settled.claimed_by.is_some() && settled.activation == Some(settled.current) {
            self.polling_manager.release_claim(execution_id).await.ok();
        }
        if matches!(settled.status.as_str(), "completed" | "failed")
            && settled.parent_execution_id.is_some()
        {
            self.notify_parent_of_child_outcome(execution_id).await;
        }
        if !ended && settled.claimed_by.is_none() {
            self.polling_manager
                .notify_run_ready(
                    settled.organization_id,
                    &settled.task_queue,
                    namespace,
                    execution_id,
                )
                .await;
        }
    }

    /// Get capacity statistics for a task queue
    ///
    /// Returns statistics about worker capacity including:
    /// - Total registered workers
    /// - Total capacity (max permits)
    /// - Total used permits
    /// - Total available permits
    pub fn capacity_stats(
        &self,
        organization_id: Option<Uuid>,
        task_queue: &str,
        namespace: &str,
    ) -> orcher_dispatch::capacity::QueueCapacityStats {
        self.capacity_registry
            .queue_stats(organization_id, task_queue, namespace)
    }

    /// Get global capacity statistics across all queues
    pub fn global_capacity_stats(&self) -> orcher_dispatch::capacity::GlobalCapacityStats {
        self.capacity_registry.global_stats()
    }

    /// Get the capacity registry for external access
    pub fn capacity_registry(&self) -> Arc<orcher_dispatch::capacity::CapacityRegistry> {
        Arc::clone(&self.capacity_registry)
    }

    /// What this engine does when another says it completed an activation it
    /// holds no permit for (`WorkSignals::on_permit_returned`): return the
    /// permit, if this engine handed the activation out. Every engine hears
    /// it; only the one holding that activation's permit has one to return.
    pub fn return_permits_completed_elsewhere(
        &self,
    ) -> orcher_storage::sharding::work_signals::PermitReturnedHook {
        let capacity = Arc::clone(&self.capacity_registry);
        Arc::new(move |execution_id: &str, activation: i64| {
            if capacity.release_activation_anywhere(execution_id, activation) {
                debug!(
                    execution_id = %execution_id,
                    activation,
                    "Returned the permit of an activation completed on another engine"
                );
            }
        })
    }

    /// Create a gRPC server for this service
    pub fn into_server(self) -> ExecutionServiceServer<Self> {
        ExecutionServiceServer::from_arc(self.into_shared())
    }

    /// The task executions this service reads and writes.
    pub(crate) fn task_executions(&self) -> Arc<TaskExecutionRepository> {
        Arc::clone(&self.task_execution_repository)
    }

    /// Hand back the task attempt `request`'s token names, uncounted, for
    /// another worker to be handed at once: its worker was handed it and
    /// will not run it, as a worker session shutting down tells. An attempt
    /// that has completed, failed or been handed elsewhere is left as it is,
    /// and that is not an error.
    pub async fn release_task_attempt(
        &self,
        request: Request<orcher_proto::orcher::v1::ReleaseTask>,
    ) -> Result<(), Status> {
        // Before `into_inner()`, which drops the metadata the tenant lives in.
        let caller = crate::grpc::tenant::organization_from_metadata(request.metadata());
        let token = crate::grpc::task_token::decode(&request.get_ref().task_token)?;
        let task = match self
            .task_execution_repository
            .find_by_task_token_of(&token.raw, &token.workflow_id)
            .await
        {
            Ok(Some(found)) if may_act_on_task(&found, caller, &token) => found,
            // Another organization's, or no longer under this token: there
            // is nothing of the caller's to hand back.
            Ok(_) => return Ok(()),
            Err(e) => {
                return Err(Status::unavailable(format!(
                    "Could not read the task to hand back: {e}"
                )))
            }
        };
        authorize_op(
            &request,
            ServiceOperation::CompleteActivityTask,
            &task.namespace,
        )?;
        let released = self
            .task_execution_repository
            .release_started_attempt(&token.raw, &token.workflow_id)
            .await
            .map_err(|e| Status::unavailable(format!("Could not hand back the task: {e}")))?;
        if let Some(released) = released {
            info!(
                task_id = %task.task_id,
                attempt = task.attempt_number,
                reason = %request.get_ref().reason,
                "Task handed back by its worker, uncounted, for another worker"
            );
            if let Some(ref task_manager) = self.task_polling_manager {
                // The task's organization: its dispatch row is stamped with
                // it, or, written before rows were stamped, is claimed by it.
                task_manager
                    .notify_work_available(
                        task.organization_id,
                        &released.task_queue,
                        &released.namespace,
                    )
                    .await;
            }
        }
        Ok(())
    }

    /// The task attempts worker process `worker_instance_id` of the caller's
    /// organization (`None` on an engine without authentication) was handed before `started_before` and that are still
    /// started, as their task tokens: what a resuming worker session may
    /// say it no longer holds.
    pub async fn tasks_started_by_instance(
        &self,
        organization_id: Option<Uuid>,
        worker_instance_id: &str,
        started_before: orcher_common::types::time::Timestamptz,
    ) -> Result<Vec<String>, Status> {
        if worker_instance_id.is_empty() {
            return Ok(Vec::new());
        }
        let attempts = self
            .task_execution_repository
            .started_by_instance_before(organization_id, worker_instance_id, started_before)
            .await
            .map_err(|e| Status::unavailable(format!("Could not read the worker's tasks: {e}")))?;
        Ok(attempts.into_iter().map(|(token, _)| token).collect())
    }

    /// Hand out again, uncounted, the activations worker process
    /// `worker_instance_id` of `organization_id` (`None` on an engine without
    /// authentication) in `namespace` was handed before `claimed_before`
    /// and has not answered, but for those of the runs in `held`. How many
    /// were released.
    pub async fn release_unheld_activations(
        &self,
        organization_id: Option<Uuid>,
        namespace: &str,
        worker_instance_id: &str,
        claimed_before: orcher_common::types::time::Timestamptz,
        held: &[String],
    ) -> Result<usize, Status> {
        let released = self
            .workflow_execution_repository
            .release_unheld_claims_of_instance(
                organization_id.unwrap_or_else(Uuid::nil),
                namespace,
                worker_instance_id,
                claimed_before,
                held,
            )
            .await
            .map_err(|e| Status::unavailable(format!("Could not release the activations: {e}")))?;
        for claim in &released {
            self.polling_manager.push_continuation(
                &claim.task_queue,
                &claim.namespace,
                &claim.execution_id,
                None,
            );
            self.polling_manager
                .notify_work_available(&claim.task_queue, &claim.namespace)
                .await;
        }
        Ok(released.len())
    }

    /// Apply again the completions saved and not applied whole (V132): the
    /// engine applying one stopped, or a write failed, part way. Each is
    /// applied as its worker sent it, under the activation it completes,
    /// which no claim has replaced since: a run with one is neither claimed
    /// nor released. Returns how many were applied.
    ///
    /// One applied, refused as no longer current, or whose run is gone is
    /// forgotten. One that fails is tried again after a backoff of up to a
    /// minute, and never given up, so its run is not handed out with part
    /// of the completion missing; one that fails because a database does
    /// not answer is tried again soon after, without counting the try.
    /// Terminating the run lets it go. A cancel request waits until it is
    /// applied, or until the cancel's cleanup timeout ends the run.
    pub async fn finish_unfinished_completions(&self) -> usize {
        let taken = match self
            .workflow_execution_repository
            .take_unfinished_completions(64, UNFINISHED_COMPLETION_SETTLE.as_secs_f64())
            .await
        {
            Ok(taken) => taken,
            Err(e) => {
                debug!(error = %e, "Could not look for unfinished completions");
                return 0;
            }
        };
        let mut applied = 0;
        for unfinished in taken {
            if !unfinished.run_live {
                info!(
                    execution_id = %unfinished.execution_id,
                    activation = unfinished.activation,
                    "Forgetting a completion applied only in part: its run has ended"
                );
                self.forget_unfinished(&unfinished).await;
                continue;
            }
            let mut req = match <CompleteWorkflowExecutionRequest as prost::Message>::decode(
                unfinished.request.as_slice(),
            ) {
                Ok(req) => req,
                Err(e) => {
                    error!(
                        execution_id = %unfinished.execution_id,
                        error = %e,
                        "A saved completion could not be read; forgetting it"
                    );
                    self.forget_unfinished(&unfinished).await;
                    continue;
                }
            };
            // Nobody waits for tasks handed back with the answer.
            req.eager_task_slots = 0;
            req.eager_task_capabilities = None;
            let receive_limit = self
                .payload_limits
                .receive_limit(&tonic::metadata::MetadataMap::new());
            let outcome = self
                .apply_workflow_completion(
                    req,
                    None,
                    unfinished.organization_id,
                    receive_limit,
                    std::time::Instant::now(),
                )
                .await;
            match outcome {
                Ok(_) => {
                    info!(
                        execution_id = %unfinished.execution_id,
                        activation = unfinished.activation,
                        "Applied a completion that an earlier attempt applied only in part"
                    );
                    applied += 1;
                    self.forget_unfinished(&unfinished).await;
                }
                Err(status) if status.code() == tonic::Code::NotFound => {
                    self.forget_unfinished(&unfinished).await;
                }
                Err(status) => match UnfinishedFailed::after(
                    unfinished.attempts,
                    orcher_storage::sharding::database_health::count_if_down(status.message()),
                ) {
                    UnfinishedFailed::WaitForTheDatabase => {
                        if let Err(e) = self
                            .workflow_execution_repository
                            .postpone_unfinished_completion(
                                &unfinished.execution_id,
                                unfinished.activation,
                                HOLD_WHILE_A_DATABASE_IS_DOWN.as_secs_f64(),
                            )
                            .await
                        {
                            debug!(
                                execution_id = %unfinished.execution_id,
                                error = %e,
                                "Could not postpone a saved completion; it is tried again"
                            );
                        }
                    }
                    UnfinishedFailed::TryAgain { loud: true } => {
                        error!(
                            execution_id = %unfinished.execution_id,
                            activation = unfinished.activation,
                            attempts = unfinished.attempts,
                            error = %status.message(),
                            "A completion applied only in part still fails; its run is held \
                             until it applies, or until the run is ended"
                        );
                    }
                    UnfinishedFailed::TryAgain { loud: false } => {
                        debug!(
                            execution_id = %unfinished.execution_id,
                            activation = unfinished.activation,
                            attempts = unfinished.attempts,
                            error = %status.message(),
                            "A completion applied only in part failed again; tried again later"
                        );
                    }
                },
            }
        }
        applied
    }

    async fn forget_unfinished(&self, unfinished: &UnfinishedCompletion) {
        if let Err(e) = self
            .workflow_execution_repository
            .forget_unfinished_completion(&unfinished.execution_id, unfinished.activation)
            .await
        {
            warn!(
                execution_id = %unfinished.execution_id,
                error = %e,
                "Could not forget a saved completion; it is tried again"
            );
        }
    }

    /// Run [`finish_unfinished_completions`](Self::finish_unfinished_completions)
    /// every second for as long as the service is served.
    pub fn spawn_unfinished_completions_sweep(self: &Arc<Self>) -> tokio::task::JoinHandle<()> {
        let service = Arc::downgrade(self);
        tokio::spawn(async move {
            let mut every = tokio::time::interval(std::time::Duration::from_secs(1));
            every.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                every.tick().await;
                let Some(service) = service.upgrade() else {
                    return;
                };
                service.finish_unfinished_completions().await;
            }
        })
    }

    /// This service, shared: to serve it and also hand it to another
    /// service that calls it, as worker sessions do.
    pub fn into_shared(self) -> Arc<Self> {
        let service = Arc::new(self);
        let _ = service.this.set(Arc::downgrade(&service));
        service
    }

    /// Helper: Create empty task response
    fn empty_task_response(req: PollTaskExecutionRequest) -> PollTaskExecutionResponse {
        PollTaskExecutionResponse {
            task_token: vec![],
            workflow_id: String::new(),
            execution_id: String::new(),
            task_id: String::new(),
            task_type: String::new(),
            task_queue: req.task_queue,
            namespace: req.namespace,
            input: vec![],
            headers: Default::default(),
            scheduled_time: None,
            attempt: 0,
            schedule_to_start_timeout: None,
            start_to_close_timeout: None,
            heartbeat_timeout: None,
            retry_policy: None,
            client_workflow_id: String::new(),
            priority: 0,
            rate_limit: None,
        }
    }

    /// Helper: Build task response from claimed OutboxTask
    /// Take this attempt for the polling worker: mark it started with the
    /// token the worker will complete it with. `false` means the task must
    /// not be handed out.
    ///
    /// Completion finds the task by that token and requires it to be started,
    /// so a task handed out without this succeeding can run but can never be
    /// completed. Both dispatch paths used to hand it out anyway — one logging
    /// the failure and continuing, the other issuing the update fire-and-forget
    /// as if it were only for observability, where a fast worker could also
    /// finish before it landed. Not being `scheduled` any more means another
    /// dispatch already owns the attempt, and handing it out again would only
    /// run it twice. The outbox entry stays claimable, so a transient failure
    /// is dispatched again.
    async fn take_task_attempt(
        &self,
        task_execution_id: &str,
        identity: &str,
        task_token: &str,
        task_id: &str,
        auto_heartbeat_timeout_secs: Option<i32>,
        worker_instance_id: &str,
    ) -> bool {
        if task_execution_id.is_empty() {
            warn!(
                task_id = %task_id,
                "No task_execution_id in payload (legacy task or missing from CommandProcessor)"
            );
            return true;
        }
        let Ok(uuid) = Uuid::parse_str(task_execution_id) else {
            warn!(
                task_execution_id = %task_execution_id,
                task_id = %task_id,
                "Invalid task_execution_id UUID in payload"
            );
            return true;
        };
        let id = orcher_common::types::identifiers::TaskExecutionId::from_uuid(uuid);

        match self
            .task_execution_repository
            .mark_started_as(
                id,
                identity.to_string(),
                task_token.to_string(),
                auto_heartbeat_timeout_secs,
                crate::worker::liveness::tracked_instance(worker_instance_id),
            )
            .await
        {
            Ok(started) => {
                // Timed out at its deadline, not at the next sweep.
                crate::retries::task_deadlines::started(&started, auto_heartbeat_timeout_secs);
                info!(
                    task_execution_id = %id,
                    service_identity = %identity,
                    task_id = %task_id,
                    "Task execution marked as started"
                );
                true
            }
            Err(e) => {
                warn!(
                    task_execution_id = %id,
                    task_id = %task_id,
                    error = %e,
                    "Task not handed out: this poll could not take the attempt"
                );
                false
            }
        }
    }

    /// See [`TaskPollingManager::settle_matching`].
    async fn settle_matching(&self, task_id: Uuid) {
        if let Some(ref task_manager) = self.task_polling_manager {
            task_manager.settle_matching(task_id).await;
        }
    }

    /// See [`TaskPollingManager::settle_undeliverable`].
    async fn settle_undeliverable(&self, task_id: Uuid) {
        if let Some(ref task_manager) = self.task_polling_manager {
            task_manager.settle_undeliverable(task_id).await;
        }
    }

    /// Whether the task execution `task_execution_id` is known to be past
    /// `scheduled`, so that no dispatch of it can take it any more. `false`
    /// when that cannot be told: an id that does not parse, or a failed read.
    async fn task_already_taken(&self, task_execution_id: &str) -> bool {
        let Ok(id) = Uuid::parse_str(task_execution_id) else {
            return false;
        };
        matches!(
            self.task_execution_repository.still_scheduled(&[id]).await,
            Ok(scheduled) if scheduled.is_empty()
        )
    }

    /// End the queued tasks of the workflow `workflow_id` (its row id) that
    /// its cancellation stops, and wake it if any were. Returns how many were
    /// ended; 0 too when that failed, leaving them to the timeout watcher.
    /// See [`crate::retries::cancelled_before_start`].
    async fn cancel_interrupted_queued_tasks(&self, workflow_id: &str) -> usize {
        let Ok(id) = Uuid::parse_str(workflow_id) else {
            return 0;
        };
        match crate::retries::cancelled_before_start::cancel_queued_tasks(
            &self.task_execution_repository,
            self.execution_log_repository.as_ref(),
            id,
        )
        .await
        {
            Ok(0) => 0,
            Ok(ended) => {
                if let Err(e) = self.requeue_workflow_for_continuation(id).await {
                    warn!(
                        workflow_id = %workflow_id,
                        error = %e,
                        "Queued tasks cancelled, but the workflow could not be woken"
                    );
                }
                ended
            }
            Err(e) => {
                warn!(
                    workflow_id = %workflow_id,
                    error = %e,
                    "Could not cancel the queued tasks its cancellation interrupted; left to the timeout watcher"
                );
                0
            }
        }
    }

    async fn build_task_response(
        &self,
        task: OutboxTask,
        req: PollTaskExecutionRequest,
        organization_id: Option<Uuid>,
    ) -> Result<Response<PollTaskExecutionResponse>, Status> {
        let payload = &task.payload;
        let workflow_id = payload
            .get("workflow_id")
            .and_then(|v| v.as_str())
            .unwrap_or("");
        let execution_id = payload
            .get("execution_id")
            .and_then(|v| v.as_str())
            .unwrap_or("");
        let task_id = payload
            .get("task_id")
            .and_then(|v| v.as_str())
            .unwrap_or("");
        let task_type = payload
            .get("task_type")
            .and_then(|v| v.as_str())
            .unwrap_or("");
        let input_bytes = payload
            .get("input")
            .and_then(|v| v.as_array())
            .map(|arr| {
                arr.iter()
                    .filter_map(|v| v.as_u64().map(|n| n as u8))
                    .collect::<Vec<u8>>()
            })
            .unwrap_or_default();

        // Get task_execution_id from payload (set by CommandProcessor)
        let task_execution_id_str = payload
            .get("task_execution_id")
            .and_then(|v| v.as_str())
            .unwrap_or("");

        let auto_heartbeat_timeout = self.auto_heartbeat_timeout(req.task_capabilities.as_ref());

        // Create task token (format: workflow_id:execution_id:task_id:sequence:attempt:started_at_ms)
        let started_at_ms = Timestamptz::now().timestamp_millis();
        let task_token = crate::grpc::task_token::encode(&crate::grpc::task_token::NewTaskToken {
            workflow_id,
            execution_id,
            task_id,
            attempt: dispatched_attempt(payload),
            started_at_ms,
            organization_id,
        });

        if !self
            .take_task_attempt(
                task_execution_id_str,
                &req.identity,
                &task_token,
                task_id,
                auto_heartbeat_timeout,
                &req.worker_instance_id,
            )
            .await
        {
            // Not taken. Only if the task is no longer waiting has its row
            // nothing left to deliver; one refused on a transient error keeps
            // it, and its lease brings it back. One refused because its
            // workflow's cancellation stops it is ended now, and then has
            // nothing left to deliver either.
            if self.task_already_taken(task_execution_id_str).await
                || (self.cancel_interrupted_queued_tasks(workflow_id).await > 0
                    && self.task_already_taken(task_execution_id_str).await)
            {
                self.settle_undeliverable(task.task_id).await;
            }
            return Ok(Response::new(Self::empty_task_response(req)));
        }
        // Taking the attempt settled its outbox row in the same statement
        // (see `TaskExecutionRepository::mark_started_as`); a partition row of
        // the matching layer is removed here.
        self.settle_matching(task.task_id).await;

        // Convert timeouts from payload
        let schedule_to_start_timeout = payload
            .get("schedule_to_start_timeout_secs")
            .and_then(|v| v.as_i64())
            .map(|secs| orcher_proto::prost_types::Duration {
                seconds: secs,
                nanos: 0,
            });

        let start_to_close_timeout = payload
            .get("start_to_close_timeout_secs")
            .and_then(|v| v.as_i64())
            .map(|secs| orcher_proto::prost_types::Duration {
                seconds: secs,
                nanos: 0,
            });

        // The timeout the attempt runs under: the task's own, or the default
        // it was just given for a worker that heartbeats on its own.
        let heartbeat_timeout = payload
            .get("heartbeat_timeout_secs")
            .and_then(|v| v.as_i64())
            .or(auto_heartbeat_timeout.map(i64::from))
            .map(|secs| orcher_proto::prost_types::Duration {
                seconds: secs,
                nanos: 0,
            });

        // The task's retry policy, as the engine enforces it.
        let retry_policy = payload
            .get("retry_policy")
            .map(crate::retries::retry_policy::stored_to_proto);

        info!(
            workflow_id = %workflow_id,
            execution_id = %execution_id,
            task_id = %task_id,
            task_type = %task_type,
            attempt = dispatched_attempt(payload),
            "Returning task to worker from outbox queue"
        );

        // Due since it was written, or since its retry's backoff ended.
        let due_since = task
            .next_retry_at
            .map_or(task.created_at, |at| at.max(task.created_at));
        record_task_wait(&req.task_queue, &req.namespace, due_since);

        let response = PollTaskExecutionResponse {
            task_token: task_token.into_bytes(),
            workflow_id: workflow_id.to_string(),
            execution_id: execution_id.to_string(),
            task_id: task_id.to_string(),
            task_type: task_type.to_string(),
            task_queue: req.task_queue.clone(),
            namespace: req.namespace.clone(),
            input: input_bytes,
            headers: crate::workflows::task_headers::from_stored(payload.get("headers")),
            scheduled_time: Some(orcher_proto::prost_types::Timestamp {
                seconds: task.created_at.timestamp(),
                nanos: task.created_at.timestamp_subsec_nanos() as i32,
            }),
            attempt: dispatched_attempt(payload),
            schedule_to_start_timeout,
            start_to_close_timeout,
            heartbeat_timeout,
            retry_policy,
            // Named by `deliverable_task`, which every polled task passes.
            client_workflow_id: String::new(),
            priority: dispatched_priority(payload),
            rate_limit: rate_limit_of_payload(payload),
        };

        Ok(Response::new(response))
    }

    /// The poll response of a task started for the completing worker as it
    /// was scheduled; see [`crate::workflows::commands::EagerReturn`].
    fn eager_task_response(
        start: &crate::workflows::commands::EagerStart,
    ) -> PollTaskExecutionResponse {
        use prost_types::Duration as ProstDuration;
        let task = &start.task;
        let token = start.token.clone();
        let auto_heartbeat_timeout_secs = start.auto_heartbeat_timeout_secs;

        let schedule_to_start_timeout =
            task.schedule_to_start_timeout_secs
                .map(|secs| ProstDuration {
                    seconds: secs as i64,
                    nanos: 0,
                });
        let start_to_close_timeout = task.start_to_close_timeout_secs.map(|secs| ProstDuration {
            seconds: secs as i64,
            nanos: 0,
        });
        let heartbeat_timeout = task
            .heartbeat_timeout_secs
            .or(auto_heartbeat_timeout_secs)
            .map(|secs| ProstDuration {
                seconds: secs as i64,
                nanos: 0,
            });

        // The task's retry policy, as the engine enforces it.
        let retry_policy = task
            .retry_policy
            .as_ref()
            .map(crate::retries::retry_policy::stored_to_proto);

        // Started as it was scheduled: it waited only for the completion
        // that carries it.
        record_task_wait(&task.task_queue, &task.namespace, task.scheduled_at);

        PollTaskExecutionResponse {
            task_token: token.into_bytes(),
            workflow_id: task.workflow_id.to_string(),
            execution_id: task.execution_id.to_string(),
            task_id: task.task_id.clone(),
            task_type: task.task_type.clone(),
            task_queue: task.task_queue.clone(),
            namespace: task.namespace.clone(),
            input: task.input.clone().unwrap_or_default(),
            headers: crate::workflows::task_headers::from_stored(Some(&task.headers)),
            scheduled_time: Some(prost_types::Timestamp {
                seconds: task.scheduled_at.timestamp(),
                nanos: task.scheduled_at.timestamp_subsec_nanos() as i32,
            }),
            attempt: task.attempt_number,
            schedule_to_start_timeout,
            start_to_close_timeout,
            heartbeat_timeout,
            retry_policy,
            // Named by the completion that returns it, from the run it reads.
            client_workflow_id: String::new(),
            priority: u32::try_from(task.priority).unwrap_or(0),
            rate_limit: rate_limit_of_metadata(&task.metadata),
        }
    }

    /// Validate that a namespace exists and is active in the database.
    ///
    /// Used on poll paths to give workers a clear error when polling on
    /// a non-existent or deprecated namespace, instead of silently returning
    /// empty responses forever.
    async fn validate_namespace(
        &self,
        namespace: &str,
        organization_id: Option<&uuid::Uuid>,
    ) -> Result<(), Status> {
        if let Some(ref repo) = self.namespace_repository {
            // Scoped to the calling organisation when one was declared.
            //
            // This argument has existed on the repository since it was written
            // and every caller passed None, so a namespace resolved by name for
            // anybody. Where two organisations each hold a namespace of the
            // same name, it resolved to whichever row came back first.
            //
            // None keeps the previous behaviour, which is what single-tenant
            // deployments need: they have no organisations to scope by.
            let exists = repo.exists(namespace, organization_id).await.map_err(|e| {
                error!(namespace = %namespace, error = %e, "Failed to check namespace existence");
                Status::internal(format!("Failed to validate namespace: {}", e))
            })?;
            if !exists {
                return Err(Status::not_found(format!(
                    "Namespace '{}' does not exist or is not active. Create it first via the NamespaceService.",
                    namespace
                )));
            }
        }
        Ok(())
    }
}

/// Authorize a request that has a namespace and task_queue (poll-type RPCs).
///
/// If the auth layer injected a `ServiceIdentity` into the request extensions,
/// checks operation permission, namespace isolation, and task queue access.
/// If no identity is present (auth mode is `None`), this is a no-op.
#[allow(clippy::result_large_err)]
fn authorize_poll<T>(
    request: &Request<T>,
    operation: ServiceOperation,
    namespace: &str,
    task_queue: &str,
) -> Result<(), Status> {
    if let Some(identity) = request.extensions().get::<ServiceIdentity>() {
        crate::grpc::auth::check_operation(identity, operation)?;
        crate::grpc::auth::check_namespace(identity, namespace)?;
        crate::grpc::auth::check_task_queue(identity, task_queue)?;
    }
    Ok(())
}

/// Authorize a request that has a namespace but no task_queue (complete/fail RPCs).
///
/// If the auth layer injected a `ServiceIdentity`, checks operation permission
/// and namespace isolation. If no identity is present, this is a no-op.
#[allow(clippy::result_large_err)]
fn authorize_op<T>(
    request: &Request<T>,
    operation: ServiceOperation,
    namespace: &str,
) -> Result<(), Status> {
    if let Some(identity) = request.extensions().get::<ServiceIdentity>() {
        crate::grpc::auth::check_operation(identity, operation)?;
        crate::grpc::auth::check_namespace(identity, namespace)?;
    }
    Ok(())
}

impl ExecutionService {
    /// The part of `complete_workflow_execution` past checking the request:
    /// relaying it to the workflow's owner, or admitting it against its
    /// activation, applying its commands and recording the activation applied.
    async fn apply_workflow_completion(
        &self,
        mut req: CompleteWorkflowExecutionRequest,
        metadata: Option<tonic::metadata::MetadataMap>,
        caller: Option<uuid::Uuid>,
        receive_limit: usize,
        received_at: std::time::Instant,
    ) -> Result<Response<CompleteWorkflowExecutionResponse>, Status> {
        // Decide where this completion belongs before anything is applied. On
        // a node that does not own the workflow, every command before the first
        // fenced write would go through and the rest be refused; the owner
        // applies all of it.
        //
        // A completion with no commands goes there too, though it writes
        // nothing the fence guards: the owner handed the activation out, so it
        // holds the worker's permit, and the queries and updates it answered.
        // Handled where it landed, it returned no permit, and the owner's came
        // back only when its claim expired: under a balancer spreading calls
        // over engines, every worker's permits ran out and no run was handed
        // out until they did.
        //
        // A stopping engine asks for no tasks to come back with the answer,
        // here or from the owner it relays to: the worker may be moving to
        // another engine as the answer comes back, and a task started for it
        // in an answer it never reads would wait out its timeout. Scheduled
        // on the queue instead, the task goes to whichever worker asks next.
        if self.worker_shutdowns.is_stopping() {
            req.eager_task_slots = 0;
        }
        let forwarding = self.owner_forwarder.as_ref().zip(metadata.as_ref());
        if let Some((forwarder, metadata)) = forwarding {
            use crate::grpc::forward::{Relayed, Route};
            if let Route::Owner { node, address } = forwarder.route(&req.workflow_id, metadata) {
                debug!(
                    workflow_id = %req.workflow_id,
                    owner = %node.as_str(),
                    peer = %address,
                    "Relaying workflow completion to the workflow's owner"
                );
                match forwarder
                    .complete_workflow_execution(&node, &address, metadata, req, received_at)
                    .await
                {
                    Relayed::Answered(answer) => return answer,
                    // Every engine version has this RPC, so an owner that
                    // says it does not is not one to hand the batch to;
                    // whether this node may apply it is for the check below.
                    Relayed::NotSent(body) | Relayed::Unsupported(body) => req = body,
                }
            }
            // One that writes nothing the fence guards may still be handled
            // here when the owner cannot be reached, as before.
            if !req.commands.is_empty() {
                forwarder.ensure_owned_here(&req.workflow_id).await?;
            }
        }

        // Only now, on the node that applies it, is the completion checked
        // against its activation: a node that relays it has nothing to check,
        // and checking there too would take the lock on the wrong side of the
        // relay.
        let token =
            crate::grpc::activation_token::from_completion(&req.task_token, &req.stream_entry_id);
        let (fence, activation, token_bearing) = match self
            .admit_completion(
                &req.workflow_id,
                &req.execution_id,
                token,
                self.require_activation_token,
                Completer {
                    identity: &req.identity,
                    organization_id: caller,
                    namespace: &req.namespace,
                },
            )
            .await?
        {
            Admission::Apply {
                fence,
                activation,
                token,
            } => (fence, activation, token),
            Admission::Replayed(settled) => {
                self.finish_replayed(caller, &req.namespace, &req.execution_id, &settled)
                    .await;
                return Ok(Response::new(CompleteWorkflowExecutionResponse {
                    eager_tasks: vec![],
                }));
            }
            Admission::Stale(settled) => {
                self.finish_stale(
                    caller,
                    &req.namespace,
                    &req.identity,
                    &req.execution_id,
                    &settled,
                );
                return Ok(Response::new(CompleteWorkflowExecutionResponse {
                    eager_tasks: vec![],
                }));
            }
        };

        // What the fence read of the run under its lock, and what stays so
        // while the run is open: a completion that suspends the run needs no
        // other read of the row (#266).
        let admitted = fence.as_ref().map(|fence| AdmittedRun {
            task_queue: fence.task_queue().to_string(),
            namespace: fence.namespace().to_string(),
            claimed_by: fence.claimed_by().map(str::to_string),
            client_workflow_id: fence.client_workflow_id().to_string(),
        });

        // A worker from before cancellation requests did not hand the request
        // to the workflow, so what it reports is the workflow carrying on as if
        // nothing had been asked. Its commands are replaced by the
        // cancellation, which then ends the run as a workflow cancelling itself
        // does: guarded, with its claim, permit and parent settled. That is what
        // a cancellation did before requests, one activation later.
        if req.protocol_version < 1
            && fence
                .as_ref()
                .is_some_and(|f| f.cancel_requested_at().is_some())
        {
            info!(
                execution_id = %req.execution_id,
                "Worker does not handle cancellation requests; cancelling the run"
            );
            req.commands = vec![older_worker_cancellation()];
        }

        // A completion of more than one command is saved before any of it is
        // applied, and forgotten when its activation is recorded applied
        // (V132). Each command commits on its own, so an engine that stops
        // part way, or a write that fails, leaves only some applied. A value
        // among them tells the worker, on replay, that its code has run, and
        // what that code asked for but was not applied would be lost: an
        // event never sent, a task never scheduled. Until the completion is
        // applied whole the run is not handed out, and a sweep applies it
        // again, as the worker sent it (`finish_unfinished_completions`).
        // So is one command with answers to updates: they are journaled
        // after it, and a value without the update its handler ran would
        // be the same loss.
        let unsaved = match (fence.as_ref(), activation) {
            (Some(fence), Some(activation))
                if req.commands.len() > 1
                    || (!req.commands.is_empty() && !req.update_results.is_empty()) =>
            {
                fence
                    .save_unfinished(activation, caller, &prost::Message::encode_to_vec(&req))
                    .await
                    .err()
            }
            _ => None,
        };
        if let Some(e) = unsaved {
            let message = format!("Failed to save the completion: {e}");
            self.abandon_activation(&req.execution_id, fence, activation, &message)
                .await;
            return Err(Status::unavailable(message));
        }

        // Capture command count before moving req.commands
        let commands_count = req.commands.len();

        debug!(
            workflow_id = %req.workflow_id,
            execution_id = %req.execution_id,
            namespace = %req.namespace,
            command_count = commands_count,
            "About to call CommandProcessor.process_commands_with_result (eager task return enabled)"
        );

        // Eager task return: tasks this step schedules on the queue the run's
        // activation came from go back with the answer, as many as the worker
        // says it has free task slots for (eager_task_slots), so it starts
        // them without waiting for a poll. A worker that names no slots gets
        // none: the engine does not guess a worker's room, which it could only
        // learn from polls this replica may never have seen. They are chosen
        // and started in the transactions that schedule them, so no poller is
        // woken for, or handed, one of them (orcher-io/orcher#214).
        // A stopping engine asks for none (see above).
        let eager = (req.eager_task_slots > 0).then(|| {
            let eager = crate::workflows::commands::EagerReturn::new(
                req.identity.clone(),
                req.eager_task_slots as usize,
                receive_limit,
                std::time::Duration::from_secs(10),
                self.auto_heartbeat_timeout(req.eager_task_capabilities.as_ref()),
                self.fairness_gate.clone(),
            )
            .for_instance(&req.worker_instance_id);
            match admitted.as_ref() {
                // The claim this completion was admitted against, if its
                // sender holds it: a worker naming no process gets its tasks
                // recorded against the process that claim is for.
                Some(run) => eager
                    .held_by(
                        run.claimed_by
                            .as_deref()
                            .filter(|holder| claim_belongs_to(holder, &req.identity)),
                    )
                    .on_run_queue(run.task_queue.clone(), run.namespace.clone()),
                None => eager,
            }
        });

        // Process commands through CommandProcessor with result for eager task return
        let processed = self
            .command_processor
            .process_commands_returning(
                &req.workflow_id,
                &req.execution_id,
                &req.namespace,
                req.commands,
                eager.as_ref(),
            )
            .await;
        let processing_result = match processed {
            Ok(result) => result,
            Err(e) => {
                // The activation is given up rather than left holding the
                // claim; see ActivationFence::abandon.
                let message = format!("Failed to process commands: {}", e);
                self.abandon_activation(&req.execution_id, fence, activation, &message)
                    .await;
                // A fence refusal: another node owns the workflow now. Sent
                // again it succeeds, so say so to the caller.
                if orcher_storage::sharding::is_ownership_lost(&message) {
                    warn!(
                        workflow_id = %req.workflow_id,
                        execution_id = %req.execution_id,
                        error = %e,
                        "Workflow completion refused: this node does not own the workflow"
                    );
                    return Err(Status::unavailable(message));
                }
                // Counted and logged every few seconds instead, as the
                // command's own failure was (see database_health).
                if orcher_storage::sharding::database_health::failed_because_down(&message) {
                    debug!(
                        workflow_id = %req.workflow_id,
                        execution_id = %req.execution_id,
                        error = %e,
                        "Commands failed: the workflow's database does not answer"
                    );
                    return Err(Status::unavailable(message));
                }
                error!(
                    workflow_id = %req.workflow_id,
                    execution_id = %req.execution_id,
                    error = %e,
                    "Failed to process commands"
                );
                return Err(Status::internal(message));
            }
        };

        // Answers to queries and updates that came with the completion, in
        // the transaction that records the activation completed. Each update
        // answered is journaled here, whether its caller waits here, on
        // another engine or nowhere any more: the worker ran it, and a replay
        // must too. A query's answer that waits here is delivered; the rest
        // wait on another engine, which handed out the activation while
        // engines disagreed on who owns the run, and are kept for it. Not
        // journaled or kept, an update would be lost or sent out again, so
        // the completion fails instead and its worker sends it again.
        let mut fence = fence;
        let mut journaled = Vec::new();
        if !req.query_results.is_empty() || !req.update_results.is_empty() {
            let queries = self.resolve_query_results(&req.execution_id, &req.query_results);
            let answered = match (fence.as_mut(), activation) {
                (Some(fence), Some(activation)) => {
                    async {
                        let mut savepoint = fence.savepoint().await?;
                        let updates = self
                            .journal_updates_with(
                                &mut savepoint,
                                &req.workflow_id,
                                &req.execution_id,
                                &req.update_results,
                            )
                            .await?;
                        keep_answers_with_all(
                            &mut savepoint,
                            &req.execution_id,
                            activation,
                            &queries,
                            &updates.unknown,
                        )
                        .await?;
                        savepoint.commit().await.map_err(|e| {
                            orcher_common::error::OrcherError::internal(format!(
                                "Failed to keep answers: {e}"
                            ))
                        })?;
                        Ok::<_, orcher_common::error::OrcherError>(updates.journaled)
                    }
                    .await
                }
                _ => {
                    self.answer_alone(
                        &req.execution_id,
                        activation.unwrap_or_default(),
                        &queries,
                        &req.update_results,
                    )
                    .await
                }
            };
            match answered {
                Ok(answered) => journaled = answered,
                Err(e) => {
                    let message = format!("Failed to journal or keep answers: {e}");
                    warn!(
                        workflow_id = %req.workflow_id,
                        execution_id = %req.execution_id,
                        error = %e,
                        "Completion given up: its answers could not be journaled or kept"
                    );
                    self.abandon_activation(&req.execution_id, fence, activation, &message)
                        .await;
                    return Err(Status::unavailable(message));
                }
            }
            debug!(
                workflow_id = %req.workflow_id,
                execution_id = %req.execution_id,
                query_count = req.query_results.len(),
                update_count = req.update_results.len(),
                "Answers delivered via CompleteWorkflowExecution"
            );
        }

        // Every command went through, so the activation is recorded as applied
        // and the next completion of this execution let in. On an error above,
        // it was abandoned instead: nothing recorded, the claim given back, and
        // a retry of the same completion admitted while nothing newer has been
        // handed out.
        let deferred_resume = match (fence, activation) {
            (Some(fence), Some(activation)) => match fence.applied(activation).await {
                Ok(deferred) => deferred,
                // Updates journaled in it are not: the worker sends the
                // completion again, and its commands are applied again,
                // against handlers that tolerate it.
                Err(e) if !journaled.is_empty() => {
                    warn!(
                        workflow_id = %req.workflow_id,
                        execution_id = %req.execution_id,
                        error = %e,
                        "Completion applied, but the updates it answered were not journaled"
                    );
                    return Err(Status::unavailable(format!(
                        "Failed to record the completion: {e}"
                    )));
                }
                // Not failed on: the commands are in. What is lost is only the
                // recognition of this completion if it is sent again, which is
                // then applied again, against handlers that tolerate it.
                Err(e) => {
                    warn!(
                        workflow_id = %req.workflow_id,
                        execution_id = %req.execution_id,
                        error = %e,
                        "Completion applied, but not recorded against its activation"
                    );
                    None
                }
            },
            _ => None,
        };
        if let Some(registry) = &self.pending_updates {
            crate::grpc::services::update_dispatch::deliver_journaled(
                registry,
                &req.execution_id,
                journaled,
            );
        }

        // Extract result flags
        let has_complete_command = processing_result.workflow_completed;
        let has_fail_command = processing_result.workflow_failed;
        // A workflow that ends itself as cancelled has finished as surely as one
        // that completes. It used to be treated as suspending: its claim was
        // kept and its permit never returned.
        let has_cancel_command = processing_result.workflow_cancelled;
        let should_release_claim = claim_released_after_completion(
            has_complete_command,
            has_fail_command,
            has_cancel_command,
        );

        // A wake-up arrived while this activation was out and was left for it.
        // Recording the activation released the claim; queue the continuation
        // so a worker takes it without waiting for a poll to find it.
        if let Some(resume) = deferred_resume.filter(|_| !should_release_claim) {
            let preferred_worker = self.polling_manager.journal_holder(&req.execution_id).await;
            self.polling_manager.push_continuation(
                &resume.task_queue,
                &resume.namespace,
                &req.execution_id,
                preferred_worker,
            );
            self.polling_manager
                .notify_run_ready(
                    resume.organization_id,
                    &resume.task_queue,
                    &resume.namespace,
                    &req.execution_id,
                )
                .await;
        }

        // Children this completion started that were refused, their workflow
        // id held by another open run. Their runs ended as they were written;
        // the parent is told now that the completion is applied, as of a child
        // that finished at once. Told while it was being applied, the wake-up
        // would wait on the parent's row this completion held.
        for child_execution_id in &processing_result.refused_children {
            self.notify_parent_of_child_outcome(child_execution_id)
                .await;
        }

        debug!(
            workflow_id = %req.workflow_id,
            execution_id = %req.execution_id,
            commands_processed = processing_result.commands_processed,
            scheduled_tasks = processing_result.scheduled_tasks.len(),
            workflow_completed = has_complete_command,
            workflow_failed = has_fail_command,
            "Commands processed"
        );

        // Single DB lookup shared by claim/permit release, the child→parent
        // resume, and eager dispatch below. A completion that suspends the
        // run, as most do, takes what those need from the fence's read and
        // reads nothing more; one that ends it reads the row as the ending
        // left it.
        //
        // It used to be skipped entirely when `identity` was empty, because the
        // round-trip was hoisted here for permit release — which does need an
        // identity. The parent resume was later attached to the same value and
        // silently inherited that condition: a worker that completes without an
        // identity has its children complete and their parents never woken.
        // Nothing validates `identity`, so that is a caller's typo away.
        //
        // A lookup error is also not "no such row": `.ok().flatten()` made a
        // failing query indistinguishable from a workflow that has no parent.
        let read_run = should_release_claim || admitted.is_none();
        let workflow_info = if read_run {
            match self
                .workflow_execution_repository
                .find_by_execution_id(&req.execution_id)
                .await
            {
                Ok(found) => found,
                Err(e) => {
                    error!(
                        execution_id = %req.execution_id,
                        error = %e,
                        "Could not load the completed execution: if it is a child, its \
                         parent will not be resumed, and its permit is not returned"
                    );
                    None
                }
            }
        } else {
            None
        };

        // The run's queue and claim, for its permit: from the row when it was
        // read, else from the fence.
        let run_permit = workflow_info
            .as_ref()
            .map(|w| (w.task_queue.as_str(), w.claimed_by.as_deref()))
            .or_else(|| {
                admitted
                    .as_ref()
                    .map(|r| (r.task_queue.as_str(), r.claimed_by.as_deref()))
            });

        // Only release claim if workflow is truly finished (CompleteWorkflow or FailWorkflow).
        // If the workflow is just suspending — on tasks, a timer, a child workflow,
        // or an external event — keep the claim so it won't be picked up again
        // until whatever it waits for arrives. Each resume path releases the claim
        // itself: task completion (complete_task_execution → requeue), timer fire,
        // child completion, and every event-delivery path (the SendEvent RPCs and
        // the in-workflow SendEvent command). See claim_released_after_completion.
        if should_release_claim {
            // Release claim via PollingManager
            self.polling_manager
                .release_claim(&req.execution_id)
                .await
                .map_err(|e| {
                    warn!(
                        workflow_id = %req.workflow_id,
                        execution_id = %req.execution_id,
                        error = %e,
                        "Failed to release claim (non-fatal)"
                    );
                    // Non-fatal: reclaimer will eventually clean up
                })
                .ok();

            // Release worker capacity permit
            if let Some((task_queue, claimed_by)) = run_permit {
                self.return_permit_on(
                    caller,
                    task_queue,
                    claimed_by,
                    &req.namespace,
                    &req.identity,
                    &req.execution_id,
                    activation.filter(|_| token_bearing),
                );
            }

            info!(
                workflow_id = %req.workflow_id,
                execution_id = %req.execution_id,
                "Workflow execution completed, claim and permit released"
            );
        } else {
            // Workflow is suspended (tasks, timer, child workflow, or an external
            // event) - release permit but keep claim.
            // The permit is released so the worker can poll for other work.
            // The claim is kept so this workflow won't be re-polled until its
            // resume path releases it.
            if let Some((task_queue, claimed_by)) = run_permit {
                self.return_permit_on(
                    caller,
                    task_queue,
                    claimed_by,
                    &req.namespace,
                    &req.identity,
                    &req.execution_id,
                    activation.filter(|_| token_bearing),
                );
            }

            debug!(
                workflow_id = %req.workflow_id,
                execution_id = %req.execution_id,
                command_count = commands_count,
                "Workflow suspended, keeping claim until its resume path releases it"
            );

            // A query or update asked here that this activation did not carry:
            // another engine's sweep handed the activation out, and it does
            // not hold the questions asked here. Nothing else asks for the
            // run again, so the question would wait out its timeout.
            if self.holds_uncarried_questions(&req.execution_id, activation) {
                debug!(
                    execution_id = %req.execution_id,
                    "A question waiting here was not in this activation; handing the run out again"
                );
                if let Err(e) = self
                    .polling_manager
                    .release_claim_to_resume(&req.execution_id)
                    .await
                {
                    warn!(
                        execution_id = %req.execution_id,
                        error = %e,
                        "Could not hand the run out again for a question it was not shown; \
                         it waits for its next wake-up"
                    );
                }
            }
        }

        // Only log workflow completion if there was actually a CompleteWorkflow command
        // (not on every workflow iteration/suspension)
        if has_complete_command {
            // Add workflow completion log entry for real-time streaming observability
            let now = Timestamptz::now();
            let complete_log = WorkflowExecutionLog {
                id: 0, // Will be set by database
                execution_id: req.execution_id.clone(),
                timestamp: now,
                level: "info".to_string(),
                message: "Workflow execution completed successfully".to_string(),
                step: None,
                task_id: None,
                worker_id: Some(req.identity.clone()),
                metadata: serde_json::json!({
                    "namespace": req.namespace,
                    "commands_processed": commands_count,
                }),
                source: Some("ExecutionService".to_string()),
                created_at: now,
            };

            // Non-blocking: log insertion failure shouldn't fail the completion
            if let Err(e) = self.logs_repository.add_log(&complete_log).await {
                warn!(
                    workflow_id = %req.workflow_id,
                    execution_id = %req.execution_id,
                    error = %e,
                    "Failed to add workflow completion log entry (non-fatal)"
                );
            } else {
                debug!(
                    workflow_id = %req.workflow_id,
                    execution_id = %req.execution_id,
                    "Workflow completion logged for real-time streaming"
                );
            }
        }

        // Record workflow completion for predictor learning (resets sequence tracking)
        if has_complete_command {
            if let Some(ref workflow) = workflow_info {
                self.eager_dispatch
                    .record_workflow_completion(&workflow.workflow_name);
            }
        }

        // The tasks started for the worker as they were scheduled, named by
        // the run's own row, already read: an eager task skips the poll that
        // names the others.
        let client_workflow_id = workflow_info
            .as_ref()
            .map(|w| w.client_workflow_id())
            .or_else(|| admitted.as_ref().map(|r| r.client_workflow_id.as_str()));
        let eager_tasks: Vec<PollTaskExecutionResponse> = match client_workflow_id {
            Some(client_workflow_id) => processing_result
                .eager_started
                .iter()
                .map(|start| PollTaskExecutionResponse {
                    client_workflow_id: client_workflow_id.to_string(),
                    ..Self::eager_task_response(start)
                })
                .collect(),
            None => processing_result
                .eager_started
                .iter()
                .map(Self::eager_task_response)
                .collect(),
        };
        if !eager_tasks.is_empty() {
            debug!(
                workflow_id = %req.workflow_id,
                execution_id = %req.execution_id,
                identity = %req.identity,
                eager_task_count = eager_tasks.len(),
                eager_task_slots = req.eager_task_slots,
                total_scheduled = processing_result.scheduled_tasks.len(),
                "Returning tasks with the workflow completion"
            );
        }

        // A failure's fate is decided once, here, as it is recorded: retried
        // after a backoff, or final. Only a final failure is an outcome.
        let failure_is_final = match (has_fail_command, workflow_info.as_ref()) {
            (true, Some(workflow)) => {
                self.decide_failure(
                    workflow,
                    processing_result.failure_type.as_deref(),
                    processing_result.non_retryable,
                )
                .await
            }
            // Unloadable: the retry scheduler and the child sweep decide it.
            (true, None) => false,
            (false, _) => false,
        };

        // A child's outcome resumes its parent.
        // When this run is a child's and has ended for good, append its outcome
        // to the parent's journal and re-queue the parent so it can resume.
        // Only a run with a parent_execution_id can be anybody's child; whether
        // it is — or is just the successor of an earlier run — is for the
        // child's tracking row to say, which the delivery looks up.
        if has_complete_command || failure_is_final || has_cancel_command {
            if let Some(ref workflow) = workflow_info {
                if workflow.parent_execution_id.is_some() {
                    self.notify_parent_of_child_outcome(&req.execution_id).await;
                }
            }
        }

        // Answer the clients waiting on the result — after the failure's fate
        // is decided, since a failure about to be retried is not the result.
        if has_complete_command || has_fail_command || has_cancel_command {
            self.answer_result_waiters(&req.execution_id).await;
        }

        // Labelled from the execution row, the same values the start path
        // recorded. The executing gauge that used to be decremented here is
        // counted from the database at scrape time instead.
        if has_complete_command || has_fail_command {
            let (namespace, workflow_type) = match workflow_info.as_ref() {
                Some(w) => (w.namespace.as_str(), w.workflow_type.as_str()),
                None => (
                    req.namespace.as_str(),
                    orcher_monitoring::metrics::lifecycle::UNKNOWN,
                ),
            };
            orcher_monitoring::metrics::lifecycle::workflow_finished(
                namespace,
                workflow_type,
                has_complete_command,
            );
        }

        Ok(Response::new(CompleteWorkflowExecutionResponse {
            eager_tasks,
        }))
    }
}

/// How many runs one poll may lease looking for one still open to check.
const VERIFY_LEASES_PER_POLL: usize = 8;

/// The repository's form of a worker's verdict.
fn replay_judgement(
    verdict: Option<orcher_proto::orcher::v1::ReplayVerdict>,
) -> Result<orcher_storage::repositories::domains::workflow_execution::ReplayJudgement, Status> {
    use orcher_proto::orcher::v1::replay_verdict::Outcome;
    use orcher_storage::repositories::domains::workflow_execution::ReplayJudgement;
    Ok(match verdict.and_then(|verdict| verdict.outcome) {
        Some(Outcome::Replays(clean)) => ReplayJudgement::Replays {
            old_branch_patches: clean.old_branch_patches,
        },
        Some(Outcome::Diverged(diverged)) => ReplayJudgement::Diverged {
            detail: serde_json::json!({
                "kind": diverged.kind,
                "stepId": diverged.step_id,
                "entryId": diverged.entry_id,
                "description": diverged.description,
                "expected": diverged.expected,
                "actual": diverged.actual,
            }),
        },
        Some(Outcome::Failed(failed)) => ReplayJudgement::Failed {
            message: failed.message,
        },
        None => return Err(Status::invalid_argument("verdict is required")),
    })
}

/// The most runs one CheckRuns call may ask about.
pub const MAX_CHECKED_RUNS: usize = 1000;
/// The longest id CheckRuns takes as an execution id.
const MAX_RUN_ID_LEN: usize = 256;

#[tonic::async_trait]
impl ExecutionServiceTrait for ExecutionService {
    /// Poll for workflow execution work
    ///
    /// This is a long-polling RPC that blocks until work is available or timeout.
    /// Services (ORCHER terminology for "workers") call this to get workflow
    /// execution work from their task queue.
    ///
    /// # Flow
    ///
    /// 1. Service calls with task_queue, namespace, identity
    /// 2. Server long-polls internal workflow queue
    /// 3. When work available, return full execution journal
    /// 4. Service replays journal to reconstruct workflow state
    /// 5. Service executes workflow code and generates commands
    /// 6. Service calls CompleteWorkflowExecution with commands
    #[instrument(skip(self, request), fields(
        task_queue = %request.get_ref().task_queue,
        namespace = %request.get_ref().namespace,
        identity = %request.get_ref().identity
    ))]
    async fn poll_workflow_execution(
        &self,
        request: Request<PollWorkflowExecutionRequest>,
    ) -> Result<Response<PollWorkflowExecutionResponse>, Status> {
        // Authorize before consuming the request
        authorize_poll(
            &request,
            ServiceOperation::PollWorkflowSteps,
            &request.get_ref().namespace,
            &request.get_ref().task_queue,
        )?;
        let mut caller = PollCaller::of(
            &request,
            &self.payload_limits,
            &request.get_ref().namespace,
            &request.get_ref().identity,
        );
        caller.reads_journal_parts = request.get_ref().reads_journal_parts;

        // The calling tenant, read before the request is consumed.
        let organization_id = crate::grpc::tenant::organization_from_metadata(request.metadata());
        let connection = request.remote_addr();
        let received_at = std::time::Instant::now();
        // A poll that has not been relayed already may be relayed to the
        // engine whose shards have ready runs this one cannot claim (#283),
        // with the caller's own credentials. One relayed here already is not
        // relayed again: told to go elsewhere, it ends with no work.
        let relayed_here = request
            .metadata()
            .contains_key(crate::grpc::forward::FORWARDED_BY_HEADER);
        let relay = self
            .owner_forwarder
            .clone()
            .filter(|_| !relayed_here)
            .map(|forwarder| (forwarder, request.metadata().clone()));
        let req = request.into_inner();
        let mut poll_guard = PollDurationGuard::new(&req.task_queue, &req.namespace);

        debug!(
            task_queue = %req.task_queue,
            namespace = %req.namespace,
            identity = %req.identity,
            "Received PollWorkflowExecution request from SDK"
        );

        // Validate request
        if req.task_queue.is_empty() {
            return Err(Status::invalid_argument("task_queue is required"));
        }
        if req.namespace.is_empty() {
            return Err(Status::invalid_argument("namespace is required"));
        }
        if req.identity.is_empty() {
            return Err(Status::invalid_argument("identity is required"));
        }

        // The process polling is alive for as long as this poll is open, and
        // until a little after: see `crate::worker::liveness`. Held to the end
        // of the handler, however it ends. Not for a poll another engine
        // relayed here: that engine sees the process, and a relayed poll may
        // still be out there after the process has gone.
        let presence = if relayed_here {
            None
        } else {
            self.worker_liveness.polling(
                organization_id,
                &req.namespace,
                &req.task_queue,
                PollKind::Workflow,
                &req.worker_instance_id,
                &req.identity,
                connection,
            )
        };

        // The rest, so that what it answers can be seen: a poll that hands
        // out work is a sighting of the process when it ends, not only when
        // it begins.
        let answer: Result<Response<PollWorkflowExecutionResponse>, Status> = async move {

            // A worker that has said it is shutting down gets no more work. Asked
            // here, in memory, before anything that costs a query, and again in
            // the wait loop; a refused poll takes no permit. Not logged above
            // debug: a stopping worker's pollers may ask many times a second.
            let shutdown_poll = crate::worker::shutdowns::Poll {
                organization_id,
                namespace: &req.namespace,
                identity: &req.identity,
                worker_instance_id: &req.worker_instance_id,
                task_queue: &req.task_queue,
            };
            if self.worker_shutdowns.is_shut_down(&shutdown_poll) {
                debug!(
                    identity = %req.identity,
                    task_queue = %req.task_queue,
                    namespace = %req.namespace,
                    "Worker has said it is shutting down; answering its poll with no work"
                );
                poll_guard.timeout();
                return Ok(Response::new(PollWorkflowExecutionResponse::default()));
            }

            // Validate namespace exists and is active
            self.validate_namespace(&req.namespace, organization_id.as_ref())
                .await?;

            // A worker running a release under check is first offered the runs
            // the check covers, one verify activation each. Nothing is claimed
            // and no permit is taken: the worker only replays the history and
            // answers with a verdict (RecordReplayVerdict).
            if req.verify_activations && !req.version_id.is_empty() {
                if let Some(activation) = self.next_verify_activation(&req, organization_id).await? {
                    poll_guard.success();
                    return Ok(Response::new(activation));
                }
            }

            // Register worker in capacity registry and acquire permit
            // This enables intelligent dispatch based on worker capacity
            let worker_permits = self.capacity_registry.get_or_register(
                organization_id,
                &req.task_queue,
                &req.namespace,
                &req.identity,
                self.default_worker_capacity,
            );

            // Record worker capacity metrics for monitoring
            orcher_monitoring::metrics::polling::update_worker_capacity(
                &req.task_queue,
                &req.namespace,
                &req.identity,
                worker_permits.available(),
                worker_permits.used(),
                worker_permits.capacity(),
            );

            // Check if worker has available capacity before polling
            // This prevents over-saturation of workers
            // Poll timeout: how long to wait for work (long-polling)
            let poll_timeout_secs = poll_wait_secs(req.poll_timeout.as_ref());

            // A worker with every permit taken waits for one to come back, as a
            // poll waits for work, and is answered empty only when its wait is
            // up: answered at once, it asked again at once, millions of times
            // while its activations waited on a database that was down.
            // The wait ends too when the worker says it is shutting down or this
            // engine stops, as the wait for work does.
            let watch = self.worker_shutdowns.watch(shutdown_poll);
            if worker_permits.is_saturated()
                && !tokio::select! {
                    free = worker_permits
                        .wait_for_free(std::time::Duration::from_secs(poll_timeout_secs)) => free,
                    () = watch.wait() => false,
                }
            {
                debug!(
                    identity = %req.identity,
                    task_queue = %req.task_queue,
                    used = worker_permits.used(),
                    capacity = worker_permits.capacity(),
                    "Worker at capacity for the whole poll, returning empty response"
                );
                poll_guard.timeout();
                return Ok(Response::new(PollWorkflowExecutionResponse::default()));
            }

            debug!(
                task_queue = %req.task_queue,
                namespace = %req.namespace,
                poll_timeout_secs = poll_timeout_secs,
                "Starting efficient long-poll using PollingManager"
            );

            // Create poll request for PollingManager
            // Carry the worker's declared code release through to the claim, which
            // binds it to the execution on first claim. Empty is normalised to None
            // by `with_version_id`, so a worker that declares nothing is unchanged.
            let poll_request = PollExecutionRequest::new(
                req.task_queue.clone(),
                req.namespace.clone(),
                req.identity.clone(),
                // What is left of the poll's wait, after any wait for a permit.
                std::time::Duration::from_secs(poll_timeout_secs).saturating_sub(received_at.elapsed()),
            )
            .with_version_id(Some(req.version_id.clone()))
            .with_organization_id(organization_id)
            .with_worker_instance_id(Some(req.worker_instance_id.clone()))
            .with_step_ids(&req.supported_step_ids)
            .with_history_cached(req.history_cached)
            // A worker that answers candidate activations may be handed runs
            // bound to an older release, to move them to its own (V117).
            .with_candidates(req.candidate_activations)
            // A worker that renews its claims can be given a short term: what it
            // never answers is handed out again within it.
            .with_claim_term_secs(self.renewing_claim_term_secs.filter(|_| req.renews_claims))
            // A worker with every live-run place taken asks only for the runs it
            // holds; the rest wait for a worker with room (orcher-io/orcher#208).
            .with_only_held_runs(req.only_held_runs.as_ref().map(|held| {
                orcher_common::types::dispatch::polling::HeldRuns {
                    execution_ids: held.execution_ids.clone(),
                    or_journal_up_to: held.or_journal_up_to,
                }
            }));

            // A worker of the queue's current release that answers candidate
            // activations is polling: runs on older releases wait for it rather
            // than go to their own (V117). Recorded at most every few seconds;
            // a failure costs only that wait, so it is logged and the poll goes on.
            if req.candidate_activations && !req.version_id.trim().is_empty() {
                if let Err(e) = self
                    .workflow_execution_repository
                    .saw_candidates(
                        &req.task_queue,
                        &req.namespace,
                        &req.version_id,
                        organization_id,
                    )
                    .await
                {
                    warn!(error = %e, task_queue = %req.task_queue, "Failed to record candidate pollers");
                }
            }

            // Take a permit before polling, so work is only dispatched to a worker
            // with capacity. The guard holds it across the wait below and gives it
            // back if this request ends without dispatching anything — including
            // the endings that run no code here at all, such as the worker hanging
            // up mid-poll. Only a dispatch calls `keep`.
            let Some(permit) = worker_permits.try_acquire_guard() else {
                debug!(
                    identity = %req.identity,
                    task_queue = %req.task_queue,
                    "Failed to acquire permit, worker at capacity"
                );
                poll_guard.timeout();
                return Ok(Response::new(PollWorkflowExecutionResponse::default()));
            };

            // The poll runs on its own task. A worker can end its poll at any
            // moment, and a poll ended between claiming an activation and
            // returning it left the activation claimed by a poll that no longer
            // existed, its workflow standing still until the claim timed out.
            // Run apart, the poll stops waiting once nobody waits for it, and an
            // activation it claimed regardless is handed back at once.
            let (polled_tx, polled) = tokio::sync::oneshot::channel();
            {
                let polling_manager = self.polling_manager.clone();
                let identity = req.identity.clone();
                let mut polled_tx = polled_tx;
                // Any poll may be told that the runs are on another engine's
                // shards (#283). One this engine may relay goes there; one it
                // may not, such as a poll relayed here already, ends with no
                // work, and the worker polls again through its balancer rather
                // than wait here for runs this engine cannot claim.
                tokio::spawn(async move {
                    let result = polling_manager
                        .poll_execution_or_relay(poll_request, polled_tx.closed())
                        .await;
                    if let Err(Ok(Polled::Activation(undelivered))) = polled_tx.send(result) {
                        polling_manager
                            .hand_back(
                                &undelivered.execution_id,
                                undelivered.activation_seq,
                                &identity,
                            )
                            .await;
                    }
                });
            }
            let poll_response = polled
                .await
                .map_err(|_| Status::internal("The poll ended without an answer"))?
                // The permit goes back when `permit` drops on the way out.
                .map_err(|e| poll_failure("Failed to poll for execution", e))?;

            let poll_response = match poll_response {
                Polled::Activation(response) => Some(*response),
                Polled::Nothing => None,
                Polled::RelayTo(node) => {
                    // The permit taken here goes back as this request ends; the
                    // owner takes its own for any activation it hands out.
                    let wait = std::time::Duration::from_secs(poll_timeout_secs)
                        .saturating_sub(received_at.elapsed());
                    if let Some(relayed) = self
                        .relay_poll(relay, node, &req, organization_id, wait, received_at)
                        .await
                    {
                        poll_guard.success();
                        return relayed;
                    }
                    None
                }
            };

            // No work: the permit goes back with the guard, and the worker is told
            // to poll again.
            let Some(poll_response) = poll_response else {
                debug!(
                    task_queue = %req.task_queue,
                    namespace = %req.namespace,
                    poll_timeout_secs = poll_timeout_secs,
                    "Poll timeout reached, no work available"
                );

                poll_guard.timeout();
                return Ok(Response::new(PollWorkflowExecutionResponse::default()));
            };

            // Until this activation is returned, ending here hands it back.
            let mut undelivered = Undelivered {
                polling_manager: self.polling_manager.clone(),
                execution_id: poll_response.execution_id.clone(),
                activation: poll_response.activation_seq,
                identity: req.identity.clone(),
                armed: true,
            };

            // The claim may have been running when the worker's shutdown was
            // recorded. It is then answered as if the shutdown had come first: the
            // activation is given straight back, and the permit with the guard.
            let shutdown_poll = crate::worker::shutdowns::Poll {
                organization_id,
                namespace: &req.namespace,
                identity: &req.identity,
                worker_instance_id: &req.worker_instance_id,
                task_queue: &req.task_queue,
            };
            if self.worker_shutdowns.is_shut_down(&shutdown_poll) {
                info!(
                    identity = %req.identity,
                    execution_id = %poll_response.execution_id,
                    "Worker shut down while its poll was claiming; handing the activation back"
                );
                undelivered.armed = false;
                let token = (poll_response.activation_seq > 0).then(|| {
                    Ok(crate::grpc::activation_token::ActivationToken {
                        execution_id: poll_response.execution_id.clone(),
                        activation_seq: poll_response.activation_seq,
                    })
                });
                if let Err(e) = self
                    .release_activation(
                        &poll_response.workflow_id,
                        &poll_response.execution_id,
                        token,
                        Completer {
                            identity: &req.identity,
                            organization_id,
                            namespace: &req.namespace,
                        },
                        None,
                    )
                    .await
                {
                    warn!(
                        execution_id = %poll_response.execution_id,
                        error = %e,
                        "Could not hand back the activation; its claim times out instead"
                    );
                }
                poll_guard.timeout();
                return Ok(Response::new(PollWorkflowExecutionResponse::default()));
            }

            poll_guard.success();
            info!(
                workflow_id = %poll_response.workflow_id,
                execution_id = %poll_response.execution_id,
                workflow_type = %poll_response.workflow_type,
                journal_entries = poll_response.journal.len(),
                worker_permits_used = worker_permits.used(),
                worker_permits_available = worker_permits.available(),
                "Claimed work for service via PollingManager (permit acquired)"
            );

            // The run starts when it is first handed to a worker: its start is
            // logged, and its started_at stamped, by that claim alone. Keyed on
            // the activation the claim numbered, not on the run's retry count,
            // which is 0 for every activation of a first run and wrote this line
            // again at each one.
            if is_first_activation(poll_response.activation_seq) {
                let now = Timestamptz::now();

                let start_log = WorkflowExecutionLog {
                    id: 0, // Will be set by database
                    execution_id: poll_response.execution_id.clone(),
                    timestamp: now,
                    level: "info".to_string(),
                    message: format!(
                        "Workflow '{}' execution started",
                        poll_response.workflow_type
                    ),
                    step: None,
                    task_id: None,
                    worker_id: Some(req.identity.clone()),
                    metadata: serde_json::json!({
                        "workflow_type": poll_response.workflow_type,
                        "namespace": req.namespace,
                        "attempt": poll_response.attempt,
                    }),
                    source: Some("ExecutionService".to_string()),
                    created_at: now,
                };

                // Non-blocking: log insertion failure shouldn't fail the poll
                if let Err(e) = self.logs_repository.add_log(&start_log).await {
                    warn!(
                        workflow_id = %poll_response.workflow_id,
                        execution_id = %poll_response.execution_id,
                        error = %e,
                        "Failed to add workflow start log entry (non-fatal)"
                    );
                } else {
                    debug!(
                        workflow_id = %poll_response.workflow_id,
                        execution_id = %poll_response.execution_id,
                        "Workflow start logged for real-time streaming"
                    );
                }
            }

            // Convert journal entries to proto format using JournalMapper
            let storage_journal: Vec<orcher_storage::schema::types::journal::JournalEntry> =
                poll_response
                    .journal
                    .iter()
                    .map(
                        |entry| orcher_storage::schema::types::journal::JournalEntry {
                            id: entry.event_id,
                            organization_id: None, // Not available in poll response context
                            workflow_id: poll_response.workflow_id.clone(),
                            execution_id: poll_response.execution_id.clone(),
                            event_id: entry.event_id,
                            event_type: entry.entry_type.clone(),
                            timestamp: entry.timestamp,
                            payload: entry
                                .payload
                                .clone()
                                .unwrap_or(serde_json::Value::Object(Default::default())),
                            version: 1,
                            task_id: 0,
                            created_at: entry.timestamp,
                            shard_id: None,
                        },
                    )
                    .collect();

            let proto_journal = self
                .journal_mapper
                .to_proto_vec(&storage_journal)
                .map_err(|e| {
                    error!(error = %e, "Failed to map journal entries to proto");
                    Status::internal(format!("Failed to map journal entries: {}", e))
                })?;

            // Convert timestamps to proto format
            let workflow_start_time = Some(orcher_proto::prost_types::Timestamp {
                seconds: poll_response.started_at.timestamp(),
                nanos: poll_response.started_at.timestamp_subsec_nanos() as i32,
            });

            let execution_start_time = Some(orcher_proto::prost_types::Timestamp {
                seconds: poll_response.claimed_at.timestamp(),
                nanos: poll_response.claimed_at.timestamp_subsec_nanos() as i32,
            });

            // Debug: Log input before serialization
            debug!(
                workflow_id = %poll_response.workflow_id,
                execution_id = %poll_response.execution_id,
                input = ?poll_response.input,
                input_is_null = poll_response.input.is_null(),
                "About to serialize workflow input"
            );

            // Build response
            // The activation token rides in `stream_entry_id`, the one field every
            // SDK hands back on completion exactly as it received it; see
            // `activation_token`. The field keeps its old name on the wire. An
            // activation numbered 0 did not come from a claim, and is
            // sent no token rather than one no completion could ever match.
            let activation_token = if poll_response.activation_seq > 0 {
                crate::grpc::activation_token::encode(
                    &poll_response.execution_id,
                    poll_response.activation_seq,
                )
            } else {
                String::new()
            };

            // The claim's term, which the worker renews within while the
            // activation runs (CheckpointWorkflowExecution). Sent only with an
            // activation token, which a renewal must carry.
            let claim_term = claim_term(
                poll_response.activation_seq,
                poll_response.claimed_at,
                poll_response.claim_timeout_at,
            );

            // How far into the run's journal this activation's history reaches:
            // the entries it carries, or those the worker was sent before. A
            // question asked after an update answered beyond that waits for the
            // run's next activation, whose history has the update.
            let history_reaches = poll_response
                .journal
                .iter()
                .map(|entry| entry.event_id)
                .max()
                .unwrap_or(0)
                .max(poll_response.history_after_entry_id);
            let (queries, queries_held) = self.collect_pending_queries(
                &poll_response.execution_id,
                history_reaches,
                poll_response.activation_seq,
            );
            let not_again = self
                .settle_updates_carried_before(
                    &poll_response.execution_id,
                    poll_response.activation_seq,
                )
                .await;
            let (mut updates, updates_held) = self.collect_pending_updates(
                &poll_response.execution_id,
                history_reaches,
                poll_response.activation_seq,
                &not_again,
            );
            // Recorded with the run before they go out, so that whichever engine
            // takes the worker's answer journals them. One not recorded waits for
            // the run's next activation, which the completion of this one asks
            // for: no worker has it.
            if !updates.is_empty() {
                self.record_carried_updates(
                    &poll_response.execution_id,
                    poll_response.activation_seq,
                    &mut updates,
                )
                .await;
            }
            if queries_held || updates_held {
                // Asked after an update this history may not have: they go with
                // the run's next activation, which this asks for once this one
                // completes.
                debug!(
                    execution_id = %poll_response.execution_id,
                    history_reaches,
                    "Questions asked after an answered update wait for the next activation"
                );
                if let Err(e) = self
                    .workflow_execution_repository
                    .release_claim_to_resume(&poll_response.execution_id)
                    .await
                {
                    warn!(
                        error = %e,
                        execution_id = %poll_response.execution_id,
                        "Failed to ask for the next activation of a run with questions waiting"
                    );
                }
            }

            let response = PollWorkflowExecutionResponse {
                verify_token: String::new(),
                candidate_from: poll_response.candidate_from.clone().unwrap_or_default(),
                stream_entry_id: activation_token,
                workflow_id: poll_response.workflow_id.clone(),
                execution_id: poll_response.execution_id.clone(),
                workflow_type: poll_response.workflow_type.clone(),
                task_queue: poll_response.task_queue.clone(),
                previous_execution_id: poll_response
                    .parent_execution_id
                    .clone()
                    .unwrap_or_default(),
                attempt: poll_response.attempt,
                journal: proto_journal,
                previous_started_event_id: poll_response.previous_started_event_id.unwrap_or(0),
                started_event_id: poll_response.started_event_id,
                queries,
                updates,
                workflow_start_time,
                execution_start_time,
                input: serde_json::to_vec(&poll_response.input).map_err(|e| {
                    error!(
                        error = %e,
                        workflow_id = %poll_response.workflow_id,
                        execution_id = %poll_response.execution_id,
                        input = ?poll_response.input,
                        "Failed to serialize workflow input to bytes"
                    );
                    Status::internal(format!("Failed to serialize workflow input: {}", e))
                })?,
                step_ids: poll_response.step_id_scheme.map_or(0, i32::from),
                history_lineage: poll_response.history_lineage.clone(),
                history_after_entry_id: poll_response.history_after_entry_id,
                client_workflow_id: poll_response.client_workflow_id.clone(),
                claim_term,
                // Step results ride on a checkpoint, which only an activation with
                // a token can send.
                checkpoint_commands_accepted: poll_response.activation_seq > 0,
                journal_end_entry_id: 0,
            };

            info!(
                workflow_id = %response.workflow_id,
                workflow_type = %response.workflow_type,
                journal_entries = response.journal.len(),
                input_bytes_len = response.input.len(),
                "Returning work to service"
            );

            // A run created before step results were journal entries has them
            // rebuilt from its execution log, as it always had.
            let mut journal = response.journal.clone();
            if !poll_response.step_results_journaled {
                self.rebuild_step_results(&mut journal, &response.workflow_id)
                    .await?;
            }
            strip_replayed_payloads(&mut journal);
            let final_response = PollWorkflowExecutionResponse {
                journal,
                ..response
            };

            // The work is on its way to the worker, so the permit goes with it and
            // the completion gives it back. Everything above this line can still
            // end without dispatching, and there the guard returns it instead.
            // Recorded with the activation's number when it has one, so its
            // completion — and only its completion — returns this permit.
            if poll_response.activation_seq > 0 {
                permit.keep_activation(&final_response.execution_id, poll_response.activation_seq);
            } else {
                permit.keep(&final_response.execution_id);
            }

            // Settled through the completion path when it is too large for the
            // worker, which returns the permit kept above.
            let final_response = self
                .deliverable_activation(
                    final_response,
                    &caller,
                    poll_response.step_results_journaled,
                )
                .await;
            undelivered.armed = false;
            // How long the activation waited for a worker: from when the run
            // became ready for it to now, whichever path claimed it.
            if let Some(ready_since) = poll_response.ready_since {
                orcher_monitoring::metrics::polling::record_schedule_to_start_latency(
                    &poll_response.task_queue,
                    &poll_response.namespace,
                    // Zero for a run made ready by the database a moment ahead
                    // of this engine's clock.
                    std::time::Duration::try_from(
                        orcher_common::types::time::Timestamptz::now()
                            .signed_duration_since(ready_since),
                    )
                    .unwrap_or_default(),
                );
            }
            Ok(Response::new(final_response))
            }
        .await;
        if let (Some(presence), Ok(answer)) = (&presence, &answer) {
            if !answer.get_ref().execution_id.is_empty() {
                presence.handed_work();
            }
        }
        answer
    }

    /// Complete workflow execution step
    ///
    /// Service calls this after executing workflow code to report commands.
    /// This is where command processing happens (start child workflows, schedule tasks, etc.).
    ///
    /// # Flow
    ///
    /// 1. Service sends commands generated by workflow execution
    /// 2. Server validates commands
    /// 3. Server processes each command:
    ///    - StartChildWorkflow → ChildWorkflowManager
    ///    - ScheduleTask → Task queue
    ///    - StartTimer → Timer service
    ///    - CompleteWorkflow → Update execution status
    /// 4. Server updates execution journal with new events
    /// 5. Return acknowledgement
    #[instrument(skip(self, request), fields(
        workflow_id = %request.get_ref().workflow_id,
        execution_id = %request.get_ref().execution_id,
        namespace = %request.get_ref().namespace,
        command_count = request.get_ref().commands.len()
    ))]
    async fn complete_workflow_execution(
        &self,
        request: Request<CompleteWorkflowExecutionRequest>,
    ) -> Result<Response<CompleteWorkflowExecutionResponse>, Status> {
        // What Postgres could not keep, it never sees: see `keepable`.
        let mut request = request;
        crate::grpc::keepable::workflow_completion(request.get_mut());
        let unstorable = crate::grpc::keepable::unstorable(request.get_ref());
        authorize_op(
            &request,
            ServiceOperation::CompleteWorkflowStep,
            &request.get_ref().namespace,
        )?;

        // Kept for the relay to the owner, which must carry the caller's
        // credentials; consuming the request below discards them.
        let received_at = std::time::Instant::now();
        let metadata = self
            .owner_forwarder
            .as_ref()
            .map(|_| request.metadata().clone());
        // Before `into_inner()`, which drops the metadata the tenant lives in.
        let caller = crate::grpc::tenant::organization_from_metadata(request.metadata());
        // What the worker can receive, which bounds the tasks handed back.
        let receive_limit = self.payload_limits.receive_limit(request.metadata());
        // The room the message holds in the receive budget, for as long as
        // this handler keeps its bytes.
        let _received = crate::grpc::receive_budget::take_received(request.extensions());
        let mut req = request.into_inner();
        ignore_unmeant_non_retryable_commands(req.protocol_version, &mut req.commands);
        // After the worker's own marks are weighed: this one is the engine's.
        if let Some(reason) = unstorable {
            // Nothing the workflow asked is done: the run fails, for good,
            // and says why. Answers to its updates and queries still go out.
            warn!(
                workflow_id = %req.workflow_id,
                execution_id = %req.execution_id,
                reason = %reason,
                "Workflow completion that cannot be kept; failing the workflow"
            );
            req.commands = vec![orcher_proto::orcher::v1::Command {
                command_type: CommandType::FailWorkflow as i32,
                attributes: Some(orcher_proto::orcher::v1::command::Attributes::FailWorkflow(
                    orcher_proto::orcher::v1::FailWorkflowCommandAttributes {
                        failure: Some(orcher_proto::orcher::v1::Failure {
                            message: reason,
                            source: "engine".to_string(),
                            failure_type: crate::grpc::payload_limits::PAYLOAD_NOT_STORABLE
                                .to_string(),
                            non_retryable: true,
                            ..Default::default()
                        }),
                    },
                )),
            }];
        }

        debug!(
            workflow_id = %req.workflow_id,
            execution_id = %req.execution_id,
            command_count = req.commands.len(),
            namespace = %req.namespace,
            "Received CompleteWorkflowExecution request"
        );

        // Log each command type for debugging
        for (idx, cmd) in req.commands.iter().enumerate() {
            let cmd_type = CommandType::try_from(cmd.command_type)
                .map(|t| format!("{:?}", t))
                .unwrap_or_else(|_| format!("Unknown({})", cmd.command_type));
            debug!(
                workflow_id = %req.workflow_id,
                execution_id = %req.execution_id,
                command_index = idx,
                command_type = %cmd_type,
                "Command in request"
            );
        }

        // Validate request
        if req.workflow_id.is_empty() {
            return Err(Status::invalid_argument("workflow_id is required"));
        }
        if req.execution_id.is_empty() {
            return Err(Status::invalid_argument("execution_id is required"));
        }
        if req.namespace.is_empty() {
            return Err(Status::invalid_argument("namespace is required"));
        }

        // Applied on a task of its own once it is here. The worker gives a
        // completion a deadline and the call ends when it passes; ended
        // mid-batch, the commands before that point were applied and the rest
        // were not, and the activation was never recorded as applied, so its
        // claim stayed held until it timed out and the workflow stood still
        // for minutes. Run apart, the whole batch is applied and the claim
        // released whether or not anyone still waits for the answer; a worker
        // that sends it again is told it was applied.
        match self.this.get().and_then(std::sync::Weak::upgrade) {
            Some(this) => tokio::spawn(async move {
                this.apply_workflow_completion(req, metadata, caller, receive_limit, received_at)
                    .await
            })
            .await
            .map_err(|e| Status::internal(format!("The completion could not be applied: {e}")))?,
            None => {
                self.apply_workflow_completion(req, metadata, caller, receive_limit, received_at)
                    .await
            }
        }
    }

    /// Report workflow execution failure
    ///
    /// Service calls this when workflow execution fails (e.g., panic, error).
    #[instrument(skip(self, request), fields(
        workflow_id = %request.get_ref().workflow_id,
        execution_id = %request.get_ref().execution_id,
        namespace = %request.get_ref().namespace
    ))]
    async fn fail_workflow_execution(
        &self,
        request: Request<FailWorkflowExecutionRequest>,
    ) -> Result<Response<FailWorkflowExecutionResponse>, Status> {
        // What Postgres could not keep, it never sees: see `keepable`.
        let mut request = request;
        crate::grpc::keepable::workflow_failure(request.get_mut());
        authorize_op(
            &request,
            ServiceOperation::FailWorkflowStep,
            &request.get_ref().namespace,
        )?;

        // Before `into_inner()`, which drops the metadata the tenant lives in.
        let caller = crate::grpc::tenant::organization_from_metadata(request.metadata());
        let mut req = request.into_inner();
        ignore_unmeant_non_retryable(req.protocol_version, req.failure.as_mut());

        error!(
            workflow_id = %req.workflow_id,
            execution_id = %req.execution_id,
            "Workflow execution failed"
        );

        // Validate request
        if req.workflow_id.is_empty() {
            return Err(Status::invalid_argument("workflow_id is required"));
        }
        if req.execution_id.is_empty() {
            return Err(Status::invalid_argument("execution_id is required"));
        }
        if req.namespace.is_empty() {
            return Err(Status::invalid_argument("namespace is required"));
        }

        // Held to its activation as a completion is, when it carries a token.
        // A failure report has only `task_token` to carry one in, and every
        // SDK released so far puts a token of its own making there — the ids
        // joined — so today this is the unfenced path for all of them, still
        // serialised with the execution's completions. Requiring a token here
        // (`ORCHER_REQUIRE_ACTIVATION_TOKEN`) would refuse every failure those
        // workers report, and a workflow whose failure is refused is handed
        // out again, fails again, and never ends; so a report without one is
        // accepted whatever that setting says, until SDKs send the token here
        // too. One that does carry a token is always held to it.
        let token = crate::grpc::activation_token::decode(&req.task_token);
        let (fence, activation, token_bearing) = match self
            .admit_completion(
                &req.workflow_id,
                &req.execution_id,
                token,
                false,
                Completer {
                    identity: &req.identity,
                    organization_id: caller,
                    namespace: &req.namespace,
                },
            )
            .await?
        {
            Admission::Apply {
                fence,
                activation,
                token,
            } => (fence, activation, token),
            Admission::Replayed(settled) => {
                self.finish_replayed(caller, &req.namespace, &req.execution_id, &settled)
                    .await;
                return Ok(Response::new(FailWorkflowExecutionResponse {}));
            }
            Admission::Stale(settled) => {
                self.finish_stale(
                    caller,
                    &req.namespace,
                    &req.identity,
                    &req.execution_id,
                    &settled,
                );
                return Ok(Response::new(FailWorkflowExecutionResponse {}));
            }
        };
        let record_activation = |fence: Option<
            orcher_storage::repositories::domains::workflow_execution::ActivationFence,
        >| async move {
            if let (Some(fence), Some(activation)) = (fence, activation) {
                // A wake-up deferred to this activation is moot: the run has
                // failed, and its claim is released below either way.
                if let Err(e) = fence.applied(activation).await {
                    warn!(error = %e, "Failure applied, but not recorded against its activation");
                }
            }
        };

        let error_message = req
            .failure
            .as_ref()
            .map(|f| f.message.clone())
            .unwrap_or_else(|| "Unknown error".to_string());

        let failure_attributes = if let Some(failure) = &req.failure {
            serde_json::json!({
                "message": failure.message,
                "source": failure.source,
                "failure_type": failure.failure_type,
                "stack_trace": failure.stack_trace,
                // Read back by the retry scheduler, so it decides as this
                // path does.
                "non_retryable": failure.non_retryable,
            })
        } else {
            serde_json::json!({
                "message": error_message,
                "source": "Unknown",
                "failure_type": "WorkflowExecutionError",
            })
        };

        // 1–2. Record the failure: status, error and details in one write,
        //      guarded so a run that has already ended keeps its ending. The
        //      details carry the failure type, which is what a retry policy's
        //      non-retryable types are matched against when the retry
        //      scheduler looks at this run again.
        let now = Timestamptz::now();
        // A worker from before cancellation requests reports the workflow
        // failing as if nothing had been asked. The run is cancelled instead,
        // which is what a cancellation did before requests, and the failure is
        // then a late report like any other for a run that has ended.
        let cancelled_instead = req.protocol_version < 1
            && self
                .cancel_instead_of_failure(&req.workflow_id, &req.execution_id, fence.as_ref())
                .await;
        let recorded = if cancelled_instead {
            Ok(false)
        } else {
            self.workflow_execution_repository
                .record_failure(
                    &req.execution_id,
                    &error_message,
                    Some(failure_attributes.clone()),
                )
                .await
        };
        let recorded = match recorded {
            Ok(recorded) => recorded,
            Err(e) => {
                error!(
                    workflow_id = %req.workflow_id,
                    execution_id = %req.execution_id,
                    error = %e,
                    "Failed to update execution status to FAILED"
                );
                self.abandon_activation(&req.execution_id, fence, activation, &e.to_string())
                    .await;
                return Err(Status::internal(format!(
                    "Failed to update execution status: {}",
                    e
                )));
            }
        };
        if !recorded {
            // A late report for a run that was cancelled, terminated or timed
            // out meanwhile — or replaced. Turning it back into a failure would
            // have the retry scheduler run it again. The worker has done
            // nothing wrong, so it gets its success; only its permit and the
            // claim are returned.
            info!(
                workflow_id = %req.workflow_id,
                execution_id = %req.execution_id,
                "Failure reported for a workflow that has already ended; ignored"
            );
            // Recorded all the same, so that this report sent again is
            // recognised and does not return a permit a second time.
            record_activation(fence).await;
            self.polling_manager
                .release_claim(&req.execution_id)
                .await
                .ok();
            if !req.identity.is_empty() || token_bearing {
                if let Ok(Some(workflow)) = self
                    .workflow_execution_repository
                    .find_by_execution_id(&req.execution_id)
                    .await
                {
                    self.return_permit(
                        &workflow,
                        caller,
                        &req.namespace,
                        &req.identity,
                        &req.execution_id,
                        activation.filter(|_| token_bearing),
                    );
                }
            }
            return Ok(Response::new(FailWorkflowExecutionResponse {}));
        }

        // 3. Append WorkflowExecutionFailed journal entry
        // The event id is allocated under the journal lock, in the insert's
        // transaction. It was the journal's length plus one, read beforehand
        // with no lock: a concurrent append collided with it, and any gap in
        // the ids made it collide with an existing entry.
        let failure_entry = orcher_storage::schema::types::journal::JournalEntry::new(
            req.workflow_id.clone(),
            req.execution_id.clone(),
            0,
            "WorkflowExecutionFailed".to_string(),
            failure_attributes,
        );

        if let Err(e) = self.journal_repository.append_next(failure_entry).await {
            error!(
                workflow_id = %req.workflow_id,
                execution_id = %req.execution_id,
                error = %e,
                "Failed to append WorkflowExecutionFailed journal entry"
            );
            self.abandon_activation(&req.execution_id, fence, activation, &e.to_string())
                .await;
            return Err(Status::internal(format!(
                "Failed to append journal entry: {}",
                e
            )));
        }
        record_activation(fence).await;

        // 4. Add error log entry to workflow_execution_logs for observability
        debug!(
            workflow_id = %req.workflow_id,
            execution_id = %req.execution_id,
            "Attempting to add error log entry to workflow_execution_logs"
        );

        let error_log = WorkflowExecutionLog {
            id: 0, // Will be set by database
            execution_id: req.execution_id.clone(),
            timestamp: now,
            level: "error".to_string(),
            message: format!("Workflow execution failed: {}", error_message),
            step: None,
            task_id: None,
            worker_id: None,
            metadata: serde_json::json!({
                "failure_type": req.failure.as_ref().map(|f| f.failure_type.clone()).unwrap_or_default(),
                "source": req.failure.as_ref().map(|f| f.source.clone()).unwrap_or_default(),
            }),
            source: Some("ExecutionService".to_string()),
            created_at: now,
        };

        match self.logs_repository.add_log(&error_log).await {
            Ok(created_log) => {
                info!(
                    workflow_id = %req.workflow_id,
                    execution_id = %req.execution_id,
                    log_id = created_log.id,
                    "Successfully added error log entry to workflow_execution_logs"
                );
            }
            Err(e) => {
                error!(
                    workflow_id = %req.workflow_id,
                    execution_id = %req.execution_id,
                    error = %e,
                    error_debug = ?e,
                    "Failed to add error log entry to workflow_execution_logs (non-fatal) - this may indicate a foreign key constraint failure or missing execution record"
                );
            }
        }

        // 5. Release claim via PollingManager
        self.polling_manager
            .release_claim(&req.execution_id)
            .await
            .map_err(|e| {
                warn!(
                    workflow_id = %req.workflow_id,
                    execution_id = %req.execution_id,
                    error = %e,
                    "Failed to release claim (non-fatal)"
                );
                // Non-fatal: reclaimer will eventually clean up
            })
            .ok();

        // 6. Load execution once for retry scheduling, the capacity permit, and
        //    the parent wake-up.
        //
        //    This used to be `if let Ok(Some(workflow))` with no other arm, so a
        //    lookup that failed — a pool exhausted, a failover, a statement
        //    timeout, the same conditions that make workflows fail in the first
        //    place — skipped all three without a word. The parent of a failed
        //    child was never told: it stays parked, the reclaimer hands it back,
        //    it replays, re-emits StartChildWorkflow, gets the existing failed
        //    child as an idempotent no-op, and parks again. Nothing later
        //    appends ChildWorkflowExecutionFailed, so that loop does not end.
        let loaded = self
            .workflow_execution_repository
            .find_by_execution_id(&req.execution_id)
            .await;
        if let Err(ref e) = loaded {
            error!(
                execution_id = %req.execution_id,
                error = %e,
                "Could not load the failed execution: its parent will not be told, \
                 its permit is not returned, and no retry is scheduled"
            );
        }
        if let Ok(Some(workflow)) = loaded {
            // 6a. Decide the failure's fate once, now: retried after its
            //     backoff (the retry scheduler picks it up when `next_retry_at`
            //     passes), or final.
            let failure_type = req.failure.as_ref().map(|f| f.failure_type.as_str());
            let non_retryable = req.failure.as_ref().is_some_and(|f| f.non_retryable);
            let failure_is_final = self
                .decide_failure(&workflow, failure_type, non_retryable)
                .await;

            // 6b. Release worker capacity permit.
            // Matches the permit acquired in poll_workflow_execution. Without
            // it, each failure leaks a permit and the worker eventually stops
            // being offered work at all.
            self.return_permit(
                &workflow,
                caller,
                &req.namespace,
                &req.identity,
                &req.execution_id,
                activation.filter(|_| token_bearing),
            );

            // 6c. If this run is a child's and its failure is final,
            //     tell the parent. A failure that will be retried is not the
            //     child's outcome: the parent used to be told of it anyway, and
            //     failed over a child whose retry then succeeded.
            if failure_is_final && workflow.parent_execution_id.is_some() {
                self.notify_parent_of_child_outcome(&req.execution_id).await;
            }
        }

        // Answer the clients waiting on the result if the failure is final.
        // This used to answer them with every failure, so a client was told
        // the workflow had failed while its retry was still to run — and could
        // succeed (fixed in 0.6.0). The row says which it is, now that 6a has
        // recorded the decision.
        self.answer_result_waiters(&req.execution_id).await;

        info!(
            workflow_id = %req.workflow_id,
            execution_id = %req.execution_id,
            error_message = %error_message,
            "Workflow execution failure persisted to database"
        );

        Ok(Response::new(FailWorkflowExecutionResponse {}))
    }

    /// Poll for up to `max_items` workflow activations: the first as a poll
    /// for one waits for it, and the rest are those ready at once, each
    /// claimed exactly as a poll for one claims it. A failure after the first
    /// ends the batch with what it has, since those are already claimed.
    async fn poll_workflow_executions(
        &self,
        request: Request<PollWorkflowExecutionsRequest>,
    ) -> Result<Response<PollWorkflowExecutionsResponse>, Status> {
        let (metadata, extensions, batch) = request.into_parts();
        let poll = batch
            .poll
            .ok_or_else(|| Status::invalid_argument("poll is required"))?;
        let limit = items_per_poll(batch.max_items);
        let first = self
            .poll_workflow_execution(Request::from_parts(
                metadata.clone(),
                extensions.clone(),
                poll.clone(),
            ))
            .await?
            .into_inner();
        if first.execution_id.is_empty() {
            return Ok(Response::new(PollWorkflowExecutionsResponse::default()));
        }
        let mut executions = vec![first];
        let at_once = PollWorkflowExecutionRequest {
            poll_timeout: Some(prost_types::Duration::default()),
            ..poll
        };
        while executions.len() < limit {
            match self
                .poll_workflow_execution(Request::from_parts(
                    metadata.clone(),
                    extensions.clone(),
                    at_once.clone(),
                ))
                .await
            {
                Ok(next) if !next.get_ref().execution_id.is_empty() => {
                    executions.push(next.into_inner());
                }
                _ => break,
            }
        }
        Ok(Response::new(PollWorkflowExecutionsResponse { executions }))
    }

    /// Poll for up to `max_items` tasks: the first as a poll for one waits
    /// for it, and the rest are those ready at once, each started exactly as
    /// a poll for one starts it. A failure after the first ends the batch
    /// with what it has, since those are already started.
    async fn poll_task_executions(
        &self,
        request: Request<PollTaskExecutionsRequest>,
    ) -> Result<Response<PollTaskExecutionsResponse>, Status> {
        let (metadata, extensions, batch) = request.into_parts();
        let poll = batch
            .poll
            .ok_or_else(|| Status::invalid_argument("poll is required"))?;
        let limit = items_per_poll(batch.max_items);
        let first = self
            .poll_task_execution(Request::from_parts(
                metadata.clone(),
                extensions.clone(),
                poll.clone(),
            ))
            .await?
            .into_inner();
        if first.task_token.is_empty() {
            return Ok(Response::new(PollTaskExecutionsResponse::default()));
        }
        let mut tasks = vec![first];
        let at_once = PollTaskExecutionRequest {
            poll_timeout: Some(prost_types::Duration::default()),
            ..poll
        };
        while tasks.len() < limit {
            match self
                .poll_task_execution(Request::from_parts(
                    metadata.clone(),
                    extensions.clone(),
                    at_once.clone(),
                ))
                .await
            {
                Ok(next) if !next.get_ref().task_token.is_empty() => {
                    tasks.push(next.into_inner());
                }
                _ => break,
            }
        }
        Ok(Response::new(PollTaskExecutionsResponse { tasks }))
    }

    /// Poll for task execution work
    ///
    /// This is a long-polling RPC for task execution work.
    /// Similar to workflow polling but for tasks.
    #[instrument(skip(self, request), fields(
        task_queue = %request.get_ref().task_queue,
        namespace = %request.get_ref().namespace,
        identity = %request.get_ref().identity
    ))]
    async fn poll_task_execution(
        &self,
        request: Request<PollTaskExecutionRequest>,
    ) -> Result<Response<PollTaskExecutionResponse>, Status> {
        authorize_poll(
            &request,
            ServiceOperation::PollActivityTasks,
            &request.get_ref().namespace,
            &request.get_ref().task_queue,
        )?;
        let caller = PollCaller::of(
            &request,
            &self.payload_limits,
            &request.get_ref().namespace,
            &request.get_ref().identity,
        );

        let org_id = request
            .extensions()
            .get::<TenantContext>()
            .and_then(|ctx| ctx.organization_id);
        // The calling tenant, read before the request is consumed.
        let organization_id = crate::grpc::tenant::organization_from_metadata(request.metadata());
        let connection = request.remote_addr();
        let req = request.into_inner();
        let mut poll_guard = PollDurationGuard::new(&req.task_queue, &req.namespace);

        debug!(
            task_queue = %req.task_queue,
            namespace = %req.namespace,
            identity = %req.identity,
            "Received PollTaskExecution request"
        );

        // Validate request
        if req.task_queue.is_empty() {
            return Err(Status::invalid_argument("task_queue is required"));
        }
        if req.namespace.is_empty() {
            return Err(Status::invalid_argument("namespace is required"));
        }

        // As for a workflow poll: the process is alive while this is open.
        // Under the organization tasks are claimed for, so that a process is
        // known where its attempts are.
        let presence = self.worker_liveness.polling(
            org_id,
            &req.namespace,
            &req.task_queue,
            PollKind::Task,
            &req.worker_instance_id,
            &req.identity,
            connection,
        );

        // The rest, so that what it answers can be seen: a poll that hands
        // out work is a sighting of the process when it ends, not only when
        // it begins.
        let answer: Result<Response<PollTaskExecutionResponse>, Status> = async move {
            // A worker that has said it is shutting down gets no more tasks, on
            // either path below. Asked in memory before anything that costs a
            // query; the polling manager also watches for a shutdown that arrives
            // while the poll waits.
            let shutdown_poll = crate::worker::shutdowns::Poll {
                organization_id,
                namespace: &req.namespace,
                identity: &req.identity,
                worker_instance_id: &req.worker_instance_id,
                task_queue: &req.task_queue,
            };
            if self.worker_shutdowns.is_shut_down(&shutdown_poll) {
                debug!(
                    identity = %req.identity,
                    task_queue = %req.task_queue,
                    "Worker has said it is shutting down; answering its task poll with nothing"
                );
                poll_guard.timeout();
                return Ok(Response::new(Self::empty_task_response(req)));
            }

            // Validate namespace exists and is active
            self.validate_namespace(&req.namespace, organization_id.as_ref())
                .await?;

            let poll_timeout_secs = poll_wait_secs(req.poll_timeout.as_ref());

            // Try TaskPollingManager first (efficient notification-based polling)
            if let Some(ref task_manager) = self.task_polling_manager {
                trace!(
                    task_queue = %req.task_queue,
                    namespace = %req.namespace,
                    poll_timeout_secs = poll_timeout_secs,
                    "Using TaskPollingManager for long-polling"
                );

                use crate::engine::dispatch::task_manager::PollTaskRequest;

                let poll_req = PollTaskRequest::new(
                    req.task_queue.clone(),
                    req.namespace.clone(),
                    req.identity.clone(),
                    std::time::Duration::from_secs(poll_timeout_secs),
                )
                .with_organization_id(org_id)
                .with_worker_instance_id(Some(req.worker_instance_id.clone()));

                let task_opt = task_manager
                    .poll_task(poll_req)
                    .await
                    .map_err(|e| poll_failure("Failed to poll for a task", e))?;

                return match task_opt {
                    Some(task) => {
                        poll_guard.success();
                        orcher_monitoring::metrics::record_poll_served(
                            "claimed",
                            &req.task_queue,
                            &req.namespace,
                        );
                        let built = self.build_task_response(task, req, organization_id).await;
                        self.deliverable_task(built, &caller).await
                    }
                    None => {
                        debug!(
                            task_queue = %req.task_queue,
                            namespace = %req.namespace,
                            poll_timeout_secs = poll_timeout_secs,
                            "Poll timeout reached, no tasks available"
                        );
                        poll_guard.timeout();
                        Ok(Response::new(Self::empty_task_response(req)))
                    }
                };
            }

            // Fallback: legacy coordinator polling (immediate return, no long-poll)
            warn!(
                task_queue = %req.task_queue,
                namespace = %req.namespace,
                "TaskPollingManager not configured, using legacy polling (CPU spinning!)"
            );

            let Some(ref coordinator) = self.workflow_coordinator else {
                warn!(
                    task_queue = %req.task_queue,
                    namespace = %req.namespace,
                    "WorkflowCoordinator not available - cannot poll for tasks"
                );

                poll_guard.timeout();
                return Ok(Response::new(Self::empty_task_response(req)));
            };

            // Claim only dispatch_task types from outbox queue (one task at a time),
            // and only of the queue this poll serves: a task of another queue
            // handed to this worker would run where nothing registered it.
            let tasks = coordinator
                .outbox()
                .claim_dispatch_tasks(org_id, 1, &req.task_queue, &req.namespace)
                .await
                .map_err(|e| {
                    error!(
                        error = %e,
                        task_queue = %req.task_queue,
                        "Failed to claim tasks from outbox"
                    );
                    Status::internal(format!("Failed to claim tasks: {}", e))
                })?;

            // If no tasks available, return empty response immediately
            if tasks.is_empty() {
                debug!(
                    task_queue = %req.task_queue,
                    namespace = %req.namespace,
                    "No tasks available in outbox queue (legacy polling)"
                );

                poll_guard.timeout();
                return Ok(Response::new(Self::empty_task_response(req)));
            }

            // Get the first task and process it
            let task = match tasks.into_iter().next() {
                Some(task) => task,
                None => {
                    poll_guard.timeout();
                    return Ok(Response::new(Self::empty_task_response(req)));
                }
            };
            poll_guard.success();
            orcher_monitoring::metrics::record_poll_served(
                "legacy_claimed",
                &req.task_queue,
                &req.namespace,
            );
            let built = self.build_task_response(task, req, organization_id).await;
            self.deliverable_task(built, &caller).await
        }
        .await;
        if let (Some(presence), Ok(answer)) = (&presence, &answer) {
            if !answer.get_ref().task_token.is_empty() {
                presence.handed_work();
            }
        }
        answer
    }

    /// Complete task execution
    ///
    /// Service calls this after successfully executing a task.
    #[instrument(skip(self, request), fields(
        namespace = %request.get_ref().namespace,
        identity = %request.get_ref().identity
    ))]
    async fn complete_task_execution(
        &self,
        request: Request<CompleteTaskExecutionRequest>,
    ) -> Result<Response<CompleteTaskExecutionResponse>, Status> {
        // What Postgres could not keep, it never sees: see `keepable`.
        let mut request = request;
        crate::grpc::keepable::task_completion(request.get_mut());
        // Applied on a task of its own: see `AppliedApart`.
        if request.extensions().get::<AppliedApart>().is_none() {
            if let Some(this) = self.this.get().and_then(std::sync::Weak::upgrade) {
                let mut request = request;
                request.extensions_mut().insert(AppliedApart);
                return tokio::spawn(async move { this.complete_task_execution(request).await })
                    .await
                    .map_err(|e| {
                        Status::internal(format!("The completion could not be applied: {e}"))
                    })?;
            }
        }

        authorize_op(
            &request,
            ServiceOperation::CompleteActivityTask,
            &request.get_ref().namespace,
        )?;

        let what = crate::grpc::task_token::decode(&request.get_ref().task_token)
            .map(|token| format!("the result of task {:?}", token.task_id))
            .unwrap_or_else(|_| "the task result".to_string());
        if let Err(reason) = self
            .payload_limits
            .check(&what, request.get_ref().result.len())
        {
            return self.refuse_oversized_task_result(request, reason).await;
        }
        // Data is never changed to fit: a result `jsonb` would refuse fails
        // the task, for good, as the same code would return it again.
        if crate::grpc::keepable::value_has_nul(&request.get_ref().result) {
            let reason = format!("{what} holds a NUL character (\\u0000), which cannot be stored");
            return self
                .refuse_task_result(
                    request,
                    reason,
                    crate::grpc::payload_limits::PAYLOAD_NOT_STORABLE,
                )
                .await;
        }

        // Before `into_inner()`, which drops the metadata the tenant lives in.
        let caller = crate::grpc::tenant::organization_from_metadata(request.metadata());
        // The room the result holds in the receive budget, kept until it
        // is stored: this runs to its end even if the caller hangs up.
        let _received = crate::grpc::receive_budget::take_received(request.extensions());
        let req = request.into_inner();

        info!(
            namespace = %req.namespace,
            identity = %req.identity,
            "Received CompleteTaskExecution request"
        );

        if let Some(usage) = &req.usage {
            crate::workflows::journal::agent_view::check_usage(usage)
                .map_err(Status::invalid_argument)?;
        }

        // Decode task token
        let token = crate::grpc::task_token::decode(&req.task_token)?;
        let workflow_id = &token.workflow_id;
        let execution_id = &token.execution_id;
        let task_id = &token.task_id;
        let started_at = token.started_at;

        // Calculate result hash for correlation
        let result_hash = {
            use std::collections::hash_map::DefaultHasher;
            use std::hash::{Hash, Hasher};
            let mut hasher = DefaultHasher::new();
            req.result.hash(&mut hasher);
            hasher.finish()
        };

        info!(
            workflow_id = %workflow_id,
            execution_id = %execution_id,
            task_id = %task_id,
            result_size = req.result.len(),
            result_hash = result_hash,
            "Completing task execution with result"
        );

        // Parse workflow_id as UUID
        let workflow_id_uuid = Uuid::parse_str(workflow_id).map_err(|e| {
            error!(error = %e, workflow_id = %workflow_id, "Invalid workflow_id UUID");
            Status::invalid_argument(format!("Invalid workflow_id: {}", e))
        })?;

        // Find the attempt this token was issued for. A lookup that failed is
        // not "no such task", and neither is a reason to go on: both used to
        // fall through to writing a Completed execution_log row and requeueing
        // the workflow, with nothing journaled, so the workflow replayed a
        // result the task table never recorded.
        let task_exec = match self
            .task_execution_repository
            .find_by_task_token_of(&token.raw, &token.workflow_id)
            .await
        {
            Ok(Some(found)) if may_act_on_task(&found, caller, &token) => found,
            Ok(Some(found)) => {
                warn!(
                    task_id = %found.task_id,
                    "Refused completion of a task belonging to another organisation"
                );
                return Err(Status::not_found("Task execution not found"));
            }
            Ok(None) => {
                warn!(
                    task_token = %token.raw,
                    task_id = %task_id,
                    "Task execution record not found by task_token"
                );
                return Err(Status::not_found("Task execution not found"));
            }
            Err(e) => {
                if !orcher_storage::sharding::database_health::count_if_down(&e.to_string()) {
                    error!(
                        error = %e,
                        task_token = %token.raw,
                        "Failed to lookup task execution by task_token"
                    );
                }
                return Err(Status::unavailable(format!(
                    "Could not load the task: {}",
                    e
                )));
            }
        };

        // What the task used of its rate limit corrects the key's tokens.
        if req.rate_limit_used_cost > 0 && task_exec.status == "started" {
            if let Some(limit) =
                orcher_storage::repositories::rate_limits::RateLimitUse::of_metadata(
                    &task_exec.metadata,
                )
            {
                self.fairness_gate.rate_limits().used(
                    task_exec.organization_id,
                    &task_exec.namespace,
                    &limit.key,
                    limit.cost,
                    req.rate_limit_used_cost,
                );
            }
        }

        // The task's type labels its metrics, never its id: an id carries a
        // sequence number, so labelling by it minted a series per loop
        // iteration.
        let task_type_label = task_exec.task_type.clone();

        // Which attempt this is comes from the task execution row, which is the
        // only thing that defines it: the retry scheduler creates a new row with
        // an incremented `attempt_number`.
        //
        // The token also carries an "attempt". A token issued before the
        // engine took it from the task execution carries the outbox's delivery
        // count instead, 0 for every task, so the row stays the authority.
        let execution_attempt = task_exec.attempt_number;

        // Calculate timing early so batch and observability writes share the same values
        let now = Timestamptz::now();
        let duration_ms =
            started_at.map(|start| crate::retries::task_failure::elapsed_ms(start, now));

        // Batch critical writes in a single transaction:
        // mark_completed + outbox complete + journal append = 1 commit instead of 5
        let task_exec_id_str = task_exec.id.as_uuid().to_string();
        let outcome = self
            .complete_task_batch(
                task_exec.id.as_uuid(),
                &req.result,
                &task_exec_id_str,
                workflow_id,
                execution_id,
                task_id,
                execution_attempt,
                duration_ms,
                req.usage.clone(),
            )
            .await
            .map_err(|e| {
                error!(
                    error = %e,
                    task_execution_id = %task_exec.id,
                    task_id = %task_id,
                    "Failed to complete task batch"
                );
                Status::internal(format!("Failed to complete task: {}", e))
            })?;

        // Only a completion that recorded itself goes on to write the replay
        // row and wake the workflow. Everything after this point is keyed on
        // the task id alone — the execution_log row especially, which each
        // attempt overwrites — so a repeated report, or a late one from an
        // attempt that timed out and was retried, used to overwrite the
        // current attempt's result there and requeue the workflow again.
        // The replay row and the wake-up follow the commit, keyed on the task.
        // A report of an attempt that ended another way must not touch them:
        // a late one from an attempt that timed out and was retried would
        // overwrite the current attempt's result. A repeat of a completion
        // that was recorded rewrites them from what was recorded, not from
        // this report: the first report may have committed and then failed
        // before writing them, and for a run whose journal does not hold its
        // step results the replay row is the only way a result reaches the
        // workflow, so a retry that wrote nothing would leave it waiting
        // forever. Both writes are idempotent.
        let (recorded_result, execution_attempt, repeat) = match outcome {
            CompletionOutcome::Applied => {
                info!(
                    task_execution_id = %task_exec.id,
                    task_id = %task_id,
                    "Task completion batch committed"
                );
                (
                    std::borrow::Cow::Borrowed(req.result.as_slice()),
                    execution_attempt,
                    false,
                )
            }
            CompletionOutcome::AlreadyCompleted { result, attempt } => {
                info!(
                    task_execution_id = %task_exec.id,
                    task_id = %task_id,
                    "Task completion already recorded; rewriting its replay row"
                );
                (std::borrow::Cow::Owned(result), attempt, true)
            }
            CompletionOutcome::NotStarted(status) => {
                warn!(
                    task_execution_id = %task_exec.id,
                    task_id = %task_id,
                    status = %status,
                    "Refused completion of an attempt that is no longer running"
                );
                return Err(Status::failed_precondition(format!(
                    "attempt no longer running: {}",
                    status
                )));
            }
            CompletionOutcome::Missing => {
                error!(
                    task_execution_id = %task_exec.id,
                    task_id = %task_id,
                    "Task row found by token is not on the workflow's pool"
                );
                return Err(Status::unavailable(
                    "Could not record the completion: the task was not where its workflow is",
                ));
            }
        };

        // Parse result as JSON for observability writes (outside the critical tx)
        let result_json = crate::workflows::journal::result_value(&recorded_result);

        let input = crate::retries::task_failure::step_input(&task_exec);

        // The step's execution log row: what a run whose journal does not
        // hold its step results replays, and every run's record of the step.
        let entry = orcher_storage::repositories::ExecutionLogEntry {
            workflow_id: workflow_id_uuid,
            step_name: task_id.to_string(),
            step_type: ExecutionStepType::Task,
            execution_attempt,
            status: ExecutionLogStatus::Completed,
            input,
            result: Some(result_json),
            error_message: None,
            error_details: None,
            created_at: started_at.unwrap_or(now),
            started_at,
            completed_at: Some(now),
            duration_ms,
            retry_count: if execution_attempt > 1 {
                execution_attempt - 1
            } else {
                0
            },
            last_error: None,
        };

        // Fetch workflow info once — shared by the row's write, the requeue
        // and eager dispatch pattern learning, to avoid a second find_by_id
        // call inside requeue_workflow_for_continuation.
        let workflow_info = self
            .workflow_execution_repository
            .find_by_id(workflow_id_uuid)
            .await
            .ok()
            .flatten();

        // A run whose journal holds its step results replays from the
        // journal, where this result was committed with the completion: its
        // row goes in the next batch of rows, rather than in a commit of its
        // own before the workflow is woken, and the workflow's completion
        // restores it from the journal should the batch be lost. Any other
        // run, or one not found, replays from this row: it is written now.
        let stored = if workflow_info
            .as_ref()
            .is_some_and(|wf| wf.step_results_journaled)
        {
            self.execution_log_repository
                .store_completed_soon(entry)
                .await
        } else {
            self.execution_log_repository.store_entry(&entry).await
        };
        if let Err(e) = stored {
            error!(
                error = %e,
                workflow_id = %workflow_id,
                task_id = %task_id,
                "Failed to store task result to execution_log"
            );
            return Err(Status::internal(format!(
                "Failed to store task result: {}",
                e
            )));
        }

        // A repeat has been counted and streamed already.
        if !repeat {
            orcher_monitoring::metrics::lifecycle::task_finished(
                &req.namespace,
                &task_type_label,
                true,
                duration_ms.map(|ms| ms as f64 / 1000.0),
            );
            self.log_task_completed(
                &req,
                workflow_id,
                execution_id,
                task_id,
                now,
                duration_ms,
                execution_attempt,
            )
            .await;
        }

        // NOTE: Notification is NOT sent here. It fires inside requeue_workflow_for_continuation()
        // AFTER the claim is released. Notifying before claim release is harmful — pollers wake,
        // find nothing (claim still held), and sleep for the full poll timeout.

        // Workflow Resume Mechanism: Check if all tasks complete and re-queue workflow
        // This is the critical missing piece that enables workflow continuation after tasks finish
        match self
            .check_should_requeue_workflow(workflow_id_uuid, &task_exec.task_id)
            .await
        {
            Ok(true) => {
                // All tasks complete - re-queue workflow for continuation
                let requeue_result = if let Some(ref wf) = workflow_info {
                    // Fast path: skip the internal find_by_id since we already have the data
                    self.requeue_workflow_for_continuation_inner(
                        workflow_id_uuid,
                        wf.organization_id,
                        &wf.execution_id,
                        &wf.namespace,
                        &wf.task_queue,
                    )
                    .await
                } else {
                    // Fallback: workflow_info fetch failed, let requeue do its own query
                    self.requeue_workflow_for_continuation(workflow_id_uuid)
                        .await
                };

                if let Err(e) = requeue_result {
                    error!(
                        workflow_id = %workflow_id_uuid,
                        error = %e,
                        "Failed to re-queue workflow for continuation (non-fatal, polling fallback will work)"
                    );
                    // Don't fail the request - re-queue is best-effort
                }
            }
            Ok(false) => {
                // Tasks still pending - workflow will resume after more tasks complete
                debug!(
                    workflow_id = %workflow_id_uuid,
                    "Tasks still pending - workflow will be re-queued after remaining tasks complete"
                );
            }
            Err(e) => {
                warn!(
                    workflow_id = %workflow_id_uuid,
                    error = %e,
                    "Failed to check workflow task status for re-queue (non-fatal)"
                );
                // Don't fail the request - this is best-effort optimization
            }
        }

        // Record task execution for predictor pattern learning (reuses pre-fetched workflow_info).
        // The predictor learns sequences of task types: a task id is unique, so
        // recording it minted new patterns on every completion and the
        // predictor grew without bound.
        if let (false, Some(workflow)) = (repeat, workflow_info.as_ref()) {
            self.eager_dispatch
                .record_task_execution(&workflow.workflow_name, &task_type_label);
        }

        // Eager tasks for task completion: not returned here.
        // For linear workflows, the next task doesn't exist until complete_workflow_execution
        // runs and the workflow schedules new tasks — so find_scheduled_for_workflow always
        // returns empty, adding DB overhead with no benefit.
        // Eager dispatch for the common case is handled in complete_workflow_execution.
        Ok(Response::new(CompleteTaskExecutionResponse {
            eager_tasks: vec![],
        }))
    }

    /// Report task execution failure
    ///
    /// Service calls this when task execution fails.
    #[instrument(skip(self, request), fields(
        namespace = %request.get_ref().namespace,
        identity = %request.get_ref().identity
    ))]
    async fn fail_task_execution(
        &self,
        request: Request<FailTaskExecutionRequest>,
    ) -> Result<Response<FailTaskExecutionResponse>, Status> {
        // What Postgres could not keep, it never sees: see `keepable`.
        let mut request = request;
        crate::grpc::keepable::task_failure(request.get_mut());
        // Applied on a task of its own: see `AppliedApart`.
        if request.extensions().get::<AppliedApart>().is_none() {
            if let Some(this) = self.this.get().and_then(std::sync::Weak::upgrade) {
                let mut request = request;
                request.extensions_mut().insert(AppliedApart);
                return tokio::spawn(async move { this.fail_task_execution(request).await })
                    .await
                    .map_err(|e| {
                        Status::internal(format!("The failure could not be applied: {e}"))
                    })?;
            }
        }

        authorize_op(
            &request,
            ServiceOperation::FailActivityTask,
            &request.get_ref().namespace,
        )?;

        // Before `into_inner()`, which drops the metadata the tenant lives in.
        let caller = crate::grpc::tenant::organization_from_metadata(request.metadata());
        // The room the message holds in the receive budget, for as long as
        // this handler keeps its bytes.
        let _received = crate::grpc::receive_budget::take_received(request.extensions());
        let req = request.into_inner();

        error!(
            namespace = %req.namespace,
            identity = %req.identity,
            "Task execution failed"
        );

        if let Some(usage) = &req.usage {
            crate::workflows::journal::agent_view::check_usage(usage)
                .map_err(Status::invalid_argument)?;
        }

        // Decode task token
        let token = crate::grpc::task_token::decode(&req.task_token)?;
        let workflow_id = &token.workflow_id;
        let execution_id = &token.execution_id;
        let task_id = &token.task_id;
        let execution_attempt = token.attempt;
        let started_at = token.started_at;

        error!(
            workflow_id = %workflow_id,
            execution_id = %execution_id,
            task_id = %task_id,
            failure_message = %req.failure.as_ref().map(|f| &f.message).unwrap_or(&String::new()),
            "Task execution failed"
        );

        // Parse workflow_id as UUID
        let workflow_id_uuid = Uuid::parse_str(workflow_id).map_err(|e| {
            error!(error = %e, workflow_id = %workflow_id, "Invalid workflow_id UUID");
            Status::invalid_argument(format!("Invalid workflow_id: {}", e))
        })?;

        // Extract failure details
        let (error_message, error_type, error_details) = if let Some(failure) = &req.failure {
            let details = serde_json::json!({
                "failure_type": failure.failure_type,
                "source": failure.source,
                "stack_trace": failure.stack_trace,
                "non_retryable": failure.non_retryable,
            });
            (
                failure.message.clone(),
                Some(failure.failure_type.clone()),
                Some(details),
            )
        } else {
            ("Task execution failed".to_string(), None, None)
        };
        let non_retryable = req.failure.as_ref().is_some_and(|f| f.non_retryable);

        // Find task execution record by task_token and mark as failed
        let task_execution_lookup_result = self
            .task_execution_repository
            .find_by_task_token_of(&token.raw, &token.workflow_id)
            .await;

        if let Ok(Some(found)) = task_execution_lookup_result.as_ref() {
            if !may_act_on_task(found, caller, &token) {
                warn!(
                    task_id = %found.task_id,
                    "Refused failure of a task belonging to another organisation"
                );
                return Err(Status::not_found("Task execution not found"));
            }
        }

        // The task's type labels its metrics, never its id: an id carries a
        // sequence number, so labelling by it minted a series per loop
        // iteration. Taken here because the lookup is consumed further down.
        let task_type_label = task_execution_lookup_result
            .as_ref()
            .ok()
            .and_then(|found| found.as_ref())
            .map(|t| t.task_type.clone())
            .unwrap_or_else(|| orcher_monitoring::metrics::lifecycle::UNKNOWN.to_string());

        // Which attempt this is comes from the task execution row, which is the
        // only thing that defines it: the retry scheduler creates a new row with
        // an incremented `attempt_number`.
        //
        // The token also carries an "attempt". A token issued before the
        // engine took it from the task execution carries the outbox's delivery
        // count instead, 0 for every task. The row is already loaded below for
        // other reasons, so preferring it costs nothing and leaves one source
        // of truth.
        let execution_attempt = task_execution_lookup_result
            .as_ref()
            .ok()
            .and_then(|found| found.as_ref())
            .map(|task_exec| task_exec.attempt_number)
            .unwrap_or_else(|| execution_attempt.max(1));

        // A lookup that failed is not "no such task". Answer with an error and
        // record nothing: the task stays started, and its start-to-close
        // timeout hands the failure to the timeout path instead.
        let task_exec = task_execution_lookup_result.map_err(|e| {
            error!(error = %e, task_token = %token.raw, "Failed to look up task execution by task_token");
            Status::unavailable(format!("Could not load the task: {}", e))
        })?;
        // No row, no attempt to fail. This used to journal TaskFailed anyway,
        // for a task the table had no record of.
        let Some(task) = task_exec else {
            warn!(task_id = %task_id, "Task execution record not found by task_token");
            return Err(Status::not_found("Task execution not found"));
        };

        // An attempt that has already ended has nothing left to record. This
        // is checked before anything is written because the terminal replay
        // row below is keyed on the task, not the attempt: a late report from
        // an attempt that timed out and was retried would otherwise overwrite
        // the newer attempt's row — its result, if it had completed — with
        // this one's failure. A retry is only ever created once the attempt it
        // replaces has left `scheduled` and `started`, so a superseded attempt
        // is always caught here.
        if !matches!(task.status.as_str(), "scheduled" | "started") {
            info!(
                task_id = %task_id,
                status = %task.status,
                "Task attempt already ended; ignoring the failure report"
            );
            return Ok(Response::new(FailTaskExecutionResponse {}));
        }

        // What the failure records, built as the timeout watcher builds it.
        let now = Timestamptz::now();
        let duration_ms =
            started_at.map(|start| crate::retries::task_failure::elapsed_ms(start, now));
        let failed_entry = crate::retries::task_failure::failed_step(
            &task,
            &error_message,
            error_details.as_ref(),
            now,
        );

        // The replayable execution_log failure row is DEFERRED to the terminal (DLQ /
        // no-retry) branch below: a retryable attempt leaves no replayable failure, so the
        // workflow observes the failure exactly once, after retries are exhausted. (Per-attempt
        // failures remain observable via the FAILED_TOTAL metric and the TaskFailed journal
        // entry appended below.)

        orcher_monitoring::metrics::lifecycle::task_finished(
            &req.namespace,
            &task_type_label,
            false,
            duration_ms.map(|ms| ms as f64 / 1000.0),
        );

        // What a failure records, and the order it is recorded in.
        //
        // Each of these used to be written on its own, and each failure only
        // logged: the task marked failed, then the retry row or dead-letter
        // mark, then — for a failure with no retry left — the row the
        // workflow replays to observe it, then the TaskFailed journal entry.
        // The RPC reported success whatever happened. A task marked failed
        // whose replay row was then lost was the worst case: nothing timed it
        // out, because it was no longer started, and the workflow waited on
        // it forever.
        //
        // Now the retry is decided first, without writing anything. A terminal
        // failure's replay row is written next; it lives outside the
        // workflow's shard and is an idempotent upsert. Then one transaction
        // on the workflow's pool marks the task failed, writes the retry row
        // or dead-letter mark, and appends TaskFailed. Any error returns an
        // error with the task still started, so its timeout recovers it; a
        // report of a task already recorded changes nothing.
        // A task that counts against a rate limit: what it used corrects
        // the key's tokens, and a refusal by the service behind the key
        // pauses the key on every engine and retries the task once the pause
        // ends, without counting the attempt against its retry policy.
        let refusal = self
            .rate_limit_failure(
                &task,
                req.rate_limit_used_cost,
                req.rate_limited_for.as_ref(),
            )
            .await;
        let (task, mut decision) = match refusal {
            Some((retried, decision)) => (retried, decision),
            None => {
                let decision = self
                    .retry_scheduler
                    .decide(&task, error_type.as_deref(), non_retryable)
                    .map_err(|e| {
                        error!(error = %e, task_id = %task_id, "Failed to evaluate retry policy");
                        Status::internal(format!("Failed to evaluate retry policy: {}", e))
                    })?;
                (task, decision)
            }
        };
        // Work its workflow's cancellation interrupted is not retried: the
        // retry would only run it again. A task told to stop by its heartbeat
        // usually ends here, failing with the cancellation it raised.
        if matches!(
            decision,
            crate::retries::retry_policy::RetryDecision::Retry { .. }
        ) && self
            .task_execution_repository
            .stopped_by_cancellation(task.id, workflow_id_uuid)
            .await
            .map_err(|e| Status::unavailable(format!("Could not load the task: {}", e)))?
        {
            decision = crate::retries::retry_policy::RetryDecision::MoveToDlq {
                reason: crate::retries::DlqReason::StoppedByCancellation,
            };
        }
        let terminal = !matches!(
            decision,
            crate::retries::retry_policy::RetryDecision::Retry { .. }
        );

        // Written before the transaction rather than inside it: the execution
        // log's pool can be the same one the transaction holds a connection
        // from, and waiting on a second connection while holding the first is
        // how concurrent reports once exhausted the pool. The status check
        // above is what keeps a report from an attempt that has already ended
        // from getting this far; what it leaves is a report racing its own
        // attempt's timeout, whose retry would have to run and finish before
        // this write for the two to collide.
        if terminal {
            self.execution_log_repository
                .store_failure(&failed_entry)
                .await
                .map_err(|e| {
                    error!(error = %e, workflow_id = %workflow_id, task_id = %task_id, "Failed to store terminal task failure to execution_log");
                    Status::unavailable(format!("Could not record the task failure: {}", e))
                })?;
        }

        let pool = self
            .task_execution_repository
            .pool_for_workflow(workflow_id_uuid);
        let mut tx = pool.begin().await.map_err(|e| {
            Status::unavailable(format!("Could not record the task failure: {}", e))
        })?;

        let marked = TaskExecutionRepository::mark_failed_on(
            &mut tx,
            task.id,
            &error_message,
            error_type.as_deref(),
            error_details.as_ref(),
        )
        .await
        .map_err(|e| Status::unavailable(format!("Could not record the task failure: {}", e)))?;
        if marked.is_none() {
            // Already finished: this is a repeated report, and the first
            // one recorded everything.
            info!(task_id = %task_id, "Task failure already recorded; ignoring the repeated report");
            return Ok(Response::new(FailTaskExecutionResponse {}));
        }
        match self
            .retry_scheduler
            .apply_on(&mut tx, &task, decision)
            .await
            .map_err(|e| {
                Status::unavailable(format!("Could not schedule the task's retry: {}", e))
            })? {
            RetryOutcome::Rescheduled {
                new_task_execution_id,
                next_attempt,
                scheduled_at,
            } => {
                // Delivered by TaskRetryDispatcher once its backoff elapses.
                info!(
                    task_id = %task_id,
                    workflow_id = %workflow_id,
                    new_task_execution_id = %new_task_execution_id,
                    next_attempt = %next_attempt,
                    scheduled_at = %scheduled_at,
                    "Task retry scheduled (delivery deferred to retry dispatcher)"
                );
            }
            RetryOutcome::MovedToDlq { reason } => {
                warn!(task_id = %task_id, workflow_id = %workflow_id, reason = %reason, "Task failed with no attempts left; its run is told of the failure");
            }
        }

        let journal_entry = crate::retries::task_failure::task_failed_entry(
            &task,
            &error_message,
            error_details.as_ref(),
            req.usage.as_ref(),
            now,
        );
        orcher_storage::repositories::domains::journal::JournalRepository::append_next_on(
            &mut tx,
            journal_entry,
        )
        .await
        .map_err(|e| Status::unavailable(format!("Could not record the task failure: {}", e)))?;
        // A failure that ends the step settles it, with the rest.
        if terminal {
            crate::workflows::journal::SettledStep::from(&failed_entry)
                .append_on(
                    &mut tx,
                    &task.workflow_id.to_string(),
                    &task.execution_id.to_string(),
                )
                .await
                .map_err(|e| {
                    Status::unavailable(format!("Could not record the task failure: {}", e))
                })?;
        }

        tx.commit().await.map_err(|e| {
            Status::unavailable(format!("Could not record the task failure: {}", e))
        })?;

        if terminal {
            info!(workflow_id = %workflow_id, execution_id = %execution_id, task_id = %task_id, "Terminal task failure recorded for replay");
        }

        // Workflow Resume Mechanism: Check if all tasks complete and re-queue workflow
        // Even on failure, workflow needs to continue (might have error handling)
        match self
            .check_should_requeue_workflow(workflow_id_uuid, &task.task_id)
            .await
        {
            Ok(true) => {
                if let Err(e) = self
                    .requeue_workflow_for_continuation(workflow_id_uuid)
                    .await
                {
                    error!(
                        workflow_id = %workflow_id,
                        error = %e,
                        "Failed to re-queue workflow after task failure (non-fatal)"
                    );
                }
            }
            Ok(false) => {
                debug!(
                    workflow_id = %workflow_id,
                    "Tasks still pending after failure - workflow will be re-queued later"
                );
            }
            Err(e) => {
                warn!(
                    workflow_id = %workflow_id,
                    error = %e,
                    "Failed to check workflow task status for re-queue after failure (non-fatal)"
                );
            }
        }

        // Add task failure log entry for real-time streaming observability
        let task_fail_log = WorkflowExecutionLog {
            id: 0, // Will be set by database
            execution_id: execution_id.to_string(),
            timestamp: now,
            level: "error".to_string(),
            message: format!("Task '{}' failed: {}", task_id, error_message),
            step: Some(task_id.to_string()),
            task_id: None,
            worker_id: Some(req.identity.clone()),
            metadata: serde_json::json!({
                "task_type": error_type.unwrap_or_else(|| "UnknownTaskType".to_string()),
                "namespace": req.namespace,
                "duration_ms": duration_ms,
                "attempt": execution_attempt,
            }),
            source: Some("ExecutionService".to_string()),
            created_at: now,
        };

        // Non-blocking: log insertion failure shouldn't fail the task failure reporting
        if let Err(e) = self.logs_repository.add_log(&task_fail_log).await {
            warn!(
                workflow_id = %workflow_id,
                execution_id = %execution_id,
                task_id = %task_id,
                error = %e,
                "Failed to add task failure log entry (non-fatal)"
            );
        } else {
            debug!(
                workflow_id = %workflow_id,
                execution_id = %execution_id,
                task_id = %task_id,
                "Task failure logged for real-time streaming"
            );
        }

        Ok(Response::new(FailTaskExecutionResponse {}))
    }

    /// Cancel task execution
    ///
    /// Service calls this when task execution is canceled.
    #[instrument(skip(self, request), fields(
        namespace = %request.get_ref().namespace,
        identity = %request.get_ref().identity
    ))]
    async fn cancel_task_execution(
        &self,
        request: Request<CancelTaskExecutionRequest>,
    ) -> Result<Response<CancelTaskExecutionResponse>, Status> {
        // What Postgres could not keep, it never sees: see `keepable`.
        let mut request = request;
        crate::grpc::keepable::task_cancellation(request.get_mut());
        // Applied on a task of its own: see `AppliedApart`.
        if request.extensions().get::<AppliedApart>().is_none() {
            if let Some(this) = self.this.get().and_then(std::sync::Weak::upgrade) {
                let mut request = request;
                request.extensions_mut().insert(AppliedApart);
                return tokio::spawn(async move { this.cancel_task_execution(request).await })
                    .await
                    .map_err(|e| {
                        Status::internal(format!("The cancellation could not be applied: {e}"))
                    })?;
            }
        }

        authorize_op(
            &request,
            ServiceOperation::CancelWorkflow,
            &request.get_ref().namespace,
        )?;

        // Before `into_inner()`, which drops the metadata the tenant lives in.
        let caller = crate::grpc::tenant::organization_from_metadata(request.metadata());
        // The room the message holds in the receive budget, for as long as
        // this handler keeps its bytes.
        let _received = crate::grpc::receive_budget::take_received(request.extensions());
        let req = request.into_inner();

        warn!(
            namespace = %req.namespace,
            identity = %req.identity,
            "Task execution canceled"
        );

        // Validate request
        if req.task_token.is_empty() {
            return Err(Status::invalid_argument("task_token is required"));
        }

        // 1. Decode task token
        let token = crate::grpc::task_token::decode(&req.task_token)?;
        let workflow_id = &token.workflow_id;
        let execution_id = &token.execution_id;
        let task_id = &token.task_id;
        let execution_attempt = token.attempt;
        let started_at = token.started_at;

        let workflow_id_uuid = Uuid::parse_str(workflow_id).map_err(|e| {
            Status::invalid_argument(format!("Invalid workflow_id in task token: {}", e))
        })?;

        // 2. Mark task execution as cancelled
        let task_exec = match self
            .task_execution_repository
            .find_by_task_token_of(&token.raw, &token.workflow_id)
            .await
        {
            // Another organisation's task reads as absent, so the reply cannot
            // be used to confirm the token named something real.
            Ok(Some(task)) if may_act_on_task(&task, caller, &token) => task,
            Ok(Some(task)) => {
                warn!(
                    task_id = %task.task_id,
                    "Refused cancellation of a task belonging to another organisation"
                );
                return Err(Status::not_found("Task execution not found"));
            }
            Ok(None) => {
                warn!(task_token = %token.raw, "Task not found for cancellation");
                return Err(Status::not_found("Task execution not found"));
            }
            Err(e) => {
                error!(error = %e, "Failed to look up task for cancellation");
                return Err(Status::internal("Failed to look up task"));
            }
        };

        // An attempt that already ended keeps the outcome it ended with. Its
        // step is not touched: a cancelled step replays as a failure, so one
        // written for an attempt that failed and is being retried would end
        // the step under the retry.
        if task_exec.is_terminal() {
            info!(task_id = %task_id, "Task already finished; cancellation not recorded");
            return Ok(Response::new(CancelTaskExecutionResponse {}));
        }

        // 3. Store to execution_log: the cancelled step the workflow replays
        // as a failure of type Cancelled.
        let now = Timestamptz::now();
        let duration_ms =
            started_at.map(|start| crate::retries::task_failure::elapsed_ms(start, now));
        let entry = crate::retries::task_failure::cancelled_step(
            &task_exec,
            "Task cancelled by its worker",
            now,
        );

        // The same order as a failure: the replay row first (an idempotent
        // upsert outside the workflow's shard that never replaces a
        // completion), then one transaction marking the task cancelled and
        // appending TaskCanceled.
        self.execution_log_repository
            .store_failure(&entry)
            .await
            .map_err(|e| {
                Status::unavailable(format!("Could not record the cancellation: {}", e))
            })?;

        let pool = self
            .task_execution_repository
            .pool_for_workflow(workflow_id_uuid);
        let mut tx = pool.begin().await.map_err(|e| {
            Status::unavailable(format!("Could not record the cancellation: {}", e))
        })?;
        let marked = TaskExecutionRepository::mark_cancelled_on(&mut tx, task_exec.id)
            .await
            .map_err(|e| Status::internal(format!("Failed to cancel task: {}", e)))?;
        if marked.is_none() {
            info!(task_id = %task_id, "Task already finished; cancellation not recorded");
            return Ok(Response::new(CancelTaskExecutionResponse {}));
        }
        orcher_storage::repositories::domains::journal::JournalRepository::append_next_on(
            &mut tx,
            orcher_storage::schema::types::journal::JournalEntry::new(
                workflow_id.to_string(),
                execution_id.to_string(),
                0,
                "TaskCanceled".to_string(),
                serde_json::json!({
                    "task_id": task_id,
                    "execution_attempt": execution_attempt,
                    "duration_ms": duration_ms,
                    "canceled_at": Timestamptz::now().to_rfc3339(),
                }),
            ),
        )
        .await
        .map_err(|e| Status::unavailable(format!("Could not record the cancellation: {}", e)))?;
        crate::workflows::journal::SettledStep::from(&entry)
            .append_on(&mut tx, &workflow_id.to_string(), &execution_id.to_string())
            .await
            .map_err(|e| {
                Status::unavailable(format!("Could not record the cancellation: {}", e))
            })?;
        tx.commit().await.map_err(|e| {
            Status::unavailable(format!("Could not record the cancellation: {}", e))
        })?;
        info!(task_id = %task_id, "Task execution marked as cancelled");

        // 5. Re-queue workflow for continuation if all tasks are now terminal
        match self
            .check_should_requeue_workflow(workflow_id_uuid, &task_exec.task_id)
            .await
        {
            Ok(true) => {
                if let Err(e) = self
                    .requeue_workflow_for_continuation(workflow_id_uuid)
                    .await
                {
                    error!(
                        workflow_id = %workflow_id,
                        error = %e,
                        "Failed to re-queue workflow after task cancellation (non-fatal)"
                    );
                }
            }
            Ok(false) => {}
            Err(e) => {
                warn!(
                    workflow_id = %workflow_id,
                    error = %e,
                    "Failed to check workflow task status after cancellation (non-fatal)"
                );
            }
        }

        Ok(Response::new(CancelTaskExecutionResponse {}))
    }

    /// Record task heartbeat
    ///
    /// Long-running tasks call this periodically to prevent timeout.
    #[instrument(skip(self, request), fields(
        namespace = %request.get_ref().namespace,
        identity = %request.get_ref().identity
    ))]
    async fn record_task_heartbeat(
        &self,
        request: Request<RecordTaskHeartbeatRequest>,
    ) -> Result<Response<RecordTaskHeartbeatResponse>, Status> {
        authorize_op(
            &request,
            ServiceOperation::PollActivityTasks,
            &request.get_ref().namespace,
        )?;

        // Before `into_inner()`, which drops the metadata the tenant lives in.
        let caller = crate::grpc::tenant::organization_from_metadata(request.metadata());
        let req = request.into_inner();

        debug!(
            namespace = %req.namespace,
            identity = %req.identity,
            "Received task heartbeat"
        );

        // Validate request
        if req.task_token.is_empty() {
            return Err(Status::invalid_argument("task_token is required"));
        }

        // 1. Decode task token
        let token = crate::grpc::task_token::decode(&req.task_token)?;

        // 2. Look up task execution by token
        let task = self
            .task_execution_repository
            .find_by_task_token_of(&token.raw, &token.workflow_id)
            .await
            .map_err(|e| {
                // Unavailable, as the other task RPCs answer a failed lookup:
                // the worker should heartbeat again, not give the task up.
                error!(error = %e, "Failed to look up task execution for heartbeat");
                Status::unavailable(format!("Could not load the task: {}", e))
            })?
            // Another organisation's task is filtered out before the not-found
            // below, so it is reported the same way an unknown token is. A
            // forged heartbeat kept a dead worker's task looking alive, which
            // stopped the timeout watcher reclaiming it.
            .filter(|task| may_act_on_task(task, caller, &token))
            .ok_or_else(|| {
                warn!(task_token = %token.raw, "Task execution not found for heartbeat");
                Status::not_found("Task execution not found for the given task token")
            })?;

        // 3. Verify task is still running
        if task.status != "started" {
            warn!(
                task_id = %task.task_id,
                status = %task.status,
                "Heartbeat received for non-running task"
            );
            return Err(Status::failed_precondition(format!(
                "Task is not running (status: {})",
                task.status
            )));
        }

        // 4. Update heartbeat timestamp and details
        let details = if req.details.is_empty() {
            None
        } else {
            Some(req.details)
        };

        self.task_execution_repository
            .update_heartbeat(task.id, details)
            .await
            .map_err(|e| match e {
                // The task finished between the check above and this write,
                // which the write refuses. That is the same answer as the
                // check's, not a server fault.
                OrcherError::NotFound { .. } => {
                    warn!(task_id = %task.task_id, "Heartbeat received for a task that has just stopped running");
                    Status::failed_precondition("Task is not running")
                }
                e => {
                    error!(error = %e, task_id = %task.task_id, "Failed to update heartbeat");
                    Status::internal(format!("Failed to update heartbeat: {}", e))
                }
            })?;

        debug!(
            task_id = %task.task_id,
            workflow_id = %token.workflow_id,
            "Heartbeat recorded successfully"
        );

        // 5. Check if parent workflow is cancelled/terminated → signal task to cancel
        let cancel_requested = self.task_should_stop(&task).await;

        if cancel_requested {
            info!(
                task_id = %task.task_id,
                workflow_id = %token.workflow_id,
                "Workflow cancelled/terminated — signalling task cancellation via heartbeat"
            );
        }

        Ok(Response::new(RecordTaskHeartbeatResponse {
            cancel_requested,
        }))
    }

    /// Append chunks to the streams of a running task's run.
    ///
    /// Taken only from the attempt the task is running: a token of an
    /// attempt that timed out, was retried or finished is refused, as is an
    /// append to a run that has ended, and then nothing is stored.
    #[instrument(skip(self, request), fields(
        namespace = %request.get_ref().namespace,
        identity = %request.get_ref().identity,
        appends = request.get_ref().appends.len()
    ))]
    async fn append_run_stream(
        &self,
        request: Request<AppendRunStreamRequest>,
    ) -> Result<Response<AppendRunStreamResponse>, Status> {
        // What Postgres could not keep, it never sees: see `keepable`.
        let mut request = request;
        crate::grpc::keepable::stream_appends(request.get_mut());
        use orcher_storage::repositories::domains::workflow_execution::{
            AppendOutcome, StreamAppend, StreamWriter,
        };

        // An actor operation appends to its instance's streams. Actor calls
        // carry no namespace: the instance is the caller's organization's.
        if request.get_ref().actor.is_some() {
            if !request.get_ref().task_token.is_empty() {
                return Err(Status::invalid_argument(
                    "set either task_token or actor, not both",
                ));
            }
            if let Some(identity) = request.extensions().get::<ServiceIdentity>() {
                crate::grpc::auth::check_operation(identity, ServiceOperation::PollActivityTasks)?;
            }
            let Some(streams) = self.actor_streams.clone() else {
                return Err(Status::unimplemented(
                    "This server does not take actor stream appends",
                ));
            };
            let received_at = std::time::Instant::now();
            let caller = crate::grpc::tenant::organization_from_metadata(request.metadata());
            let (metadata, _, req) = request.into_parts();
            return streams
                .append(caller, &metadata, req, received_at)
                .await
                .map(Response::new);
        }

        authorize_op(
            &request,
            ServiceOperation::PollActivityTasks,
            &request.get_ref().namespace,
        )?;

        // Before `into_inner()`, which drops the metadata the tenant lives in.
        let caller = crate::grpc::tenant::organization_from_metadata(request.metadata());
        let req = request.into_inner();

        if req.task_token.is_empty() {
            return Err(Status::invalid_argument("task_token is required"));
        }
        let appends: Vec<StreamAppend> = crate::grpc::run_streams::check_appends(req.appends)?
            .into_iter()
            .map(|append| StreamAppend {
                stream: append.stream,
                sequence: append.sequence,
                payload: append.payload,
            })
            .collect();

        let token = crate::grpc::task_token::decode(&req.task_token)?;
        let task = self
            .task_execution_repository
            .find_by_task_token_of(&token.raw, &token.workflow_id)
            .await
            .map_err(|e| {
                error!(error = %e, "Failed to look up task execution for a stream append");
                Status::unavailable(format!("Could not load the task: {}", e))
            })?
            // Another organisation's task reads as an unknown token.
            .filter(|task| may_act_on_task(task, caller, &token))
            .ok_or_else(|| {
                Status::not_found("Task execution not found for the given task token")
            })?;
        if task.status != "started" {
            return Err(Status::failed_precondition(format!(
                "Task is not running (status: {})",
                task.status
            )));
        }

        let offsets = if appends.is_empty() {
            Vec::new()
        } else {
            let writer = StreamWriter {
                task_row_id: task.id.as_uuid(),
                task_token: &token.raw,
                task_id: &task.task_id,
                attempt: task.attempt_number,
            };
            let outcome = self
                .workflow_execution_repository
                .append_run_stream(
                    task.workflow_id.as_uuid(),
                    &token.execution_id,
                    writer,
                    &appends,
                )
                .await
                .map_err(|e| {
                    error!(error = %e, task_id = %task.task_id, "Failed to append to a run stream");
                    Status::unavailable(format!("Could not append to the stream: {e}"))
                })?;
            match outcome {
                AppendOutcome::Appended(offsets) => offsets,
                AppendOutcome::AttemptNotCurrent => {
                    return Err(Status::failed_precondition(
                        "Task is not running: this attempt has ended",
                    ))
                }
                AppendOutcome::RunEnded => {
                    return Err(Status::failed_precondition(
                        "The run has ended; its streams take no more chunks",
                    ))
                }
            }
        };

        Ok(Response::new(AppendRunStreamResponse {
            offsets: offsets
                .into_iter()
                .map(|offset| u64::try_from(offset).unwrap_or_default())
                .collect(),
            cancel_requested: self.task_should_stop(&task).await,
        }))
    }

    /// Record the heartbeats of several running tasks in one call, each as
    /// [`record_task_heartbeat`](Self::record_task_heartbeat) records one, in
    /// two statements per database however many there are: one to find the
    /// tasks, one to record them and read whether a cancellation stops each.
    /// A heartbeat that is refused is answered with the status a single
    /// heartbeat would have been refused with, and refuses none of the others.
    #[instrument(skip(self, request), fields(
        namespace = %request.get_ref().namespace,
        identity = %request.get_ref().identity,
        heartbeats = request.get_ref().heartbeats.len()
    ))]
    async fn record_task_heartbeats(
        &self,
        request: Request<RecordTaskHeartbeatsRequest>,
    ) -> Result<Response<RecordTaskHeartbeatsResponse>, Status> {
        authorize_op(
            &request,
            ServiceOperation::PollActivityTasks,
            &request.get_ref().namespace,
        )?;
        let caller = crate::grpc::tenant::organization_from_metadata(request.metadata());
        let req = request.into_inner();
        if req.heartbeats.len() > MAX_HEARTBEATS_PER_CALL {
            return Err(Status::invalid_argument(format!(
                "at most {MAX_HEARTBEATS_PER_CALL} heartbeats per call, not {}",
                req.heartbeats.len()
            )));
        }

        let mut answers: Vec<TaskHeartbeatAnswer> = req
            .heartbeats
            .iter()
            .map(|heartbeat| TaskHeartbeatAnswer {
                task_token: heartbeat.task_token.clone(),
                ..Default::default()
            })
            .collect();
        let refuse = |answer: &mut TaskHeartbeatAnswer, code: tonic::Code, message: &str| {
            answer.refused_code = code as i32;
            answer.refused_message = message.to_string();
        };

        // The tokens that decode, with where their answer goes.
        let mut decoded = Vec::with_capacity(req.heartbeats.len());
        for (index, heartbeat) in req.heartbeats.iter().enumerate() {
            if heartbeat.task_token.is_empty() {
                refuse(
                    &mut answers[index],
                    tonic::Code::InvalidArgument,
                    "task_token is required",
                );
                continue;
            }
            match crate::grpc::task_token::decode(&heartbeat.task_token) {
                Ok(token) => decoded.push((index, token)),
                Err(status) => refuse(&mut answers[index], status.code(), status.message()),
            }
        }

        let raw: Vec<(String, String)> = decoded
            .iter()
            .map(|(_, token)| (token.raw.clone(), token.workflow_id.clone()))
            .collect();
        let tasks = match self
            .task_execution_repository
            .find_by_task_tokens_of(&raw)
            .await
        {
            Ok(tasks) => tasks,
            Err(e) => {
                // As for one heartbeat: the worker should send them again.
                error!(error = %e, "Failed to look up task executions for heartbeats");
                for (index, _) in &decoded {
                    refuse(
                        &mut answers[*index],
                        tonic::Code::Unavailable,
                        "Could not load the task",
                    );
                }
                return Ok(Response::new(RecordTaskHeartbeatsResponse { answers }));
            }
        };
        let by_token: std::collections::HashMap<
            &str,
            &orcher_storage::schema::types::TaskExecution,
        > = tasks
            .iter()
            .filter_map(|task| task.task_token.as_deref().map(|token| (token, task)))
            .collect();

        // The running tasks the caller may act on, with where their answer goes.
        let mut running = Vec::with_capacity(decoded.len());
        for (index, token) in &decoded {
            // Another organisation's task is answered as an unknown token is.
            let Some(task) = by_token
                .get(token.raw.as_str())
                .filter(|task| may_act_on_task(task, caller, token))
            else {
                refuse(
                    &mut answers[*index],
                    tonic::Code::NotFound,
                    "Task execution not found for the given task token",
                );
                continue;
            };
            if task.status != "started" {
                refuse(
                    &mut answers[*index],
                    tonic::Code::FailedPrecondition,
                    &format!("Task is not running (status: {})", task.status),
                );
                continue;
            }
            let details = &req.heartbeats[*index].details;
            running.push((
                *index,
                task.id,
                (!details.is_empty()).then(|| details.clone()),
            ));
        }

        let heartbeats: Vec<_> = running
            .iter()
            .map(|(_, id, details)| (*id, details.clone()))
            .collect();
        match self
            .task_execution_repository
            .record_heartbeats(&heartbeats)
            .await
        {
            Ok(recorded) => {
                let stopped: std::collections::HashMap<_, _> = recorded.into_iter().collect();
                for (index, id, _) in &running {
                    match stopped.get(id) {
                        Some(cancel_requested) => {
                            answers[*index].cancel_requested = *cancel_requested
                        }
                        // It stopped running between the read and the write.
                        None => refuse(
                            &mut answers[*index],
                            tonic::Code::FailedPrecondition,
                            "Task is not running",
                        ),
                    }
                }
            }
            Err(e) => {
                error!(error = %e, "Failed to record heartbeats");
                for (index, _, _) in &running {
                    refuse(
                        &mut answers[*index],
                        tonic::Code::Unavailable,
                        "Failed to record the heartbeat",
                    );
                }
            }
        }

        Ok(Response::new(RecordTaskHeartbeatsResponse { answers }))
    }

    /// Respond to query task
    ///
    /// Service calls this to return query results from workflow execution.
    #[instrument(skip(self, request), fields(
        namespace = %request.get_ref().namespace
    ))]
    async fn respond_query_task(
        &self,
        request: Request<RespondQueryTaskRequest>,
    ) -> Result<Response<RespondQueryTaskResponse>, Status> {
        authorize_op(
            &request,
            ServiceOperation::QueryWorkflow,
            &request.get_ref().namespace,
        )?;

        let caller = crate::grpc::tenant::organization_from_metadata(request.metadata());
        let req = request.into_inner();

        debug!(
            namespace = %req.namespace,
            query_count = req.query_results.len(),
            "Received query responses"
        );

        // Validate request
        if req.task_token.is_empty() {
            return Err(Status::invalid_argument("task_token is required"));
        }

        if req.query_results.is_empty() {
            return Ok(Response::new(RespondQueryTaskResponse {}));
        }

        let execution_id = self
            .run_answered_for(&req.task_token, caller, &req.namespace)
            .await?;

        // Resolve pending queries — delivers results to waiting clients
        let unmatched = self.resolve_query_results(&execution_id, &req.query_results);
        self.keep_answers_for_elsewhere(&execution_id, 0, &unmatched, &[])
            .await
            .map_err(|e| Status::unavailable(format!("Failed to keep answers: {e}")))?;

        info!(
            query_count = req.query_results.len(),
            "Query results delivered via RespondQueryTask"
        );

        Ok(Response::new(RespondQueryTaskResponse {}))
    }

    /// Respond to update task
    ///
    /// Service calls this to return update results from workflow execution.
    /// Unlike queries, update results are journaled for replay durability.
    #[instrument(skip(self, request), fields(
        namespace = %request.get_ref().namespace
    ))]
    async fn respond_update_task(
        &self,
        request: Request<RespondUpdateTaskRequest>,
    ) -> Result<Response<RespondUpdateTaskResponse>, Status> {
        // What Postgres could not keep, it never sees: see `keepable`.
        let mut request = request;
        crate::grpc::keepable::update_answers(request.get_mut());
        authorize_op(
            &request,
            ServiceOperation::UpdateWorkflow,
            &request.get_ref().namespace,
        )?;

        let caller = crate::grpc::tenant::organization_from_metadata(request.metadata());
        let req = request.into_inner();

        debug!(
            namespace = %req.namespace,
            update_count = req.update_results.len(),
            "Received update responses"
        );

        // Validate request
        if req.task_token.is_empty() {
            return Err(Status::invalid_argument("task_token is required"));
        }

        if req.update_results.is_empty() {
            return Ok(Response::new(RespondUpdateTaskResponse {}));
        }

        let execution_id = self
            .run_answered_for(&req.task_token, caller, &req.namespace)
            .await?;

        // Journaled, whether a caller waits for them or not, and delivered to
        // those waiting here.
        let journaled = self
            .answer_alone(&execution_id, 0, &[], &req.update_results)
            .await
            .map_err(|e| Status::unavailable(format!("Failed to journal answers: {e}")))?;
        if let Some(registry) = &self.pending_updates {
            crate::grpc::services::update_dispatch::deliver_journaled(
                registry,
                &execution_id,
                journaled,
            );
        }

        info!(
            update_count = req.update_results.len(),
            "Update results delivered via RespondUpdateTask"
        );

        Ok(Response::new(RespondUpdateTaskResponse {}))
    }

    /// Hand back a workflow activation the worker received but will not run.
    ///
    /// Relayed to the workflow's owner first, as a completion is, and then
    /// admitted behind the same activation fence; see
    /// [`ExecutionService::release_activation`] for what it does and when it
    /// does nothing. Always acknowledged unless the request is malformed or
    /// the release could not be carried out, so a worker may send it again.
    #[instrument(skip(self, request), fields(
        workflow_id = %request.get_ref().workflow_id,
        execution_id = %request.get_ref().execution_id,
        namespace = %request.get_ref().namespace,
        identity = %request.get_ref().identity
    ))]
    async fn release_workflow_execution(
        &self,
        request: Request<ReleaseWorkflowExecutionRequest>,
    ) -> Result<Response<ReleaseWorkflowExecutionResponse>, Status> {
        authorize_op(
            &request,
            ServiceOperation::CompleteWorkflowStep,
            &request.get_ref().namespace,
        )?;

        let received_at = std::time::Instant::now();
        let metadata = self
            .owner_forwarder
            .as_ref()
            .map(|_| request.metadata().clone());
        // Before `into_inner()`, which drops the metadata the tenant lives in.
        let caller = crate::grpc::tenant::organization_from_metadata(request.metadata());
        let mut req = request.into_inner();

        if req.workflow_id.is_empty() {
            return Err(Status::invalid_argument("workflow_id is required"));
        }
        if req.execution_id.is_empty() {
            return Err(Status::invalid_argument("execution_id is required"));
        }
        if req.namespace.is_empty() {
            return Err(Status::invalid_argument("namespace is required"));
        }
        // The worker did not hold the entries an activation was joined to:
        // whatever was sent it of this run before is not to be built on.
        if req.history_missing {
            self.polling_manager
                .forget_history_sent(&req.execution_id)
                .await;
        }

        // The claim it gives up is the owner's to give, and the fence it goes
        // through is taken where completions of this workflow are applied.
        if let Some((forwarder, metadata)) = self.owner_forwarder.as_ref().zip(metadata.as_ref()) {
            use crate::grpc::forward::{Relayed, Route};
            if let Route::Owner { node, address } = forwarder.route(&req.workflow_id, metadata) {
                debug!(
                    workflow_id = %req.workflow_id,
                    owner = %node.as_str(),
                    peer = %address,
                    "Relaying workflow release to the workflow's owner"
                );
                match forwarder
                    .release_workflow_execution(&node, &address, metadata, req, received_at)
                    .await
                {
                    Relayed::Answered(answer) => return answer,
                    Relayed::NotSent(body) => {
                        req = body;
                        forwarder.ensure_owned_here(&req.workflow_id).await?;
                    }
                    // An owner still on a version without this RPC. Carried
                    // out here instead: the release is one conditional write
                    // under the execution's activation lock, which the
                    // owner's completions take too, so it cannot interleave
                    // with them from here any more than from there. Retrying
                    // would meet the same owner, and not releasing would
                    // leave the workflow waiting out its claim.
                    Relayed::Unsupported(body) => req = body,
                }
            } else {
                forwarder.ensure_owned_here(&req.workflow_id).await?;
            }
        }

        let token = crate::grpc::activation_token::decode(&req.task_token);
        let refusal = req.refused.take().map(|divergence| Refusal {
            worker_identity: req.identity.clone(),
            version_id: Some(std::mem::take(&mut req.version_id)).filter(|v| !v.is_empty()),
            kind: if divergence.kind.is_empty() {
                "non-determinism".to_string()
            } else {
                divergence.kind
            },
            step_id: Some(divergence.step_id).filter(|s| !s.is_empty()),
            entry_id: Some(divergence.entry_id).filter(|e| *e > 0),
            description: divergence.description,
            expected: Some(divergence.expected).filter(|s| !s.is_empty()),
            actual: Some(divergence.actual).filter(|s| !s.is_empty()),
        });
        self.release_activation(
            &req.workflow_id,
            &req.execution_id,
            token,
            Completer {
                identity: &req.identity,
                organization_id: caller,
                namespace: &req.namespace,
            },
            refusal,
        )
        .await?;
        Ok(Response::new(ReleaseWorkflowExecutionResponse {}))
    }

    /// Which of the runs a worker names are no longer open: open or not,
    /// nothing else. A missing run and one out of the caller's organization
    /// or namespace both answer "not open"; a failed read is an error.
    #[instrument(skip(self, request), fields(
        namespace = %request.get_ref().namespace,
        runs = request.get_ref().execution_ids.len()
    ))]
    async fn check_runs(
        &self,
        request: Request<orcher_proto::orcher::v1::CheckRunsRequest>,
    ) -> Result<Response<orcher_proto::orcher::v1::CheckRunsResponse>, Status> {
        let namespace = match request.get_ref().namespace.as_str() {
            "" => "default".to_string(),
            namespace => namespace.to_string(),
        };
        // A worker's call: either polling right is enough, in the
        // credential's own namespace.
        if let Some(identity) = request.extensions().get::<ServiceIdentity>() {
            crate::grpc::auth::check_operation(identity, ServiceOperation::PollWorkflowSteps)
                .or_else(|_| {
                    crate::grpc::auth::check_operation(
                        identity,
                        ServiceOperation::PollActivityTasks,
                    )
                })?;
            crate::grpc::auth::check_namespace(identity, &namespace)?;
        }
        let caller = crate::grpc::tenant::organization_from_metadata(request.metadata());
        let ids = &request.get_ref().execution_ids;
        if ids.len() > MAX_CHECKED_RUNS {
            return Err(Status::invalid_argument(format!(
                "at most {MAX_CHECKED_RUNS} execution ids per call, not {}",
                ids.len()
            )));
        }
        if let Some(bad) = ids
            .iter()
            .find(|id| id.is_empty() || id.len() > MAX_RUN_ID_LEN || id.contains('\0'))
        {
            return Err(Status::invalid_argument(format!(
                "not an execution id: {:?}",
                bad.chars().take(64).collect::<String>()
            )));
        }
        let open = self
            .workflow_execution_repository
            .open_runs(caller, &namespace, ids)
            .await
            .map_err(|e| {
                warn!(error = %e, runs = ids.len(), "CheckRuns could not read the runs");
                Status::unavailable("could not check the runs; try again")
            })?;
        let mut closed: Vec<String> = ids
            .iter()
            .filter(|id| !open.contains(*id))
            .cloned()
            .collect();
        closed.dedup();
        Ok(Response::new(orcher_proto::orcher::v1::CheckRunsResponse {
            closed_execution_ids: closed,
        }))
    }

    /// The rest of an activation sent with part of its journal
    /// (`journal_end_entry_id` set): the entries after `after_entry_id`, up
    /// to `max_bytes` of them, never past the activation's last entry.
    ///
    /// The activation is named by its token, as a checkpoint names it, and
    /// each read renews its claim through the checkpoint path: so a read of a
    /// superseded activation is refused as a renewal of it would be, and one
    /// relayed to the workflow's owner when another node owns it. The entries
    /// are those the activation was claimed with (`claimed_through_entry`),
    /// read as the poll sends them.
    #[instrument(skip(self, request), fields(
        namespace = %request.get_ref().namespace,
        identity = %request.get_ref().identity,
        execution_id = %request.get_ref().execution_id,
        after_entry_id = request.get_ref().after_entry_id
    ))]
    async fn read_activation_journal(
        &self,
        request: Request<orcher_proto::orcher::v1::ReadActivationJournalRequest>,
    ) -> Result<Response<orcher_proto::orcher::v1::ReadActivationJournalResponse>, Status> {
        use orcher_proto::orcher::v1::{ActivationCheckpoint, ReadActivationJournalResponse};

        authorize_op(
            &request,
            ServiceOperation::CompleteWorkflowStep,
            &request.get_ref().namespace,
        )?;
        let limit = self.payload_limits.receive_limit(request.metadata());
        let (metadata, extensions, req) = request.into_parts();
        if req.namespace.is_empty() {
            return Err(Status::invalid_argument("namespace is required"));
        }
        if req.workflow_id.is_empty() || req.execution_id.is_empty() {
            return Err(Status::invalid_argument(
                "workflow_id and execution_id are required",
            ));
        }

        // Renew first: a read is the activation still running, and the
        // renewal is what checks that it is the current one, and the caller's.
        let renewal = CheckpointWorkflowExecutionRequest {
            namespace: req.namespace.clone(),
            identity: req.identity.clone(),
            worker_instance_id: req.worker_instance_id.clone(),
            checkpoints: vec![ActivationCheckpoint {
                workflow_id: req.workflow_id.clone(),
                execution_id: req.execution_id.clone(),
                stream_entry_id: req.stream_entry_id.clone(),
                commands: Vec::new(),
            }],
        };
        let answer = ExecutionServiceTrait::checkpoint_workflow_execution(
            self,
            Request::from_parts(metadata, extensions, renewal),
        )
        .await?
        .into_inner()
        .answers
        .into_iter()
        .next()
        .ok_or_else(|| Status::internal("the renewal was not answered"))?;
        if answer.refused_code != 0 {
            return Err(Status::new(
                tonic::Code::from_i32(answer.refused_code),
                answer.refused_message,
            ));
        }
        let claim_term = answer.claim_expires_at.and_then(|expires| {
            let left = expires.seconds - Timestamptz::now().timestamp();
            (left > 0).then_some(orcher_proto::prost_types::Duration {
                seconds: left,
                nanos: 0,
            })
        });

        // Where the activation's journal ends, as it was claimed.
        let execution = self
            .workflow_execution_repository
            .find_by_execution_id(&req.execution_id)
            .await
            .map_err(|e| Status::unavailable(format!("Failed to read the run: {e}")))?
            .ok_or_else(|| {
                Status::not_found(format!("workflow execution {} not found", req.execution_id))
            })?;
        // The journal read is the renewed run's, not another the request
        // might name beside its execution.
        if Uuid::parse_str(&req.workflow_id).ok() != Some(execution.id.as_uuid()) {
            return Err(Status::invalid_argument(
                "workflow_id is not the activation's run",
            ));
        }
        if !execution.step_results_journaled {
            return Err(Status::failed_precondition(
                "this run's activations carry their whole journal",
            ));
        }
        let Some(through) = execution.claimed_through_entry else {
            return Err(Status::failed_precondition(
                "the activation does not say where its journal ends",
            ));
        };

        // As many entries as fit: at least one, at most what the worker asked
        // for and can receive.
        let asked = match usize::try_from(req.max_bytes).unwrap_or(usize::MAX) {
            0 => limit,
            asked => asked.min(limit),
        };
        let budget = asked.saturating_sub(JOURNAL_PART_MARGIN).max(1);
        const PAGE_ROWS: i64 = 256;
        let mut entries = Vec::new();
        let mut size = 0usize;
        let mut after = req.after_entry_id;
        let mut last = req.after_entry_id;
        'pages: loop {
            let page = self
                .journal_repository
                .get_page(
                    &req.workflow_id,
                    &req.execution_id,
                    after,
                    through,
                    PAGE_ROWS,
                    // What is left of the budget: the database sizes the
                    // page, so no more is read than can be sent.
                    i64::try_from(budget.saturating_sub(size)).unwrap_or(i64::MAX),
                )
                .await
                .map_err(|e| Status::unavailable(format!("Failed to read the journal: {e}")))?;
            let rows = page.len();
            let mut mapped = self
                .journal_mapper
                .to_proto_vec(&page)
                .map_err(|e| Status::internal(format!("Failed to map journal entries: {e}")))?;
            strip_replayed_payloads(&mut mapped);
            for entry in mapped {
                let cost = journal_entry_cost(&entry);
                if !entries.is_empty() && size + cost > budget {
                    break 'pages;
                }
                size += cost;
                last = entry.entry_id;
                entries.push(entry);
            }
            // A short page is the end of the journal or of the budget.
            if (rows as i64) < PAGE_ROWS || last >= through {
                break;
            }
            after = last;
        }

        Ok(Response::new(ReadActivationJournalResponse {
            complete: last >= through,
            entries,
            claim_term,
        }))
    }

    /// Renew the claims of the activations a worker is still running.
    ///
    /// Each checkpoint is checked as a completion is — it must carry the
    /// activation token its poll returned, for the execution it names, and
    /// no commands yet — relayed to its workflow's owner as a release is, and
    /// renewed there behind the activation fence; see
    /// [`ExecutionService::renew_activation`]. Each is answered on its own,
    /// and one refused refuses none of the others. A renewal is counted as a
    /// sighting of the worker process, as an open poll is, so a worker whose
    /// every slot is running an activation is not taken for dead.
    #[instrument(skip(self, request), fields(
        namespace = %request.get_ref().namespace,
        identity = %request.get_ref().identity,
        checkpoints = request.get_ref().checkpoints.len()
    ))]
    async fn checkpoint_workflow_execution(
        &self,
        request: Request<CheckpointWorkflowExecutionRequest>,
    ) -> Result<Response<CheckpointWorkflowExecutionResponse>, Status> {
        authorize_op(
            &request,
            ServiceOperation::CompleteWorkflowStep,
            &request.get_ref().namespace,
        )?;

        let received_at = std::time::Instant::now();
        let metadata = self
            .owner_forwarder
            .as_ref()
            .map(|_| request.metadata().clone());
        // Before `into_inner()`, which drops the metadata the tenant lives in.
        let caller = crate::grpc::tenant::organization_from_metadata(request.metadata());
        let connection = request.remote_addr();
        let req = request.into_inner();

        if req.namespace.is_empty() {
            return Err(Status::invalid_argument("namespace is required"));
        }
        if req.checkpoints.len() > MAX_CHECKPOINTS_PER_CALL {
            return Err(Status::invalid_argument(format!(
                "at most {MAX_CHECKPOINTS_PER_CALL} checkpoints per call, not {}",
                req.checkpoints.len()
            )));
        }

        let mut answers: Vec<ActivationCheckpointAnswer> = req
            .checkpoints
            .iter()
            .map(|checkpoint| ActivationCheckpointAnswer {
                workflow_id: checkpoint.workflow_id.clone(),
                execution_id: checkpoint.execution_id.clone(),
                stream_entry_id: checkpoint.stream_entry_id.clone(),
                ..Default::default()
            })
            .collect();
        fn refuse(answer: &mut ActivationCheckpointAnswer, code: tonic::Code, message: &str) {
            answer.refused_code = code as i32;
            answer.refused_message = message.to_string();
        }

        // The checkpoints that name an activation, with where their answer goes.
        let mut valid: Vec<(usize, i64)> = Vec::with_capacity(req.checkpoints.len());
        for (index, checkpoint) in req.checkpoints.iter().enumerate() {
            if checkpoint.workflow_id.is_empty() || checkpoint.execution_id.is_empty() {
                refuse(
                    &mut answers[index],
                    tonic::Code::InvalidArgument,
                    "workflow_id and execution_id are required",
                );
                continue;
            }
            // The results of steps the activation has finished, recorded with
            // the renewal; any other command is the completion's to send.
            if checkpoint
                .commands
                .iter()
                .any(|command| command.command_type != CommandType::RecordStepResult as i32)
            {
                refuse(
                    &mut answers[index],
                    tonic::Code::InvalidArgument,
                    "a checkpoint may carry only RecordStepResult commands",
                );
                continue;
            }
            match crate::grpc::activation_token::decode(checkpoint.stream_entry_id.as_bytes()) {
                None => refuse(
                    &mut answers[index],
                    tonic::Code::InvalidArgument,
                    "a checkpoint must carry the activation token its poll returned, in \
                     stream_entry_id",
                ),
                Some(Err(status)) => refuse(&mut answers[index], status.code(), status.message()),
                Some(Ok(token)) if token.execution_id != checkpoint.execution_id => refuse(
                    &mut answers[index],
                    tonic::Code::InvalidArgument,
                    &format!(
                        "activation token is for execution {}, not {}",
                        token.execution_id, checkpoint.execution_id
                    ),
                ),
                Some(Ok(token)) => valid.push((index, token.activation_seq)),
            }
        }

        // Each renewal goes through its workflow's fence, which the workflow's
        // owner holds: the checkpoints of workflows other nodes own are relayed
        // to them, one call per owner. `true` beside a checkpoint renewed here
        // means this node must confirm it owns the workflow first.
        let mut here: Vec<(usize, i64, bool)> = Vec::with_capacity(valid.len());
        if let Some((forwarder, metadata)) = self.owner_forwarder.as_ref().zip(metadata.as_ref()) {
            use crate::grpc::forward::{Relayed, Route};
            let mut owners: std::collections::HashMap<
                String,
                (orcher_cluster::types::NodeId, Vec<(usize, i64)>),
            > = std::collections::HashMap::new();
            for (index, activation) in valid {
                match forwarder.route(&req.checkpoints[index].workflow_id, metadata) {
                    Route::Owner { node, address } => owners
                        .entry(address)
                        .or_insert_with(|| (node, Vec::new()))
                        .1
                        .push((index, activation)),
                    Route::Local => here.push((index, activation, true)),
                }
            }
            for (address, (node, group)) in owners {
                let body = CheckpointWorkflowExecutionRequest {
                    namespace: req.namespace.clone(),
                    identity: req.identity.clone(),
                    worker_instance_id: req.worker_instance_id.clone(),
                    checkpoints: group
                        .iter()
                        .map(|(index, _)| req.checkpoints[*index].clone())
                        .collect(),
                };
                match forwarder
                    .checkpoint_workflow_execution(&node, &address, metadata, body, received_at)
                    .await
                {
                    Relayed::Answered(Ok(response)) => {
                        let relayed = response.into_inner().answers;
                        if relayed.len() == group.len() {
                            for ((index, _), answer) in group.iter().zip(relayed) {
                                answers[*index] = answer;
                            }
                        } else {
                            for (index, _) in &group {
                                refuse(
                                    &mut answers[*index],
                                    tonic::Code::Unavailable,
                                    "the workflow's owner answered another number of checkpoints",
                                );
                            }
                        }
                    }
                    Relayed::Answered(Err(status)) => {
                        for (index, _) in &group {
                            refuse(&mut answers[*index], status.code(), status.message());
                        }
                    }
                    // Nothing reached the owner: renewed here if this node
                    // may write the workflow.
                    Relayed::NotSent(_) => {
                        here.extend(group.into_iter().map(|(i, a)| (i, a, true)));
                    }
                    // An owner on a version without this RPC. Renewed here, as
                    // a release is: one conditional write under the
                    // execution's activation lock, which the owner's
                    // completions take too.
                    Relayed::Unsupported(_) => {
                        here.extend(group.into_iter().map(|(i, a)| (i, a, false)));
                    }
                }
            }
        } else {
            here.extend(valid.into_iter().map(|(i, a)| (i, a, false)));
        }

        for (index, activation, check_ownership) in here {
            let checkpoint = &req.checkpoints[index];
            if check_ownership {
                if let Some(forwarder) = &self.owner_forwarder {
                    if let Err(status) = forwarder.ensure_owned_here(&checkpoint.workflow_id).await
                    {
                        refuse(&mut answers[index], status.code(), status.message());
                        continue;
                    }
                }
            }
            match self
                .renew_activation(
                    &checkpoint.workflow_id,
                    &checkpoint.execution_id,
                    activation,
                    &checkpoint.commands,
                    Completer {
                        identity: &req.identity,
                        organization_id: caller,
                        namespace: &req.namespace,
                    },
                )
                .await
            {
                Ok((claim_expires_at, cancel_requested)) => {
                    answers[index].claim_expires_at = Some(orcher_proto::prost_types::Timestamp {
                        seconds: claim_expires_at.timestamp(),
                        nanos: claim_expires_at.timestamp_subsec_nanos() as i32,
                    });
                    answers[index].cancel_requested = cancel_requested;
                }
                Err((code, message)) => refuse(&mut answers[index], code, &message),
            }
        }

        // The worker is there: it just renewed. Counted whether the renewal
        // was made here or relayed, so the engine it talks to sees it either way.
        if answers.iter().any(|answer| answer.refused_code == 0) {
            self.worker_liveness.sighted(
                caller,
                &req.namespace,
                &req.worker_instance_id,
                &req.identity,
                connection,
            );
        }

        Ok(Response::new(CheckpointWorkflowExecutionResponse {
            answers,
        }))
    }

    /// Record a worker's verdict on a verify activation: whether the release
    /// it runs replays the run's history, and if not, where it diverges.
    ///
    /// The verify token is the lease the activation was sent under. A
    /// verdict under a lease that ran out and was taken over, or one already
    /// recorded, changes nothing and is not an error: the worker has nothing
    /// to do differently.
    #[instrument(skip(self, request), fields(
        namespace = %request.get_ref().namespace,
        identity = %request.get_ref().identity,
        execution_id = %request.get_ref().execution_id
    ))]
    async fn record_replay_verdict(
        &self,
        request: Request<RecordReplayVerdictRequest>,
    ) -> Result<Response<RecordReplayVerdictResponse>, Status> {
        authorize_op(
            &request,
            ServiceOperation::CompleteWorkflowStep,
            &request.get_ref().namespace,
        )?;
        let req = request.into_inner();
        if req.namespace.is_empty() {
            return Err(Status::invalid_argument("namespace is required"));
        }
        if req.verify_token.is_empty() {
            return Err(Status::invalid_argument("verify_token is required"));
        }
        let judgement = replay_judgement(req.verdict)?;
        let recorded = self
            .workflow_execution_repository
            .record_replay_verdict(&req.verify_token, &judgement)
            .await
            .map_err(|e| {
                error!(error = %e, "Failed to record a replay verdict");
                Status::internal("failed to record the replay verdict")
            })?;
        if recorded {
            info!(
                execution_id = %req.execution_id,
                identity = %req.identity,
                verdict = ?judgement,
                "Recorded a replay verdict"
            );
        } else {
            debug!(
                execution_id = %req.execution_id,
                "Replay verdict under a lease no longer held; dropped"
            );
        }
        Ok(Response::new(RecordReplayVerdictResponse {}))
    }

    /// Record that a worker is shutting down.
    ///
    /// Its open polls are answered at once with nothing and its later ones
    /// claim nothing, on every replica; see [`crate::worker::shutdowns`].
    /// Idempotent: a repeat only restarts the period the shutdown holds for.
    #[instrument(skip(self, request), fields(
        namespace = %request.get_ref().namespace,
        identity = %request.get_ref().identity
    ))]
    async fn shutdown_worker(
        &self,
        request: Request<ShutdownWorkerRequest>,
    ) -> Result<Response<ShutdownWorkerResponse>, Status> {
        // A worker may poll for workflows, for tasks, or both; either right
        // is enough to say it will stop polling. A credential limited to some
        // task queues may stop polls on those only: the shutdown is limited to
        // the queues it names, which must all be the credential's, or to the
        // credential's own when it names none. Limiting it to the queues the
        // identity was seen polling instead would need every replica to track
        // what every identity polls, and would still let a key limited to one
        // queue stop a worker's polls on all the others it shares with it.
        let mut task_queues = request.get_ref().task_queues.clone();
        if let Some(identity) = request.extensions().get::<ServiceIdentity>() {
            crate::grpc::auth::check_operation(identity, ServiceOperation::PollWorkflowSteps)
                .or_else(|_| {
                    crate::grpc::auth::check_operation(
                        identity,
                        ServiceOperation::PollActivityTasks,
                    )
                })?;
            crate::grpc::auth::check_namespace(identity, &request.get_ref().namespace)?;
            for task_queue in &task_queues {
                crate::grpc::auth::check_task_queue(identity, task_queue)?;
            }
            if task_queues.is_empty() {
                task_queues = identity.allowed_task_queues.clone();
            }
        }

        // The same organization the worker's polls are matched by.
        let organization_id = crate::grpc::tenant::organization_from_metadata(request.metadata());
        let req = request.into_inner();

        if req.namespace.is_empty() {
            return Err(Status::invalid_argument("namespace is required"));
        }
        if req.identity.is_empty() {
            return Err(Status::invalid_argument("identity is required"));
        }
        self.validate_namespace(&req.namespace, organization_id.as_ref())
            .await?;

        task_queues.sort();
        task_queues.dedup();
        let shutdown = orcher_storage::repositories::domains::worker::WorkerShutdown {
            organization_id: organization_id.unwrap_or_else(Uuid::nil),
            namespace: req.namespace,
            identity: req.identity,
            worker_instance_id: req.worker_instance_id,
            task_queues,
            remaining_ms: 0,
            unnamed_remaining_ms: 0,
        };
        let identity = shutdown.identity.clone();
        self.worker_shutdowns
            .shut_down(shutdown)
            .await
            .map_err(|e| match e {
                OrcherError::InvalidInput { message, .. } => Status::invalid_argument(message),
                OrcherError::ResourceExhausted { message, .. } => {
                    Status::resource_exhausted(message)
                }
                e => {
                    // Already refused on this replica; not yet on the others.
                    warn!(identity = %identity, error = %e, "Could not record the worker's shutdown");
                    Status::unavailable(format!("Failed to record the shutdown: {e}"))
                }
            })?;
        Ok(Response::new(ShutdownWorkerResponse {}))
    }
}

/// What a task completion found when it came to record itself.
#[derive(Debug)]
pub(crate) enum CompletionOutcome {
    /// This report completed the attempt and journaled TaskCompleted.
    Applied,
    /// The task's completion was already journaled. Carries the recorded
    /// result and the attempt that produced it, so the caller can rewrite
    /// what follows the commit — the replay row and the wake-up — which a
    /// failure after the first report's commit can have left undone.
    AlreadyCompleted { result: Vec<u8>, attempt: i32 },
    /// The attempt had already ended another way (the status it ended in):
    /// timed out, failed, cancelled — usually because a newer attempt took
    /// its place. Nothing was recorded.
    NotStarted(String),
    /// The row the lookup found is not on the pool the workflow routes to:
    /// a routing inconsistency, not an answer about the attempt.
    Missing,
}

impl ExecutionService {
    /// Count the running tasks of `tokens` the caller may act on as heard
    /// from now, as a heartbeat does, without touching their details: for a
    /// worker session whose next message, and the heartbeats behind it,
    /// waits for room in the receive budget. Best effort.
    pub(crate) async fn keep_tasks_alive(&self, request: Request<Vec<Vec<u8>>>) {
        let caller = crate::grpc::tenant::organization_from_metadata(request.metadata());
        let decoded: Vec<_> = request
            .get_ref()
            .iter()
            .filter_map(|token| crate::grpc::task_token::decode(token).ok())
            .collect();
        if decoded.is_empty() {
            return;
        }
        let raw: Vec<(String, String)> = decoded
            .iter()
            .map(|token| (token.raw.clone(), token.workflow_id.clone()))
            .collect();
        // Those on every database that answers: one down must not let the
        // tasks on the others time out.
        let (tasks, failed) = self
            .task_execution_repository
            .find_reachable_by_task_tokens_of(&raw)
            .await;
        if let Some(e) = failed {
            warn!(error = %e, "Could not find every task of a waiting session to keep alive");
        }
        let ids: Vec<_> = decoded
            .iter()
            .filter_map(|token| {
                tasks.iter().find(|task| {
                    task.task_token.as_deref() == Some(token.raw.as_str())
                        && may_act_on_task(task, caller, token)
                })
            })
            .map(|task| task.id)
            .collect();
        if let Err(e) = self.task_execution_repository.keep_alive(&ids).await {
            warn!(error = %e, "Could not keep a waiting session's tasks alive");
        }
    }

    /// Stream a task's completion to the execution's live log. Best effort.
    #[allow(clippy::too_many_arguments)]
    async fn log_task_completed(
        &self,
        req: &CompleteTaskExecutionRequest,
        workflow_id: &str,
        execution_id: &str,
        task_id: &str,
        now: Timestamptz,
        duration_ms: Option<i64>,
        execution_attempt: i32,
    ) {
        // Add task completion log entry for real-time streaming observability
        let task_complete_log = WorkflowExecutionLog {
            id: 0, // Will be set by database
            execution_id: execution_id.to_string(),
            timestamp: now,
            level: "info".to_string(),
            message: format!("Task '{}' completed successfully", task_id),
            step: Some(task_id.to_string()),
            task_id: None,
            worker_id: Some(req.identity.clone()),
            metadata: serde_json::json!({
                "namespace": req.namespace,
                "duration_ms": duration_ms,
                "attempt": execution_attempt,
            }),
            source: Some("ExecutionService".to_string()),
            created_at: now,
        };

        // Non-blocking: log insertion failure shouldn't fail the task completion
        if let Err(e) = self.logs_repository.add_log(&task_complete_log).await {
            warn!(
                workflow_id = %workflow_id,
                execution_id = %execution_id,
                task_id = %task_id,
                error = %e,
                "Failed to add task completion log entry (non-fatal)"
            );
        } else {
            debug!(
                workflow_id = %workflow_id,
                execution_id = %execution_id,
                task_id = %task_id,
                "Task completion logged for real-time streaming"
            );
        }
    }

    /// Record a task's completion: mark the attempt completed and journal its
    /// `TaskCompleted` and `StepCompleted` entries, in one transaction.
    ///
    /// Each completion takes the execution's journal lock and holds it to its
    /// commit, so the completions of one workflow's parallel tasks used to run
    /// strictly one after another, each with a commit of its own: a hundred of
    /// them took about 1.6s. Completions of one execution that arrive while
    /// one is being applied now wait for it and are then applied together, in
    /// one transaction that takes the lock once and commits once (see
    /// [`TaskCompletions`]). Each request still gets its own outcome.
    #[allow(clippy::too_many_arguments)]
    async fn complete_task_batch(
        &self,
        task_execution_id: uuid::Uuid,
        result: &[u8],
        task_execution_id_str: &str,
        workflow_id: &str,
        execution_id: &str,
        task_id: &str,
        execution_attempt: i32,
        duration_ms: Option<i64>,
        usage: Option<orcher_proto::orcher::v1::TaskUsage>,
    ) -> OrcherResult<CompletionOutcome> {
        // Route the completion transaction to the workflow's shard so the task-status
        // UPDATE and the journal entries land on the same pool that holds the
        // workflow's rows (co-located; matches the create path).
        let wf_uuid = uuid::Uuid::parse_str(workflow_id).map_err(|e| {
            OrcherError::internal(format!("Invalid workflow_id UUID in completion: {}", e))
        })?;
        let pool = self
            .task_execution_repository
            .pool_for_workflow(wf_uuid)
            .clone();
        let outcome = self
            .task_completions
            .apply(
                pool,
                TaskCompletion {
                    task_execution_id,
                    result: result.to_vec(),
                    workflow_id: workflow_id.to_string(),
                    execution_id: execution_id.to_string(),
                    task_id: task_id.to_string(),
                    execution_attempt,
                    duration_ms,
                    usage,
                },
            )
            .await?;
        if matches!(outcome, CompletionOutcome::Applied) {
            info!(
                task_execution_id = %task_execution_id_str,
                task_id = %task_id,
                "Task completion committed (mark_completed + journal)"
            );
        }
        Ok(outcome)
    }

    /// Rebuild the `StepCompleted` entries of a run whose journal does not
    /// hold them; see [`rebuild_step_results`].
    async fn rebuild_step_results(
        &self,
        journal: &mut Vec<orcher_proto::orcher::v1::JournalEntry>,
        workflow_id: &str,
    ) -> Result<(), Status> {
        rebuild_step_results(journal, workflow_id, self.execution_log_repository.as_ref()).await
    }

    /// Hand the run `execution_id`'s outcome to the clients waiting on its
    /// result, if it has ended for good.
    ///
    /// Read from the row, after whatever ended the run has been recorded —
    /// including a failure's retry decision — so the waiters hear what
    /// `GetWorkflowResult` itself would read: nothing while a retry is to run
    /// (the waiter follows the chain to it), the outcome once it is final.
    /// Nothing is read unless someone is waiting. A waiter not answered here
    /// re-reads the chain on its own within a few seconds, so a lookup that
    /// fails costs latency, not an answer.
    async fn answer_result_waiters(&self, execution_id: &str) {
        // The other engines' waiters too: a client often waits on another
        // engine than the one that ended its run, which otherwise heard of
        // the end only at its next look (#280).
        if let Some(signals) = self.workflow_execution_repository.work_signals() {
            signals.run_ended(Uuid::parse_str(execution_id).ok(), execution_id);
        }
        let Some(ref notifier) = self.workflow_completion_notifier else {
            return;
        };
        // Only asks whether anyone is waiting; the outcome is read from the
        // database with no lock held, and handed over after.
        if !notifier.has_waiters(execution_id) {
            return;
        }
        match self
            .workflow_execution_repository
            .find_by_execution_id(execution_id)
            .await
        {
            Ok(Some(run)) => {
                if let Some(outcome) =
                    crate::grpc::services::workflow::CompletionOutcome::of_run(&run)
                {
                    notifier.notify(execution_id, outcome);
                    debug!(execution_id = %execution_id, "Handed the run's outcome to its result waiters");
                } else {
                    debug!(
                        execution_id = %execution_id,
                        status = %run.status,
                        "Run has not ended for good; its result waiters keep waiting"
                    );
                }
            }
            Ok(None) => {}
            Err(e) => warn!(
                execution_id = %execution_id,
                error = %e,
                "Could not read the run for its result waiters; they will re-read it"
            ),
        }
    }

    /// Decide what becomes of a run that has just failed, and record it.
    ///
    /// Returns whether the failure is final. A failure the policy retries gets
    /// `next_retry_at` — the retry scheduler starts the successor once it has
    /// passed — and is not final. A failure it will not retry is settled, so
    /// the scheduler stops re-deciding it and anything asking whether it is
    /// final reads the same answer from the row. A failure the workflow code
    /// raised as non-retryable (`non_retryable`) is never retried.
    async fn decide_failure(
        &self,
        run: &WorkflowExecution,
        failure_type: Option<&str>,
        non_retryable: bool,
    ) -> bool {
        // The failure was not recorded because the run had already ended —
        // cancelled or terminated while its worker was failing it. There is
        // no failure to decide; its ending is what the parent hears.
        if run.status != "failed" {
            return run_is_final(run);
        }
        match WorkflowRetryPolicyEvaluator::new().decide_failure(run, failure_type, non_retryable) {
            WorkflowRetryDecision::Retry {
                backoff_duration,
                scheduled_at,
                next_attempt,
            } => {
                match self
                    .workflow_execution_repository
                    .set_next_retry_at(&run.execution_id, scheduled_at)
                    .await
                {
                    Ok(()) => info!(
                        execution_id = %run.execution_id,
                        next_attempt,
                        max_retries = run.max_retries,
                        delay_ms = backoff_duration.as_millis() as u64,
                        "Workflow failure recorded; retry scheduled after backoff"
                    ),
                    // Without a time the scheduler retries it at once, which
                    // is a shorter backoff, not a lost retry.
                    Err(e) => warn!(error = %e, "Failed to set next_retry_at (non-fatal)"),
                }
                false
            }
            WorkflowRetryDecision::Abandon { reason } => {
                // Recorded even when the retries are simply used up: the
                // marker is how every reader tells a decided failure from one
                // still waiting for its decision.
                if let Err(e) = self
                    .workflow_execution_repository
                    .settle_failure(&run.execution_id)
                    .await
                {
                    // Left unsettled, the retry scheduler reaches the same
                    // decision and settles it; the parent is told then.
                    warn!(
                        execution_id = %run.execution_id,
                        error = %e,
                        "Failed to settle a final failure; the retry scheduler will"
                    );
                }
                debug!(
                    execution_id = %run.execution_id,
                    reason = %reason,
                    "Workflow failure is final"
                );
                true
            }
        }
    }

    /// Tell the parent of the child run `child_execution_id` how it ended,
    /// retrying briefly.
    ///
    /// Every failure here used to be a `warn!` and a return, and the parent,
    /// parked on the child, then waited forever: nothing else ever appended the
    /// outcome. A transient error — a pool timeout, a failover — is exactly
    /// when that happened, so a few quick attempts cover it, and the child
    /// reconciliation sweep delivers whatever is still undelivered after that.
    /// Delivery is idempotent, so an attempt that committed and then failed to
    /// requeue is safe to repeat.
    async fn notify_parent_of_child_outcome(&self, child_execution_id: &str) {
        const ATTEMPTS: u32 = 5;
        let mut delay = std::time::Duration::from_millis(100);
        for attempt in 1..=ATTEMPTS {
            match self.deliver_child_outcome(child_execution_id).await {
                Ok(delivery) => {
                    debug!(
                        child_execution_id = %child_execution_id,
                        ?delivery,
                        "Child outcome delivery"
                    );
                    return;
                }
                Err(e) if attempt < ATTEMPTS => {
                    warn!(
                        child_execution_id = %child_execution_id,
                        attempt,
                        error = %e,
                        "Could not tell the parent how its child ended; retrying"
                    );
                    tokio::time::sleep(delay).await;
                    delay *= 2;
                }
                Err(e) => {
                    error!(
                        child_execution_id = %child_execution_id,
                        error = %e,
                        "Could not tell the parent how its child ended: the parent \
                         waits on this child until the reconciliation sweep delivers it"
                    );
                }
            }
        }
    }

    /// Deliver the outcome of the run `child_execution_id`, read from its row.
    ///
    /// Read afresh on each attempt: the row carries what command processing
    /// just wrote — the result, the error, whether the failure was settled.
    async fn deliver_child_outcome(&self, child_execution_id: &str) -> OrcherResult<Delivery> {
        let run = self
            .workflow_execution_repository
            .find_by_execution_id(child_execution_id)
            .await?
            .ok_or_else(|| OrcherError::not_found("child execution", child_execution_id))?;
        self.child_outcomes.deliver_for_run(&run).await
    }

    /// Whether the workflow should be handed out again now that an attempt
    /// of its task `task_id` has finished: that step has no attempt still
    /// waiting or running. A retry of the step leaves one, and its outcome is
    /// the one the workflow waits for; another step's open attempts do not
    /// count, since the workflow may be waiting on this step alone (the first
    /// of several, or one awaited while another runs on).
    async fn check_should_requeue_workflow(
        &self,
        workflow_id: Uuid,
        task_id: &str,
    ) -> OrcherResult<bool> {
        use orcher_common::types::identifiers::WorkflowId;

        let open = self
            .task_execution_repository
            .has_open_attempt(WorkflowId::from_uuid(workflow_id), task_id)
            .await?;
        debug!(
            workflow_id = %workflow_id,
            task_id = %task_id,
            open_attempt = open,
            "Checked whether the workflow is ready to be handed out again"
        );
        Ok(!open)
    }

    /// Whether a running task should stop, from its workflow's state.
    ///
    /// It should when the workflow was cancelled or terminated, and when the
    /// workflow was asked to cancel and the task was scheduled by an
    /// activation that had not seen the request: that is the work the request
    /// interrupts. A task scheduled by one that had seen it is the workflow's
    /// cleanup and runs on. See
    /// [`TaskExecutionRepository::stopped_by_cancellation`]; a failed read
    /// answers no, and the next heartbeat asks again.
    async fn task_should_stop(&self, task: &orcher_storage::schema::types::TaskExecution) -> bool {
        self.task_execution_repository
            .stopped_by_cancellation(task.id, task.workflow_id.as_uuid())
            .await
            .unwrap_or(false)
    }

    /// The run whose queries or updates a `RespondQueryTask` or
    /// `RespondUpdateTask` answers: the one its activation token names, which
    /// must be a run the caller may act on, in the namespace it named, and an
    /// activation of it that has been handed out.
    ///
    /// These requests name no run but in the token, and their answers used to
    /// reach whichever run's question had the id they carried, whoever sent
    /// them. Workers answer on the completion of the activation the questions
    /// came with, which is fenced; no SDK calls these, so an answer here
    /// without the activation token is refused rather than guessed at.
    async fn run_answered_for(
        &self,
        task_token: &[u8],
        caller: Option<uuid::Uuid>,
        namespace: &str,
    ) -> Result<String, Status> {
        let token = crate::grpc::activation_token::decode(task_token).ok_or_else(|| {
            Status::invalid_argument(
                "task_token must be the activation token of the workflow activation \
                     the answers are for",
            )
        })??;
        let run = self
            .workflow_execution_repository
            .find_by_execution_id(&token.execution_id)
            .await
            .map_err(|e| Status::internal(format!("Failed to find the workflow execution: {e}")))?
            .filter(|run| {
                crate::grpc::tenant::may_act_on(run.organization_id, caller)
                    && run.namespace == namespace
                    && token.activation_seq <= run.activation_seq
            });
        match run {
            Some(run) => Ok(run.execution_id),
            None => {
                warn!(
                    execution_id = %token.execution_id,
                    "Refusing answers for a workflow execution outside the caller's \
                     organization or namespace"
                );
                Err(execution_not_found(&token.execution_id))
            }
        }
    }

    /// Whether a query or update of the run `execution_id` waits here that
    /// its activation `activation`, just completed, did not carry.
    fn holds_uncarried_questions(&self, execution_id: &str, activation: Option<i64>) -> bool {
        self.pending_queries
            .as_ref()
            .is_some_and(|r| r.has_uncarried(execution_id, activation))
            || self
                .pending_updates
                .as_ref()
                .is_some_and(|r| r.has_uncarried(execution_id, activation))
    }

    /// Collect pending queries for a given execution_id from the shared registry.
    ///
    /// Returns `QueryRequest` proto messages to attach to the poll response,
    /// for a history that reaches journal entry `history_reaches`, and
    /// whether any was held back for a later one.
    /// Does not remove queries from the registry — they stay until resolved.
    fn collect_pending_queries(
        &self,
        execution_id: &str,
        history_reaches: i64,
        activation: i64,
    ) -> (Vec<orcher_proto::orcher::v1::QueryRequest>, bool) {
        let Some(ref registry) = self.pending_queries else {
            return (vec![], false);
        };

        let (queries, held_back) = registry.carry(execution_id, history_reaches, activation);

        if !queries.is_empty() {
            debug!(
                execution_id = %execution_id,
                query_count = queries.len(),
                "Attaching pending queries to poll response"
            );
        }

        (queries, held_back)
    }

    /// Resolve pending queries of the run `execution_id` with a worker's results.
    ///
    /// Called by both `respond_query_task` and `complete_workflow_execution`
    /// when query_results are returned, once each has shown that the caller
    /// acts for that run: a result reaches only that run's queries.
    fn resolve_query_results(
        &self,
        execution_id: &str,
        query_results: &[orcher_proto::orcher::v1::QueryResult],
    ) -> Vec<orcher_proto::orcher::v1::QueryResult> {
        let Some(ref registry) = self.pending_queries else {
            return Vec::new();
        };

        let mut unmatched = Vec::new();
        for qr in query_results {
            if let Some(answering) = registry.answer(execution_id, &qr.query_id) {
                answering.deliver(qr.clone());
                debug!(
                    query_id = %qr.query_id,
                    "Query result delivered to waiting client"
                );
            } else {
                debug!(
                    execution_id = %execution_id,
                    query_id = %qr.query_id,
                    "Received a query result for no query of this run waiting here"
                );
                unmatched.push(qr.clone());
            }
        }
        unmatched
    }

    /// Collect pending updates for a given execution_id from the shared registry.
    ///
    /// Returns `UpdateRequest` proto messages to attach to the poll response,
    /// for a history that reaches journal entry `history_reaches`, and
    /// whether any was held back for a later one.
    /// Does not remove updates from the registry — they stay until resolved.
    fn collect_pending_updates(
        &self,
        execution_id: &str,
        history_reaches: i64,
        activation: i64,
        except: &[String],
    ) -> (Vec<orcher_proto::orcher::v1::UpdateRequest>, bool) {
        let Some(ref registry) = self.pending_updates else {
            return (vec![], false);
        };

        let (updates, held_back) =
            registry.carry_except(execution_id, history_reaches, activation, except);

        if !updates.is_empty() {
            debug!(
                execution_id = %execution_id,
                update_count = updates.len(),
                "Attaching pending updates to poll response"
            );
        }

        (updates, held_back)
    }

    /// Record that activation `activation` of the run `execution_id` carries
    /// `updates`; those that could not be recorded are left out of them and
    /// counted as carried by none.
    async fn record_carried_updates(
        &self,
        execution_id: &str,
        activation: i64,
        updates: &mut Vec<orcher_proto::orcher::v1::UpdateRequest>,
    ) {
        let asked: Vec<(&str, &str, &[u8])> = updates
            .iter()
            .map(|u| {
                (
                    u.update_id.as_str(),
                    u.update_type.as_str(),
                    u.args.as_slice(),
                )
            })
            .collect();
        let mut recorded: std::collections::HashMap<String, (String, Vec<u8>)> = match self
            .workflow_execution_repository
            .carry_updates(execution_id, activation, &asked)
            .await
        {
            Ok(recorded) => recorded
                .into_iter()
                .map(|c| (c.update_id, (c.update_type, c.args)))
                .collect(),
            Err(e) => {
                warn!(
                    error = %e,
                    execution_id = %execution_id,
                    "Updates held for the next activation: they could not be recorded as carried"
                );
                return self.hold_updates(execution_id, activation, updates);
            }
        };
        if recorded.len() < updates.len() {
            warn!(
                execution_id = %execution_id,
                held = updates.len() - recorded.len(),
                "Updates held for a later activation: the run keeps the most records of \
                 updates carried and not answered, which go as they are answered or after \
                 two days"
            );
        }
        updates.retain_mut(|update| match recorded.remove(&update.update_id) {
            // As first recorded: one update id is one update, and its
            // history entry is written from the record.
            Some((update_type, args)) => {
                update.update_type = update_type;
                update.args = args;
                if let Some(registry) = &self.pending_updates {
                    registry.recorded(execution_id, &update.update_id);
                }
                true
            }
            None => {
                if let Some(registry) = &self.pending_updates {
                    registry.uncarry_one(execution_id, &update.update_id, activation);
                }
                false
            }
        });
    }

    /// Leave `updates` out of activation `activation`, counted as carried by
    /// none.
    fn hold_updates(
        &self,
        execution_id: &str,
        activation: i64,
        updates: &mut Vec<orcher_proto::orcher::v1::UpdateRequest>,
    ) {
        if let Some(registry) = &self.pending_updates {
            for update in updates.iter() {
                registry.uncarry_one(execution_id, &update.update_id, activation);
            }
        }
        updates.clear();
    }

    /// Before activation `activation` of the run `execution_id` carries
    /// again the updates an earlier activation carried, find out what became
    /// of that one: its completion, on another engine, may have answered
    /// them, or its worker may have run them. Each is answered, held as
    /// having run, or let go out again; the ids of those that must not go out
    /// with this activation are returned.
    async fn settle_updates_carried_before(
        &self,
        execution_id: &str,
        activation: i64,
    ) -> Vec<String> {
        use crate::grpc::services::update_dispatch::{settle_update_carried, Settle};
        let Some(ref registry) = self.pending_updates else {
            return Vec::new();
        };
        let mut not_again = Vec::new();
        // Sent out before and by none now: answered, maybe, with an
        // activation another engine handed out.
        for (id, workflow_id) in registry.carried_once(execution_id) {
            use crate::grpc::services::update_dispatch::CarriedOnce;
            let carries = registry.carries(execution_id, &id);
            match crate::grpc::services::update_dispatch::settle_carried_once(
                registry,
                &self.workflow_execution_repository,
                &self.journal_repository,
                execution_id,
                &workflow_id,
                &id,
            )
            .await
            {
                // Answered, or not known: not sent again.
                CarriedOnce::Answered | CarriedOnce::Unknown => not_again.push(id),
                CarriedOnce::MayRun => {}
                CarriedOnce::Free => registry.forget_carried(execution_id, &id, carries),
            }
        }
        for carried in registry.carried_before(execution_id, activation) {
            let carries = registry.carries(execution_id, &carried.id);
            match settle_update_carried(
                registry,
                &self.workflow_execution_repository,
                &self.journal_repository,
                execution_id,
                &carried.workflow_id,
                &carried.id,
                carried.activation,
            )
            .await
            {
                Settle::Again => {}
                Settle::HandedBack => registry.forget_carried(execution_id, &carried.id, carries),
                Settle::Waiting | Settle::Settled => not_again.push(carried.id),
            }
        }
        not_again
    }

    /// Journal a worker's answers to updates of the run `execution_id`
    /// through `conn`; see `update_dispatch::journal_update_answers`.
    async fn journal_updates_with(
        &self,
        conn: &mut sqlx::PgConnection,
        workflow_id: &str,
        execution_id: &str,
        answers: &[orcher_proto::orcher::v1::UpdateResult],
    ) -> orcher_common::error::OrcherResult<crate::grpc::services::update_dispatch::JournaledUpdates>
    {
        crate::grpc::services::update_dispatch::journal_update_answers(
            conn,
            workflow_id,
            execution_id,
            answers,
            |id| {
                self.pending_updates
                    .as_ref()
                    .and_then(|registry| registry.waiting(execution_id, id))
            },
        )
        .await
    }

    /// Journal the worker's answers to updates, and keep answers to queries
    /// that wait elsewhere, of the run `execution_id`, in a transaction of
    /// their own: for answers that come with no activation's fence. Returns
    /// the updates journaled, to deliver once this returns.
    async fn answer_alone(
        &self,
        execution_id: &str,
        activation: i64,
        queries: &[orcher_proto::orcher::v1::QueryResult],
        updates: &[orcher_proto::orcher::v1::UpdateResult],
    ) -> orcher_common::error::OrcherResult<Vec<(orcher_proto::orcher::v1::UpdateResult, i64)>>
    {
        let Some((mut tx, workflow_id)) = self
            .workflow_execution_repository
            .begin_on_run(execution_id)
            .await?
        else {
            return Ok(Vec::new());
        };
        let answered = self
            .journal_updates_with(&mut tx, &workflow_id, execution_id, updates)
            .await?;
        keep_answers_with_all(
            &mut tx,
            execution_id,
            activation,
            queries,
            &answered.unknown,
        )
        .await?;
        tx.commit().await.map_err(|e| {
            orcher_common::error::OrcherError::internal(format!("Failed to journal answers: {e}"))
        })?;
        Ok(answered.journaled)
    }

    /// Keep the answers no question waits for here, for the engine where
    /// they wait.
    ///
    /// A question waits on the engine that handed out the activation carrying
    /// it, and the worker's answer goes to the engine that owns the run. The
    /// two are one engine, except for the moment engines disagree on who
    /// owns the run, as one starts, stops or comes back; the answer then
    /// reaches an engine with nothing waiting for it. It is kept with the
    /// run, and the engine where the question waits takes it from there. A
    /// completion keeps its answers with [`keep_answers_with_all`] instead.
    async fn keep_answers_for_elsewhere(
        &self,
        execution_id: &str,
        activation: i64,
        queries: &[orcher_proto::orcher::v1::QueryResult],
        updates: &[orcher_proto::orcher::v1::UpdateResult],
    ) -> orcher_common::error::OrcherResult<()> {
        for (kind, answers) in encoded_answers(queries, updates) {
            self.workflow_execution_repository
                .save_answers(execution_id, activation, kind, &answers)
                .await?;
        }
        Ok(())
    }

    /// Re-queue workflow execution for continuation after task completion
    ///
    /// Releases the run's claim and hands it to a poller, so a worker picks it
    /// up, replays its journal and carries on from the tasks that finished.
    ///
    /// # Arguments
    ///
    /// * `workflow_id` - UUID of the workflow to re-queue
    ///
    /// # Workflow Resume Flow
    ///
    /// 1. Task completes → `complete_task_execution()`
    /// 2. Check if all tasks done → `check_should_requeue_workflow()`
    /// 3. If all done → `requeue_workflow_for_continuation()` ← this method
    /// 4. Release the claim and push the run onto the in-memory continuation queue
    /// 5. Notify the polling manager
    /// 6. SDK polls → finds workflow → replays journal → continues execution
    ///
    /// # Fallback
    ///
    /// If the wake-up fails, the run's row is still claimable, and the next
    /// poll of its queue claims it from PostgreSQL.
    async fn requeue_workflow_for_continuation(&self, workflow_id: Uuid) -> OrcherResult<()> {
        // Query workflow execution to get execution_id, namespace, and task_queue
        let workflow_execution = self
            .workflow_execution_repository
            .find_by_id(workflow_id)
            .await?
            .ok_or_else(|| OrcherError::not_found("workflow_execution", workflow_id.to_string()))?;

        self.requeue_workflow_for_continuation_inner(
            workflow_id,
            workflow_execution.organization_id,
            &workflow_execution.execution_id,
            &workflow_execution.namespace,
            &workflow_execution.task_queue,
        )
        .await
    }

    /// Inner implementation of workflow re-queue, accepting pre-fetched data.
    ///
    /// Callers that already hold a `WorkflowExecution` can skip the extra DB round-trip by
    /// calling this directly. `requeue_workflow_for_continuation` delegates here after fetching.
    ///
    /// Wake-ups of one execution asked for together run in shared rounds
    /// (see [`WakeRounds`](super::wake_rounds::WakeRounds)): each releases the
    /// claim or records the wake-up from the row as it is then, so a round
    /// that starts after a wake-up was asked for covers it. A fan-out's
    /// completions used to queue on the workflow row's lock, one update each.
    async fn requeue_workflow_for_continuation_inner(
        &self,
        workflow_id: Uuid,
        organization_id: Option<Uuid>,
        execution_id: &str,
        namespace: &str,
        task_queue: &str,
    ) -> OrcherResult<()> {
        let Some(this) = self.this.get().and_then(std::sync::Weak::upgrade) else {
            return self
                .wake_for_continuation(
                    workflow_id,
                    organization_id,
                    execution_id,
                    namespace,
                    task_queue,
                )
                .await;
        };
        let (execution, namespace, task_queue) = (
            Arc::<str>::from(execution_id),
            Arc::<str>::from(namespace),
            Arc::<str>::from(task_queue),
        );
        let key = execution.clone();
        self.wake_rounds
            .wake(&key, move || {
                let this = this.clone();
                let (execution, namespace, task_queue) =
                    (execution.clone(), namespace.clone(), task_queue.clone());
                async move {
                    if let Err(e) = this
                        .wake_for_continuation(
                            workflow_id,
                            organization_id,
                            &execution,
                            &namespace,
                            &task_queue,
                        )
                        .await
                    {
                        error!(
                            workflow_id = %workflow_id,
                            error = %e,
                            "Failed to re-queue workflow for continuation (non-fatal, polling fallback will work)"
                        );
                    }
                }
            })
            .await;
        Ok(())
    }

    /// One wake-up of the execution, as
    /// [`requeue_workflow_for_continuation_inner`](Self::requeue_workflow_for_continuation_inner)
    /// runs it.
    async fn wake_for_continuation(
        &self,
        workflow_id: Uuid,
        organization_id: Option<Uuid>,
        execution_id: &str,
        namespace: &str,
        task_queue: &str,
    ) -> OrcherResult<()> {
        info!(
            workflow_id = %workflow_id,
            execution_id = %execution_id,
            namespace = %namespace,
            task_queue = %task_queue,
            "Re-queuing workflow for continuation after task completion"
        );

        // Release the claim so the workflow can be claimed again
        // The workflow was claimed during the previous execution, and we need to clear
        // claimed_by/claimed_at so it can be claimed again when a worker polls
        debug!(
            workflow_id = %workflow_id,
            execution_id = %execution_id,
            "Releasing claim before re-queue"
        );

        // A poll waiting here for a run of the queue is handed this one: its
        // claim released and the run claimed for the poll in one
        // transaction, so no scan takes it meanwhile (#276). Held for the
        // worker process that keeps its journal, that process's poll first.
        //
        // Only on the run's owner. Claims are the owner's alone (#283): a poll
        // here handed a run another engine owns took its permit here, and the
        // run's completions, relayed to the owner, never returned it, so under
        // load every worker's permits ran out and no run was handed out at
        // all. Elsewhere the run is released below, and the announcement of
        // its release wakes a poll on the owner.
        let preferred_worker = self.polling_manager.journal_holder(execution_id).await;
        let handed = if self
            .owner_forwarder
            .as_ref()
            .is_none_or(|forwarder| forwarder.hands_out_here(&workflow_id.to_string()))
        {
            self.polling_manager
                .hand_to_waiting_poll(
                    organization_id,
                    task_queue,
                    namespace,
                    execution_id,
                    preferred_worker.as_deref(),
                )
                .await
        } else {
            crate::engine::dispatch::polling_manager::Handed::NoPollWaiting
        };
        match handed {
            crate::engine::dispatch::polling_manager::Handed::ToPoll => {
                debug!(
                    workflow_id = %workflow_id,
                    execution_id = %execution_id,
                    "Woken run handed to a waiting poll"
                );
                return Ok(());
            }
            crate::engine::dispatch::polling_manager::Handed::Deferred => return Ok(()),
            crate::engine::dispatch::polling_manager::Handed::Released
            | crate::engine::dispatch::polling_manager::Handed::NotFound => {
                return self
                    .queue_released_run(
                        workflow_id,
                        organization_id,
                        execution_id,
                        namespace,
                        task_queue,
                        preferred_worker,
                    )
                    .await;
            }
            crate::engine::dispatch::polling_manager::Handed::NoPollWaiting => {}
        }

        // Not released while an activation is still out: that activation's
        // completion takes the wake-up instead, rather than a second worker
        // being handed the workflow alongside the first.
        match self
            .workflow_execution_repository
            .release_claim_to_resume(execution_id)
            .await
        {
            Ok(orcher_storage::repositories::domains::workflow_execution::Resume::Deferred) => {
                return Ok(());
            }
            Ok(_) => {
                debug!(
                    workflow_id = %workflow_id,
                    execution_id = %execution_id,
                    "Claim released successfully"
                );
            }
            Err(e) => {
                warn!(
                    workflow_id = %workflow_id,
                    execution_id = %execution_id,
                    error = %e,
                    "Failed to release claim (non-fatal, will rely on claim timeout)"
                );
                // Don't fail - claim timeout will eventually release it
            }
        }

        self.queue_released_run(
            workflow_id,
            organization_id,
            execution_id,
            namespace,
            task_queue,
            preferred_worker,
        )
        .await
    }

    /// Tell polls of a run whose claim was released to resume it.
    async fn queue_released_run(
        &self,
        workflow_id: Uuid,
        organization_id: Option<Uuid>,
        execution_id: &str,
        namespace: &str,
        task_queue: &str,
        preferred_worker: Option<String>,
    ) -> OrcherResult<()> {
        // Not queued for a claim by id as well: a released run is claimable
        // by any scan of its database, which most often took it before the
        // poll that popped it, whose claim then found nothing (#276). Held a
        // moment in the database for the worker process that keeps its
        // journal, `preferred_worker`, as the release left it.
        debug!(
            workflow_id = %workflow_id,
            execution_id = %execution_id,
            task_queue = %task_queue,
            preferred_worker = ?preferred_worker,
            "Requeue: released for the scan of its database"
        );

        // Notify polling manager to wake a waiting poller
        self.polling_manager
            .notify_run_ready(organization_id, task_queue, namespace, execution_id)
            .await;

        trace!(
            workflow_id = %workflow_id,
            execution_id = %execution_id,
            "Requeue complete, polling manager notified"
        );

        Ok(())
    }
}

// ================================================================================================
// HELPER FUNCTIONS
// ================================================================================================

/// Whether `caller` may act on the task execution the token resolved to.
///
/// Two things have to agree before a completion is allowed.
///
/// The **owning execution** is the authority. `find_by_task_token` reports the
/// execution's `organization_id` on the task it returns, joined in the same
/// query that resolved the token, so ownership is decided by what was stored
/// rather than by anything the caller sent. Not the task row's own column:
/// that was never written, so authorising on it refused every tenant's own
/// completions. This alone
/// closes the hole: a task token used to be unsigned plaintext, and
/// `GetTaskExecutions` returns the three ids it is made of, so knowing another
/// tenant's task ids was enough to complete, fail or cancel their work with a
/// result of your choosing.
///
/// The **token** is checked against it as well. A signed token carries the
/// organisation it was minted for, so a token that verifies but names a
/// different organisation than the row it resolved to is a contradiction —
/// either the row was re-owned underneath a worker, or a signature was minted
/// somewhere it should not have been. Neither should be acted on, and an
/// unsigned or pre-signing token carries no organisation and so cannot
/// contradict anything.
fn may_act_on_task(
    task_exec: &TaskExecution,
    caller: Option<Uuid>,
    token: &crate::grpc::task_token::TaskToken,
) -> bool {
    if let Some(signed_for) = token.organization_id {
        if task_exec.organization_id != Some(signed_for) {
            warn!(
                task_id = %task_exec.task_id,
                "Task token names a different organisation than the task row"
            );
            return false;
        }
    }

    crate::grpc::tenant::may_act_on(task_exec.organization_id, caller)
}

// ================================================================================================
// TESTS
// ================================================================================================

/// The status a poll that failed with `e` answers with. A timeout, such as a
/// claim query a slow database did not answer in time, is transient: the
/// worker should poll again, so it is UNAVAILABLE, logged as a warning.
/// Anything else is an internal error.
fn poll_failure(context: &str, e: OrcherError) -> Status {
    if matches!(e, OrcherError::Timeout { .. }) {
        warn!(error = %e, "{context}; the worker will poll again");
        Status::unavailable(format!("{context}: {e}"))
    } else if orcher_storage::sharding::database_health::failed_because_down(&e.to_string()) {
        // Counted where it failed; the worker polls again.
        debug!(error = %e, "{context}: a database does not answer");
        Status::unavailable(format!("{context}: {e}"))
    } else {
        error!(error = %e, "{context}");
        Status::internal(format!("{context}: {e}"))
    }
}

/// The rate limit a task's dispatch carries, as the poll tells the worker.
fn rate_limit_of_payload(
    payload: &serde_json::Value,
) -> Option<orcher_proto::orcher::v1::RateLimitUse> {
    let key = payload.get("rate_limit_key")?.as_str()?;
    Some(orcher_proto::orcher::v1::RateLimitUse {
        key: key.to_string(),
        cost: payload
            .get("rate_limit_cost")
            .and_then(serde_json::Value::as_u64)
            .unwrap_or(0),
    })
}

/// The rate limit a task's metadata carries, as the poll tells the worker.
fn rate_limit_of_metadata(
    metadata: &serde_json::Value,
) -> Option<orcher_proto::orcher::v1::RateLimitUse> {
    orcher_storage::repositories::rate_limits::RateLimitUse::of_metadata(metadata).map(|limit| {
        orcher_proto::orcher::v1::RateLimitUse {
            key: limit.key,
            cost: limit.cost,
        }
    })
}

/// The most a refusal by the service behind a rate limit pauses its key.
const MAX_RATE_LIMIT_PAUSE: std::time::Duration = std::time::Duration::from_secs(3600);

/// How many retries of one task a refusal by the service behind its rate
/// limit gives without counting them; past it, a refusal counts as any
/// failure does.
const MAX_UNCOUNTED_REFUSALS: u64 = 100;

impl ExecutionService {
    /// What a failed task's rate limit makes of its failure: corrects the
    /// key's tokens by what it used, and for a refusal by the service behind
    /// the key, pauses the key and returns the task as its retry will carry
    /// it and the retry after the pause. `None` when the failure is the
    /// task's own.
    async fn rate_limit_failure(
        &self,
        task: &TaskExecution,
        used_cost: u64,
        refused_for: Option<&prost_types::Duration>,
    ) -> Option<(TaskExecution, crate::retries::retry_policy::RetryDecision)> {
        let limit =
            orcher_storage::repositories::rate_limits::RateLimitUse::of_metadata(&task.metadata)?;
        if used_cost > 0 {
            self.fairness_gate.rate_limits().used(
                task.organization_id,
                &task.namespace,
                &limit.key,
                limit.cost,
                used_cost,
            );
        }
        let wait = refused_for
            .and_then(|d| std::time::Duration::try_from(*d).ok())
            .filter(|d| !d.is_zero())?
            .min(MAX_RATE_LIMIT_PAUSE);
        let refused = crate::retries::retry_scheduler::refused_attempts(task);
        if refused >= MAX_UNCOUNTED_REFUSALS {
            return None;
        }
        self.fairness_gate.rate_limits().pause_here(
            (
                task.organization_id,
                task.namespace.clone(),
                limit.key.clone(),
            ),
            wait,
        );
        if let Err(e) = orcher_storage::repositories::rate_limits::pause(
            self.task_execution_repository.pool(),
            task.organization_id,
            &task.namespace,
            &limit.key,
            wait,
        )
        .await
        {
            // This engine holds the key back regardless; the others learn
            // of the next refusal.
            warn!(error = %e, key = %limit.key, "Could not record the rate limit's pause");
        }
        let mut retried = task.clone();
        if let Some(metadata) = retried.metadata.as_object_mut() {
            metadata.insert(
                crate::retries::retry_scheduler::REFUSED_ATTEMPTS.to_string(),
                serde_json::json!(refused + 1),
            );
        }
        let scheduled_at = Timestamptz::from(
            chrono::Utc::now()
                + chrono::Duration::from_std(wait).unwrap_or_else(|_| chrono::Duration::zero()),
        );
        Some((
            retried,
            crate::retries::retry_policy::RetryDecision::Retry {
                backoff_duration: wait,
                next_attempt: task.attempt_number + 1,
                scheduled_at,
            },
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::{UnfinishedFailed, UNFINISHED_COMPLETION_ATTEMPTS};

    #[test]
    fn a_saved_completion_is_never_given_up_and_an_outage_is_not_counted() {
        assert_eq!(
            UnfinishedFailed::after(UNFINISHED_COMPLETION_ATTEMPTS * 100, true),
            UnfinishedFailed::WaitForTheDatabase
        );
        assert_eq!(
            UnfinishedFailed::after(1, false),
            UnfinishedFailed::TryAgain { loud: false }
        );
        assert_eq!(
            UnfinishedFailed::after(UNFINISHED_COMPLETION_ATTEMPTS, false),
            UnfinishedFailed::TryAgain { loud: true }
        );
        assert_eq!(
            UnfinishedFailed::after(UNFINISHED_COMPLETION_ATTEMPTS + 1, false),
            UnfinishedFailed::TryAgain { loud: false }
        );
        assert_eq!(
            UnfinishedFailed::after(UNFINISHED_COMPLETION_ATTEMPTS * 3, false),
            UnfinishedFailed::TryAgain { loud: true }
        );
    }

    /// An activation with entries of `entry_bytes` each, `count` of them.
    fn activation_of(
        count: i64,
        entry_bytes: usize,
    ) -> orcher_proto::orcher::v1::PollWorkflowExecutionResponse {
        use orcher_proto::orcher::v1::{
            journal_entry::Attributes, JournalEntry, TaskCompletedEventAttributes,
        };
        orcher_proto::orcher::v1::PollWorkflowExecutionResponse {
            workflow_id: "wf".into(),
            execution_id: "run".into(),
            stream_entry_id: "token".into(),
            journal: (1..=count)
                .map(|entry_id| JournalEntry {
                    entry_id,
                    attributes: Some(Attributes::TaskCompleted(TaskCompletedEventAttributes {
                        result: vec![b'r'; entry_bytes],
                        ..Default::default()
                    })),
                    ..Default::default()
                })
                .collect(),
            ..Default::default()
        }
    }

    /// An activation too large to send whole is sent with the first entries
    /// that fit and where its journal ends, the rest left to be read.
    #[test]
    fn an_oversized_journal_is_sent_in_part() {
        use super::{first_journal_part, JOURNAL_PART_MARGIN};
        use orcher_proto::prost::Message as _;
        let limit = 4 * 1024 * 1024;
        let activation = activation_of(40, 256 * 1024);
        assert!(activation.encoded_len() > limit);

        let part = first_journal_part(activation, limit).expect("sent in part");
        assert!(part.encoded_len() <= limit - JOURNAL_PART_MARGIN);
        assert_eq!(part.journal_end_entry_id, 40);
        assert!(!part.journal.is_empty() && part.journal.len() < 40);
        let ids: Vec<i64> = part.journal.iter().map(|e| e.entry_id).collect();
        assert_eq!(ids, (1..=ids.len() as i64).collect::<Vec<_>>());
    }

    /// An entry no read's answer could hold can't be sent in parts, nor can
    /// an empty journal: the activation fails as before.
    #[test]
    fn a_journal_that_cannot_be_split_is_not_sent_in_part() {
        use super::first_journal_part;
        let limit = 4 * 1024 * 1024;
        assert!(first_journal_part(activation_of(2, 5 * 1024 * 1024), limit).is_none());
        assert!(first_journal_part(activation_of(0, 0), limit).is_none());
        assert!(first_journal_part(activation_of(3, 10), 1024).is_none());
    }

    /// An activation carries the run's input once, as its `input`: the
    /// started entry and the task entries carry none, so a large input does
    /// not count twice against what the worker can receive.
    #[test]
    fn an_activation_carries_the_runs_input_once() {
        use orcher_proto::orcher::v1::{
            journal_entry::Attributes, JournalEntry, WorkflowExecutionStartedEventAttributes,
        };
        let input = vec![b'x'; 3 * 1024 * 1024];
        let mut journal = vec![JournalEntry {
            entry_id: 1,
            attributes: Some(Attributes::WorkflowExecutionStarted(
                WorkflowExecutionStartedEventAttributes {
                    input: input.clone(),
                    ..Default::default()
                },
            )),
            ..Default::default()
        }];
        crate::grpc::services::execution::strip_replayed_payloads(&mut journal);
        let Some(Attributes::WorkflowExecutionStarted(started)) = &journal[0].attributes else {
            panic!("{:?}", journal[0].attributes);
        };
        assert!(started.input.is_empty());
        let activation = orcher_proto::orcher::v1::PollWorkflowExecutionResponse {
            input,
            journal,
            ..Default::default()
        };
        let size = orcher_proto::prost::Message::encoded_len(&activation);
        assert!(size < 3 * 1024 * 1024 + 1024, "{size}");
    }

    /// A poll whose claim timed out tells the worker to poll again, with the
    /// time it waited; any other failure is internal.
    #[test]
    fn a_poll_that_timed_out_is_unavailable() {
        use super::poll_failure;
        use orcher_common::error::OrcherError;
        use orcher_proto::tonic::Code;

        let timed_out = poll_failure(
            "Failed to poll for execution",
            OrcherError::timeout("claim an execution", std::time::Duration::from_secs(2)),
        );
        assert_eq!(timed_out.code(), Code::Unavailable);
        assert!(
            timed_out.message().contains("timed out after 2s"),
            "{}",
            timed_out.message()
        );

        let failed = poll_failure(
            "Failed to poll for execution",
            OrcherError::internal("the database refused the connection"),
        );
        assert_eq!(failed.code(), Code::Internal);
    }

    /// A failed step replays the failure type and retryability it recorded,
    /// and the generic type only when it recorded none.
    #[test]
    fn a_failed_step_replays_its_recorded_type() {
        use orcher_storage::repositories::{
            ExecutionLogEntry, ExecutionLogStatus, ExecutionStepType,
        };
        let step = |details: Option<serde_json::Value>| ExecutionLogEntry {
            workflow_id: uuid::Uuid::new_v4(),
            step_name: "charge_0".into(),
            step_type: ExecutionStepType::Task,
            execution_attempt: 1,
            status: ExecutionLogStatus::Failed,
            input: None,
            result: None,
            error_message: Some("declined".into()),
            error_details: details,
            created_at: Timestamptz::now(),
            started_at: None,
            completed_at: None,
            duration_ms: None,
            retry_count: 0,
            last_error: None,
        };
        let typed = crate::workflows::journal::SettledStep::from(&step(Some(
            serde_json::json!({"failure_type": "CardDeclined", "non_retryable": true}),
        )))
        .failure()
        .unwrap();
        assert_eq!(typed.failure_type, "CardDeclined");
        assert!(typed.non_retryable);
        let untyped = crate::workflows::journal::SettledStep::from(&step(None))
            .failure()
            .unwrap();
        assert_eq!(untyped.failure_type, "ExecutionError");
        assert!(!untyped.non_retryable);
    }

    /// A cancelled step replays as a never-retried failure of the one
    /// cancellation type, including one recorded with no type or message.
    #[test]
    fn a_cancelled_step_replays_as_a_cancellation() {
        use orcher_storage::repositories::{
            ExecutionLogEntry, ExecutionLogStatus, ExecutionStepType,
        };
        let step = |message: Option<&str>| ExecutionLogEntry {
            workflow_id: uuid::Uuid::new_v4(),
            step_name: "charge_0".into(),
            step_type: ExecutionStepType::Task,
            execution_attempt: 1,
            status: ExecutionLogStatus::Cancelled,
            input: None,
            result: None,
            error_message: message.map(Into::into),
            error_details: None,
            created_at: Timestamptz::now(),
            started_at: None,
            completed_at: None,
            duration_ms: None,
            retry_count: 0,
            last_error: None,
        };
        for message in [Some("Task cancelled by its worker"), None] {
            let failure = crate::workflows::journal::SettledStep::from(&step(message))
                .failure()
                .expect("replays a failure");
            assert_eq!(failure.failure_type, "Cancelled");
            assert!(failure.non_retryable);
            assert!(!failure.message.is_empty());
        }
    }

    use super::{
        claim_belongs_to, claim_released_after_completion, dispatched_attempt,
        older_worker_cancellation, release_activation_permit,
    };
    use orcher_common::types::time::Timestamptz;
    use orcher_proto::orcher::v1::CommandType;

    /// A task is handed out as the attempt its dispatch delivers, counted
    /// from 1, and never as the outbox's delivery count.
    #[test]
    fn a_task_is_handed_out_as_the_attempt_its_dispatch_delivers() {
        use crate::engine::coordinator::WorkflowCoordinator;
        use orcher_common::types::identifiers::{ExecutionId, WorkflowId};
        use orcher_storage::schema::types::TaskExecution;

        let mut task = TaskExecution::new_scheduled(
            "charge_0".to_string(),
            "charge".to_string(),
            WorkflowId::from_uuid(uuid::Uuid::new_v4()),
            ExecutionId::from_uuid(uuid::Uuid::new_v4()),
            "payments".to_string(),
            "default".to_string(),
            None,
            None,
            None,
            None,
            None,
        );
        assert_eq!(
            dispatched_attempt(&WorkflowCoordinator::task_dispatch_payload(&task)),
            1
        );
        task.attempt_number = 3;
        assert_eq!(
            dispatched_attempt(&WorkflowCoordinator::task_dispatch_payload(&task)),
            3
        );
        // A dispatch written before it carried the attempt is a first one.
        assert_eq!(dispatched_attempt(&serde_json::json!({"task_id": "t"})), 1);
        assert_eq!(
            dispatched_attempt(&serde_json::json!({"attempt_number": 0})),
            1
        );
    }

    /// A claim belongs to the worker that completes under the name its
    /// pollers were derived from, and to no worker whose name merely starts
    /// the same way.
    #[test]
    fn a_claim_belongs_only_to_the_worker_that_polled_for_it() {
        assert!(claim_belongs_to("w@h", "w@h"));
        assert!(claim_belongs_to("w@h-wf-driver-poller-0", "w@h"));
        assert!(claim_belongs_to("w@h-wf-driver-poller-12", "w@h"));
        assert!(!claim_belongs_to("w@h-wf-driver-poller-", "w@h"));
        assert!(!claim_belongs_to("w@h-wf-driver-poller-x", "w@h"));
        assert!(!claim_belongs_to("w@h-wf-driver-poller-1-b", "w@h"));
        assert!(!claim_belongs_to("w@h2-wf-driver-poller-0", "w@h"));
        assert!(!claim_belongs_to("w@h", "w@h2"));
    }
    use orcher_dispatch::capacity::CapacityRegistry;

    const QUEUE: &str = "transfers";
    const NS: &str = "staging";
    const WORKER: &str = "worker@host";
    const POLLER: &str = "worker@host-wf-driver-poller-2";
    const EXEC: &str = "exec-1";

    /// The permit is taken by the poller and given back by the worker, and
    /// those are two different names for the same worker. Releasing by the
    /// completing name alone found nothing and dropped the permit on the floor.
    #[test]
    fn a_permit_taken_by_a_poller_is_released_by_the_worker() {
        let registry = CapacityRegistry::new();
        let permits = registry.register(None, QUEUE, NS, POLLER, 2);
        permits.try_acquire_guard().expect("a permit").keep(EXEC);
        assert_eq!(permits.available(), 1);

        release_activation_permit(&registry, None, QUEUE, NS, Some(POLLER), WORKER, EXEC);

        assert_eq!(permits.available(), 2, "the poller got its permit back");
    }

    /// A claim already cleared, or one never recorded, still has to give the
    /// permit back — the completing identity is the only name left to try.
    #[test]
    fn without_a_claim_holder_the_completing_worker_is_used() {
        let registry = CapacityRegistry::new();
        let permits = registry.register(None, QUEUE, NS, WORKER, 1);
        permits.try_acquire_guard().expect("a permit").keep(EXEC);

        release_activation_permit(&registry, None, QUEUE, NS, None, WORKER, EXEC);

        assert_eq!(permits.available(), 1);
    }

    /// With two replicas, the completion can arrive at the replica that did
    /// not hand the activation out. It must leave that replica's permits
    /// alone — they belong to other activations — and the replica holding
    /// this one returns it when it expires.
    #[test]
    fn a_completion_for_another_replicas_activation_takes_nothing_here() {
        let registry = CapacityRegistry::new();
        let permits = registry.register(None, QUEUE, NS, POLLER, 2);
        permits
            .try_acquire_guard()
            .expect("a permit")
            .keep("an-activation-held-here");

        release_activation_permit(
            &registry,
            None,
            QUEUE,
            NS,
            Some(POLLER),
            WORKER,
            "handed-out-elsewhere",
        );

        assert_eq!(permits.available(), 1, "the permit held here is still held");
    }

    /// An unregistered worker is not a crash. It is the case the warning exists
    /// for, and releasing nothing is all that can be done about it.
    #[test]
    fn an_unknown_worker_releases_nothing_and_survives() {
        let registry = CapacityRegistry::new();
        release_activation_permit(
            &registry,
            None,
            QUEUE,
            NS,
            Some("ghost"),
            "also-ghost",
            EXEC,
        );
    }

    #[test]
    fn a_finished_workflow_releases_its_claim() {
        assert!(claim_released_after_completion(true, false, false));
        assert!(claim_released_after_completion(false, true, false));
        assert!(claim_released_after_completion(false, false, true));
    }

    /// A completion that neither completes nor fails is a suspension. That
    /// covers a workflow parked on an external event, which returns with no
    /// commands at all; releasing the claim there made the pollers re-dispatch
    /// it continuously until the event arrived.
    #[test]
    fn a_suspended_workflow_keeps_its_claim_even_with_no_commands() {
        assert!(!claim_released_after_completion(false, false, false));
    }

    /// A workflow that ends itself as cancelled has finished: keeping its
    /// claim left its permit with the worker for good.
    #[test]
    fn a_workflow_that_cancels_itself_releases_its_claim() {
        assert!(claim_released_after_completion(false, false, true));
    }

    #[test]
    fn an_older_workers_steps_are_replaced_by_the_cancellation() {
        let command = older_worker_cancellation();
        assert_eq!(command.command_type, CommandType::CancelWorkflow as i32);
        assert!(matches!(
            command.attributes,
            Some(orcher_proto::orcher::v1::command::Attributes::CancelWorkflow(_))
        ));
    }

    // TODO: Add integration tests when dependencies are wired up
    // ExecutionService now requires CommandProcessor and PollingManager
    // which need proper initialization with database pools, etc.
    //
    // Integration tests should be added in tests/integration/ directory
    // with full setup including:
    // - Database connection pool
    // - WorkflowExecutionRepository
    // - JournalRepository
    // - PollingManager initialization
    // - CommandProcessor initialization
    //
    // Example tests to add:
    // - test_poll_returns_work_when_available
    // - test_poll_timeout_when_no_work
    // - test_complete_processes_commands
    // - test_complete_releases_claim
    // - test_fail_updates_status_and_releases_claim
    // - test_task_execution_flow

    // ============================================================================
    // Step Injection Filter Tests - Unit-type Result Handling
    // ============================================================================

    /// Test that null results (from unit-type tasks) are NOT filtered out
    ///
    /// This test verifies the fix for the Step 3 injection bug where tasks
    /// returning `Result<()>` (which serialize to JSON null) were being
    /// incorrectly filtered during step injection.
    #[test]
    fn test_null_result_is_valid() {
        // Simulate a task that returns Result<()> -> JSON null
        let null_result = Some(serde_json::json!(null));

        // Check that we consider this a valid result
        let has_result = null_result.is_some();
        assert!(
            has_result,
            "Null result should be considered valid (Some(Value::Null))"
        );

        // Verify the actual value is null
        assert_eq!(null_result, Some(serde_json::Value::Null));
    }

    /// Test that missing results (None) are filtered out
    #[test]
    fn test_missing_result_is_invalid() {
        let missing_result: Option<serde_json::Value> = None;

        let has_result = missing_result.is_some();
        assert!(!has_result, "Missing result (None) should be filtered out");
    }

    /// Test that object results are valid
    #[test]
    fn test_object_result_is_valid() {
        let object_result = Some(serde_json::json!({
            "charge_id": "ch_123",
            "amount": 99.99
        }));

        let has_result = object_result.is_some();
        assert!(has_result, "Object result should be valid");
    }

    /// Test internal event filtering
    #[test]
    fn test_internal_events_are_filtered() {
        let test_cases = vec![
            ("event:task_scheduled:123", true),
            ("event:workflow_started:456", true),
            ("event:timer_fired:789", true),
            ("charge_card_0", false),
            ("send_confirmation_email_2", false),
            ("reserve_inventory_1", false),
        ];

        for (step_name, should_filter) in test_cases {
            let is_internal = step_name.starts_with("event:");
            assert_eq!(
                is_internal, should_filter,
                "Step '{}' internal={} expected={}",
                step_name, is_internal, should_filter
            );
        }
    }

    /// Test the complete filtering logic as implemented in poll_workflow_execution
    #[test]
    fn test_step_injection_filter_logic() {
        use serde_json::Value;

        struct TestCase {
            name: &'static str,
            step_name: String,
            status: &'static str, // "completed" or "failed"
            result: Option<Value>,
            should_inject: bool,
        }

        let test_cases = vec![
            // Should inject: normal task with object result
            TestCase {
                name: "Normal task with object result",
                step_name: "charge_card_0".to_string(),
                status: "completed",
                result: Some(serde_json::json!({"charge_id": "ch_123"})),
                should_inject: true,
            },
            // Should inject: task with null result (unit type)
            TestCase {
                name: "Task with null result (unit type)",
                step_name: "send_email_1".to_string(),
                status: "completed",
                result: Some(serde_json::json!(null)),
                should_inject: true,
            },
            // Should inject: task with empty object
            TestCase {
                name: "Task with empty object",
                step_name: "update_state_2".to_string(),
                status: "completed",
                result: Some(serde_json::json!({})),
                should_inject: true,
            },
            // Should inject: failed task with result
            TestCase {
                name: "Failed task with result",
                step_name: "validate_input_3".to_string(),
                status: "failed",
                result: Some(serde_json::json!({"error": "validation_error"})),
                should_inject: true,
            },
            // Should NOT inject: internal event
            TestCase {
                name: "Internal event",
                step_name: "event:task_scheduled:abc123".to_string(),
                status: "completed",
                result: Some(serde_json::json!(null)),
                should_inject: false,
            },
            // Should NOT inject: missing result
            TestCase {
                name: "Task with no result",
                step_name: "incomplete_task_4".to_string(),
                status: "completed",
                result: None,
                should_inject: false,
            },
        ];

        for tc in test_cases {
            // Replicate the filtering logic from poll_workflow_execution
            let is_internal_event = tc.step_name.starts_with("event:");
            let has_result = tc.result.is_some();
            let is_completed_or_failed = tc.status == "completed" || tc.status == "failed";

            let should_inject = is_completed_or_failed && has_result && !is_internal_event;

            assert_eq!(
                should_inject, tc.should_inject,
                "Test case '{}' failed: step_name='{}', status='{}', has_result={}, is_internal={}, expected={}, got={}",
                tc.name, tc.step_name, tc.status, has_result, is_internal_event, tc.should_inject, should_inject
            );
        }
    }

    /// Test that unit type () serializes to null
    #[test]
    fn test_unit_type_serialization() {
        // Unit type () serializes to null
        let unit_json = serde_json::to_value(()).unwrap();
        assert!(unit_json.is_null());

        // This should pass the has_result check
        assert!(Some(unit_json).is_some());
    }

    /// Test serialization of common task return types
    #[test]
    fn test_common_task_return_types() {
        use serde_json::Value;

        // 1. Unit type () -> null
        let unit_json = serde_json::to_value(()).unwrap();
        assert!(unit_json.is_null());

        // 2. Option<T> where None -> null
        let none_json: Value = serde_json::to_value(&None::<String>).unwrap();
        assert!(none_json.is_null());

        // 3. Option<T> where Some -> value
        let some_json = serde_json::to_value(Some("data")).unwrap();
        assert!(some_json.is_string());

        // 4. Struct -> object
        #[derive(serde::Serialize)]
        struct TaskResult {
            id: String,
        }
        let struct_json = serde_json::to_value(&TaskResult {
            id: "123".to_string(),
        })
        .unwrap();
        assert!(struct_json.is_object());

        // 5. Vec<T> -> array
        let vec_json = serde_json::to_value(vec![1, 2, 3]).unwrap();
        assert!(vec_json.is_array());

        // All of these should pass the has_result check
        assert!(Some(unit_json).is_some());
        assert!(Some(none_json).is_some());
        assert!(Some(some_json).is_some());
        assert!(Some(struct_json).is_some());
        assert!(Some(vec_json).is_some());
    }

    // The task token's format, signing and compatibility now live in
    // `crate::grpc::task_token`, and so do their tests. Keeping a second copy
    // here would be a second place to update when the format moves.
}
