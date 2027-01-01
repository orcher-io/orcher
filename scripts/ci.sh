#!/usr/bin/env bash
#
# The CI gate, and the only definition of it.
#
# .github/workflows/ci.yml runs this on a GitHub-hosted runner, and so can
# anyone on their own machine before pushing:
#
#   scripts/ci.sh               # everything CI runs
#   scripts/ci.sh check         # fmt, warning-free compile, library tests
#   scripts/ci.sh guards        # the database-backed guards only
#   scripts/ci.sh contract      # real workflows and the tenancy checks
#
# The commands live here rather than in the workflow so that "passes CI" and
# "passes locally" cannot drift apart: when hosted minutes run out, a run of
# this script is the same gate, not an approximation of it.
#
# The contract stage needs the sdk-rust repository beside this one, or at
# CONTRACT_SDK_RUST_DIR.
#
# Database: with CI_DATABASE_URL set, the guards use that database as-is (the
# workflow starts a throwaway Postgres on hosted runners). Otherwise a fresh
# database is created on the local server (CI_POSTGRES_ADMIN_URL, default the
# current user's localhost) and dropped when the script exits.

set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."

export SQLX_OFFLINE=true
export CARGO_TERM_COLOR="${CARGO_TERM_COLOR:-always}"
# One set of flags for every step, so the compile check, the unit tests and
# the guards share build artifacts instead of each rebuilding the workspace.
export RUSTFLAGS="${RUSTFLAGS:--D warnings}"

step() { printf '\n==> %s\n' "$*"; }

# Whether a cargo log holds a warning, coloured or not.
has_cargo_warnings() {
  sed $'s/\x1b\\[[0-9;]*m//g' "$1" | grep -q '^warning'
}

run_check() {
  step "format"
  cargo fmt --all --check
  # A statement that selects or returns * is refused by Postgres on every
  # connection that prepared it, once a migration adds a column to its table:
  # in a rolling upgrade, every claim the old build makes.
  step "SQL names its columns"
  bash scripts/check-sql-columns.sh
  # A transaction started by sending BEGIN as SQL is not counted by sqlx,
  # so nothing ends it when its caller goes away.
  step "SQL starts no transaction by itself"
  bash scripts/check-raw-begin.sh
  # An upgrade runs the new migrations under engines of the previous release,
  # and a rollback puts those engines back on the new schema without a
  # restore: so a migration added since that release may only expand it.
  step "migrations keep the previous release's schema"
  python3 scripts/check-migrations-expand.py
  # The release PR's own steps, tested here since a fault shows only on it.
  step "release scripts"
  python3 -m unittest discover -s .github/scripts -p 'test_*.py'
  step "compile (offline, all targets, deny warnings)"
  # RUSTFLAGS turns rustc's warnings into errors but not Cargo's own (an unused
  # dependency, a redundant manifest field), so those are refused here: every
  # later cargo call would repeat them, and nobody reads a warning printed fifty
  # times.
  local log
  log=$(mktemp)
  cargo check --workspace --all-targets --locked 2>&1 | tee "$log"
  if has_cargo_warnings "$log"; then
    rm -f "$log"
    echo "ci: cargo printed the warnings above; the build allows none" >&2
    return 1
  fi
  rm -f "$log"
  # Clippy's default lints, as errors. Named among them, the lints for a lock
  # held across an .await, which compile cleanly and hang a runtime thread
  # under load; clippy.toml adds DashMap's guards to them. Code inside macro
  # expansions (async_trait service methods among them) is outside clippy's
  # reach, which is why the engine's completion notifier keeps its map private
  # instead of trusting this alone.
  step "clippy (deny warnings)"
  cargo clippy --workspace --all-targets --locked -- -D warnings \
    -D clippy::await_holding_lock -D clippy::await_holding_refcell_ref \
    -D clippy::await_holding_invalid_type
  # Single-threaded: a handful of unit tests mutate process environment
  # variables and race under the default parallel runner.
  step "library unit tests"
  cargo test --workspace --lib --locked -- --test-threads=1
  # The examples in the documentation comments. They compile against the
  # code beside them, so one that has fallen behind fails here.
  step "documentation examples"
  cargo test --workspace --doc --locked
}

# The database-backed guards.
#
# Every database test runs here: every `#[ignore]`d test inside the crates,
# and every integration suite, its tests ignored or not. They stand behind
# fixes whose failure mode is silent (one tenant reaching another's data, a
# worker quietly going deaf, an event dropped on a race), which are exactly
# the tests nobody runs by accident.
#
# Add a suite here when you add one: `every_suite_is_a_guard` fails the run
# for a suite that is not listed. A test that never runs is a comment.
GUARDS=(
  "Library — every database test inside the crates|--lib -- --ignored --test-threads=1"
  "Schedules — an overlap policy sees the runs a schedule's last fires started, on any database, and skips, holds, replaces or caps by them|--test schedule_overlap -- --include-ignored --test-threads=1"
  "Batches — a batch never overwrites a run that already ended, even one ending mid-statement, and acts on one organisation's work|--test batch_status_skips_terminal -- --include-ignored --test-threads=1"
  "Children — a refused start fails the parent, a half-recorded start converges, a child holds its workflow id and one started under a held id is refused to its parent|--test child_start -- --include-ignored --test-threads=1"
  "Children — a child's outcome reaches its real parent once|--test child_lifecycle -- --include-ignored --test-threads=1"
  "Tenancy — an event by workflow id reaches only the caller's own workflow (delivery)|--test event_tenancy -- --include-ignored --test-threads=1"
  "Tenancy — a task queue's pollers are told only to the caller's own organization|--test describe_task_queue -- --include-ignored --test-threads=1"
  "Runs — describe, status, result, journal, logs, events, queries, updates, cancel, reset and terminate name the caller's own run (RPCs)|--test run_resolution -- --include-ignored --test-threads=1"
  "Runs — a reset replaces its run in one transaction or not at all, and a run is replaced by one reset|--test reset_atomicity -- --include-ignored --test-threads=1"
  "Sharding — a completion that reaches a non-owner commits on the owner|--test forwarded_completion_commits_on_owner -- --include-ignored --test-threads=1"
  "Sharding — a failed run is retried by the node that owns it|--test retry_left_to_owner -- --include-ignored --test-threads=1"
  "Tasks — a failure is recorded whole and once, and a cancellation at all|--test task_outcome -- --include-ignored --test-threads=1"
  "Tasks — a report is answered once, and only for the attempt still running|--test task_answers -- --include-ignored --test-threads=1"
  "Tasks — a cancellation stops queued work too: not started, ended with a failure the workflow replays, never retried, while cleanup runs|--test cancel_queued_tasks -- --include-ignored --test-threads=1"
  "Tasks — a cancelled task wakes its workflow and replays as a Cancelled failure, however it ended; a scheduled task can be cancelled|--test cancelled_task_steps -- --include-ignored --test-threads=1"
  "Completions — applied once, and only for the activation they answer; a wake-up for a waiting poll claims the run for it in one step|--test activation_fence -- --include-ignored --test-threads=1"
  "Claims — a worker renews the claim of an activation it is still running: the reclaimer, a wake-up and the lapsed-worker sweep leave it while renewals come, a stale or over-long activation is not renewed, and the claim runs out once they stop|--test activation_claim_renewal -- --include-ignored --test-threads=1"
  "Releases — a release check sends each run on another release once, unclaimed, as a verify activation to a worker of the checked release that asks; keeps each verdict once; judges a run that ended as ended; offers an unanswered lease again; and a newer check supersedes an older|--test release_check -- --include-ignored --test-threads=1"
  "Refusals — a run whose workers' code does not replay it shows as blocked, with where the code disagrees, how often in a row and by which worker and release; a late refusal is not recorded; a run that moves or ends is no longer blocked|--test activation_refusal -- --include-ignored --test-threads=1"
  "Completions — many at once finish on a small connection pool|--test completions_under_pool_pressure -- --include-ignored --test-threads=1"
  "Tasks — a scheduled task is dispatched once, even when its engine stopped first|--test undispatched_task -- --include-ignored --test-threads=1"
  "Cluster — a dead engine's outstanding claims are released by its survivors, once|--test dead_node_claims -- --include-ignored --test-threads=1"
  "Workers — a dead worker process's activation reaches another worker within seconds, its late completion is not applied, per organization|--test lapsed_worker_claims -- --include-ignored --test-threads=1"
  "Workers — a stopping worker hands back what it will not run and is given nothing new, on every replica; a worker keeping a run's journal is sent only its new entries, and the whole journal on any doubt|--test worker_lifecycle -- --include-ignored --test-threads=1"
  "Tenancy — a worker is handed only its own organization's workflows and tasks|--test claim_tenancy -- --include-ignored --test-threads=1"
  "Tenancy — actor state belongs to the organization that wrote it|--test actor_state_tenancy -- --include-ignored --test-threads=1"
  "Cluster — an actor worker registered on one engine is known to every engine; registrations belong to their organization|--test actor_handlers_across_engines -- --include-ignored --test-threads=1"
  "Cluster — an actor operation invoked on any engine is run by a worker polling any engine, one instance's operations and state writes are decided on its owner, and the result reaches the invoker|--test actor_operations_across_engines -- --include-ignored --test-threads=1"
  "Liveness — an eager task is not run twice, a lost wake-up is recovered, matching rows do not pile up|--test liveness_sweeps -- --include-ignored --test-threads=1"
  "Liveness — a task whose worker stopped answering is retried after the default heartbeat timeout, an old worker's long task is not|--test auto_heartbeat -- --include-ignored --test-threads=1"
  "Liveness — a workflow parked on an event keeps its claim, an event from another workflow wakes it, a replayed timer is scheduled once|--test parked_workflow_keeps_claim -- --include-ignored --test-threads=1"
  "Starts — a workflow id is started once while open, per organization, as its reuse policy allows|--test workflow_id_reuse -- --include-ignored --test-threads=1"
  "Dispatch — a new run wakes a waiting workflow poll, also one that reads only the databases marked with new runs|--test start_wakes_polls -- --include-ignored --test-threads=1"
  "Results — a client waiting on another engine than the one that ends its run is answered when it ends, not at its next look|--test results_heard_across_engines -- --include-ignored --test-threads=1"
  "Permits — a worker's permit goes back to the engine that handed its activation out, wherever it is completed|--test permits_returned_across_engines -- --include-ignored --test-threads=1"
  "Dispatch — a workflow poll waiting on an engine that cannot claim a ready run is relayed to the engine that owns it|--test polls_relayed_to_run_owner -- --include-ignored --test-threads=1"
  "Dispatch — a workflow poll that may not wait still claims what is ready|--test poll_without_waiting -- --include-ignored --test-threads=1"
  "Heartbeats — the heartbeats of several running tasks are found and recorded together|--test batched_heartbeats -- --include-ignored --test-threads=1"
  "Timeouts — a run timeout ends the run and is retried by a fresh run, the execution timeout bounds every run and is never retried, an unanswered activation is handed on after its task timeout|--test start_timeouts -- --include-ignored --test-threads=1"
  "Timeouts — the workflow timeout and cancel-deadline sweeps read open runs, not the history of ended ones|--test sweeps_read_open_runs -- --include-ignored --test-threads=1"
  "Events — an event one workflow sends another is replayed by the target once, on any shard|--test workflow_sent_event -- --include-ignored --test-threads=1"
  "Events — an event a client sends with a request id is delivered once per run, however often or concurrently the request is repeated, by SendEvent and by an event-with-start finding the workflow running; another request id, or none, is another event|--test event_delivery_once -- --include-ignored --test-threads=1"
  "Upgrades — a column added under a live pool breaks no claim and no journal read or write|--test additive_migration -- --include-ignored --test-threads=1"
  "Upgrades — migration runners that start together take turns, and each succeeds|--test concurrent_migrations -- --include-ignored --test-threads=1"
  "Upgrades — a migrated database, new or upgraded, holds none of the tables and functions of the features the engine never had or never used (alerts, notifications, plugins, integrations, a message queue, an event store)|--test dropped_tables -- --include-ignored --test-threads=1"
  "Failures — a run that fails with an error longer than a notification can carry is still recorded as failed|--test long_failure_error -- --include-ignored --test-threads=1"
  "Tenancy — an organization id is a key the engine never looks up: no engine table references the account tables, and a run or key is stored for an organization they do not hold|--test opaque_organizations -- --include-ignored --test-threads=1"
  "Payloads — a task result travels once, one over the limit fails what produced it, an activation too large for its worker fails the workflow rather than looping|--test payload_limits -- --include-ignored --test-threads=1"
  "Payloads — the gRPC server takes messages over 4 MiB and refuses a payload over the limit by name|--bin orchestrator the_grpc_server_takes_large_messages -- --test-threads=1"
  "Outages — while the database does not answer, calls are answered UNAVAILABLE at once; a database that refuses a new connection still answers|--bin orchestrator database_down -- --include-ignored --test-threads=1"
  "Tasks — a first attempt is handed out as attempt 1 and its first retry as 2, eagerly, from the outbox, a session's queue or a matching partition; maximum_attempts counts the first attempt and 0 is unlimited|--test task_attempt_numbering -- --include-ignored --test-threads=1"
  "Retries — a due retry is read from its own workflow's database, while another database is down too|--test retry_due -- --include-ignored --test-threads=1"
  "Actors — a call made with an idempotency key runs once: a repeat joins it while it runs and gets its answer after, a call that never reached a worker lets its key go, one lost with its engine is refused as unknown, a key reused for another payload is refused|--test actor_call_keys -- --include-ignored --test-threads=1"
  "Retries — the once-a-second sweep takes turns by organization, reads a bounded number of rows however long a backlog is, and reaches every organization over sweeps|--test retry_sweep_turns -- --include-ignored --test-threads=1"
  "Runs — a first run's activations are attempt 1, replayed or not, and its workflow-level retry's are attempt 2|--test workflow_attempt_numbering -- --include-ignored --test-threads=1"
  "Polls — a workflow or task poll names its run by the id it was started with, or by its execution id when it had none; workflow_id stays the engine's own|--test poll_client_workflow_id -- --include-ignored --test-threads=1"
  "Retries — maximum_attempts counts the first run (0 unlimited), a result waiter gets the final outcome not a failure about to be retried, a short backoff retries promptly|--test workflow_retry_semantics -- --include-ignored --test-threads=1"
  "Retries — a workflow failure raised as non-retryable is not retried, reported by command or call, and the retry scheduler agrees; any other failure is retried by the policy; an older worker's mark is not honoured|--test workflow_non_retryable_failure -- --include-ignored --test-threads=1"
  "Starts — a batch and an event-with-start store every setting a single start does, column for column; a batch takes each id under its reuse policy and each queue as its own; a child keeps its own time limits; describe reports the run's attempt and annotations; a delayed run is stored alike by every path, handed out by no claim before it is due, released when due, and its clocks start then; a repeated request id is answered with the run it made by single, batch and event-with-start, racing repeats make one run|--test start_paths -- --include-ignored --test-threads=1"
  "Logs — a run's log reads in write order, follows by id, and says the run started once across its activations|--test execution_log_order -- --include-ignored --test-threads=1"
  "Dispatch — a poll takes its own queue's oldest task, once, never held back by another queue's; a task handed out leaves nothing to claim until it is put back|--test claim_per_queue -- --include-ignored --test-threads=1"
  "Outbox — the processor claims the oldest ready rows, several of one workflow at once, never held back by a row another claimer holds or one in backoff|--test outbox_claim_oldest -- --include-ignored --test-threads=1"
  "Outbox — the processor reads a handful of rows per row it handles, whatever the backlog of its workflow; it never reads the backlog once per batch|--test outbox_backlog_reads -- --include-ignored --test-threads=1"
  "Outbox — the outbox is analyzed after a thousand changes however large it is, so its claims are planned for a burst within one autovacuum round|--test outbox_analysis -- --include-ignored --test-threads=1"
  "Retention — a run's journal is deleted only once the run has ended before the period, as a whole; a running, waiting or retrying run keeps its journal and a retrying run its row; a deleted run's step rows go with it|--test retention_keeps_open_journals -- --include-ignored --test-threads=1"
  "Timers — a cancelled timer's row is cancelled and a fire after a journaled cancel records nothing; a timer not cancelled is journaled as fired once|--test cancelled_timer -- --include-ignored --test-threads=1"
  "Timers — a failed fire is retried after a growing, capped backoff until it fires, never by a fire that lost its claim; a timer whose workflow is gone is done|--test timer_retry -- --include-ignored --test-threads=1"
  "Sharding — a node claims only outbox rows on the shards it owns, rows from before shards stay claimable, the sweep picks up a row no one owns, no scope claims everything, a database holding none of its shards is read only on a sweep|--test shard_filtered_claims -- --include-ignored --test-threads=1"
  "Cancellation — a cancel never overwrites a run that already ended, and still cancels a live one|--test cancel_does_not_overwrite_terminal -- --include-ignored --test-threads=1"
  "Cancellation — a workflow ending itself as cancelled keeps an ending the run already has, and a superseded owner cannot cancel|--test workflow_cancellation_keeps_an_ending -- --include-ignored --test-threads=1"
  "Cancellation — a workflow whose code has run is asked once and keeps running; one that never ran or has ended is not asked|--test workflow_cancellation_requests -- --include-ignored --test-threads=1"
  "Releases — a run binds to the release that first claims it and is never rebound; every claim path refuses another release and an undeclared worker|--test execution_version_binding -- --include-ignored --test-threads=1"
  "Releases — a queue's current release takes all new work, per organization; cleared, any worker may; a stalled run can be rebound, an ended one cannot|--test current_release_routing -- --include-ignored --test-threads=1"
  "Releases — a prefetched run is handed only to a poll of the release it was bound to|--test prefetch_by_release -- --include-ignored --test-threads=1"
  "Step ids — a run binds a step-id scheme and a history lineage at its first activation, goes only to workers supporting the scheme, and keeps both across a reset|--test step_id_binding -- --include-ignored --test-threads=1"
  "Sharding — a superseded owner's write is refused: it cannot complete, fail or move a run, and a lost shard refuses rather than falling back|--test write_fence_refuses_stale_owner -- --include-ignored --test-threads=1"
  "Sharding — a child starts on another database than its parent, and a log line or schedule fire for a run on another database is kept|--test cross_database_references -- --include-ignored --test-threads=1"
  "Sharding — a start under a workflow id reads only the databases the id can be on, and a run keeps its database when one is added: an id stays held when a database is added, runs open before the list grows are found after it (all engines stopped or one at a time), a grown list over older runs is refused, starts racing across a switch hold one run, engines with skewed clocks route alike, a start waits only for its id's databases, runs written before are read everywhere until checked, and many starts at once while a database is added all go through|--test workflow_id_databases -- --include-ignored --test-threads=1"
  "Sharding — a run is found on its own database by its execution id: each database scans only for its own runs, a poll for held runs reads only their databases, a claim of a run already taken reads only its database, and a run whose execution id is not its routing id is still found|--test runs_found_on_their_own_database -- --include-ignored --test-threads=1"
  "Sharding — a waiting poll reads only the databases with new runs: polls with nothing marked read no database, a run made ready is claimed by reading its database alone, and a run another engine makes ready wakes the polls that claim it|--test polls_read_databases_with_new_runs -- --include-ignored --test-threads=1"
  "Sharding — each database's outbox processor claims only when its database has new rows: a run made on one database is claimed by reading that database, and the others read nothing after their first look|--test outbox_claims_read_marked_databases -- --include-ignored --test-threads=1"
  "Sharding — a task is found on its own database by its token: each database scans only for its own tasks, alone or in a batch, and a task whose token names another database is still found|--test tasks_found_on_their_own_database -- --include-ignored --test-threads=1"
  "Coordinator — a run's state is rebuilt from its row and journal and served from the cache, an update on one engine invalidates the others' cache, timers are scheduled and cancelled once, dispatches reach the outbox|--test coordination_integration -- --include-ignored --test-threads=1"
  "Fairness — a namespace's starts are spread at its start rate, held over its open-run cap and released oldest first, or refused with a time to retry|--test admission_quotas -- --include-ignored --test-threads=1"
  "Fairness — the gate reads a namespace's caps and blocks a key at its cap until its work finishes|--test fairness_gate -- --include-ignored --test-threads=1"
  "Namespaces — an update merges settings key by key, also when updates race; a setting the engine reads must hold a value it takes; data still replaces the lot|--test namespace_settings_merge -- --include-ignored --test-threads=1"
  "Fairness — every claim asks the gate, a blocked key's work waits, every handout is counted under its key|--test fairness_claims -- --include-ignored --test-threads=1"
  "Fairness — claims take turns between the keys of a queue with a backlog, in proportion to their weights|--test fair_turn_claims -- --include-ignored --test-threads=1"
  "Fairness — a worker serving every organization takes actor operations in turns between them, and the oldest-first claim still serves the oldest|--test actor_fair_turns -- --include-ignored --test-threads=1"
  "Dispatch — priority holds on every handout path, and the starvation guard serves the oldest tier|--test dispatch_priority -- --include-ignored --test-threads=1"
  "Actors — a state write is taken only from the exclusive operation a worker took last on its instance; an operation whose engine or worker is gone is reported lost|--test actor_key_holders -- --include-ignored --test-threads=1"
  "Dispatch — a run is ready from its last release, or the wake-up deferred to its activation, otherwise from when it came due or was submitted; every release of a run's claim says so|--test run_ready_since -- --include-ignored --test-threads=1"
  "Dispatch — a poll for the runs its worker holds takes only those|--test held_runs_poll -- --include-ignored --test-threads=1"
  "Dispatch — a run woken by its task goes straight to a poll waiting for it, and with none waiting is left to the scan of its database|--test woken_runs_go_to_waiting_polls -- --include-ignored --test-threads=1"
  "Dispatch — a completion's ScheduleTask commands are applied in one go|--test schedule_task_runs -- --include-ignored --test-threads=1"
  "Sharding — a task waits on its workflow's database, and claims, acks and sweeps reach every database|--test matching_on_shards -- --include-ignored --test-threads=1"
  "Logs — a completed task's log row is written after its completion is acknowledged, and restored if that write is lost|--test completed_task_rows -- --include-ignored --test-threads=1"
  "Logs — completed steps' rows are written together, the last row of a step kept|--test step_log_batches -- --include-ignored --test-threads=1"
  "Logs — the execution log stores and reads a run's steps|--test execution_log_storage_tests -- --include-ignored --test-threads=1"
  "Logs — the execution log repository records and lists a run's steps|--test execution_log_integration_tests -- --include-ignored --test-threads=1"
  "Journal — journal appends emit their events|--test journal_event_emission_tests -- --include-ignored --test-threads=1"
  "Journal — a step's lookups read one entry, however long the journal|--test long_journals_read_one_entry -- --include-ignored --test-threads=1"
  "Journal — the once-only checks read one workflow's rows, however large the table|--test once_checks_read_their_workflow -- --include-ignored --test-threads=1"
  "Journal — a patch marker is journaled once, in its place, and labels the run|--test patch_markers -- --include-ignored --test-threads=1"
  "Tasks — a task's result reaches its workflow with the numbers it returned|--test float_roundtrip -- --include-ignored --test-threads=1"
  "Tasks — a task looked up by key is found through that key, whatever the statistics say|--test open_task_lookup -- --include-ignored --test-threads=1"
  "Tasks — a task moves through its lifecycle with its execution recorded|--test task_execution_lifecycle_integration -- --include-ignored --test-threads=1"
  "Tasks — a scheduled task is orchestrated from command to completion|--test task_execution_e2e_orchestration -- --include-ignored --test-threads=1"
  "Runs — a run's streams take appends once each and are read from an offset while the run goes on|--test run_streams -- --include-ignored --test-threads=1"
  "Runs — a durable closure is recorded and resumed|--test durable_closure_e2e_tests -- --include-ignored --test-threads=1"
  "Runs — a workflow is notified to continue when its work completes|--test workflow_continuation_tests -- --include-ignored --test-threads=1"
  "Queues — the task queue view reads who polls a queue and what waits on it|--test task_queue_view -- --include-ignored --test-threads=1"
  "Actors — an exclusive operation appends to its instance's streams, read from an offset across operations|--test actor_streams -- --include-ignored --test-threads=1"
  "Listing — ListWorkflows reads every filter and pages in the order asked, and describe reports how a run was started|--test list_workflows_filters -- --include-ignored --test-threads=1"
  "Sharding — an engine claims runs only from the shards it owns, by the single and the batch claim|--test owner_shard_claims -- --include-ignored --test-threads=1"
  "Payloads — a payload too large to travel inline is stored in chunks and fetched back within its namespace, and kept while referenced|--test payload_storage -- --include-ignored --test-threads=1"
  "Payloads — the server finds and unwraps payload envelopes|--test payload_envelope_integration_tests -- --include-ignored --test-threads=1"
  "Rate limits — a task claim passes over the tasks of a key the gate holds back, and reports what each costs|--test rate_limit_claims -- --include-ignored --test-threads=1"
  "Rate limits — the gate reads a namespace's limits, what runs and what a provider paused, and holds a key back for any of them|--test rate_limits -- --include-ignored --test-threads=1"
  "Releases — a run bound to an older release moves to the current one at its next activation|--test run_migration -- --include-ignored --test-threads=1"
  "Sessions — the tasks a cancellation stops are read for many attempts in one statement|--test stopped_tasks_batch -- --include-ignored --test-threads=1"
  "Sessions — the tasks a worker process was handed before its session opened are read for it to hand back|--test tasks_started_by_instance -- --include-ignored --test-threads=1"
  "Sessions — the activations a resuming worker does not hold are handed out again, and only those|--test activations_unheld_by_instance -- --include-ignored --test-threads=1"
  "Sessions — a resuming worker session is told whether its process's claims outlived the session|--test worker_session_resume -- --include-ignored --test-threads=1"
  "Sharding — engines sharing a database split its sweeps by shard|--test sweeps_by_shard -- --include-ignored --test-threads=1"
  "Tasks — a header a workflow sets on a task reaches its worker|--test task_headers -- --include-ignored --test-threads=1"
  "Tasks — a retry policy is evaluated and a retry scheduled as it says|--test task_retry_policy_tests -- --include-ignored --test-threads=1"
  "Tasks — a task's result reaches its workflow with the numbers it returned|--test float_roundtrip -- --include-ignored --test-threads=1"
  "Answers — a worker's answer to a query or update reaches only the run it was asked of, from a caller acting for it|--test workflow_answers -- --include-ignored --test-threads=1"
  "Run checks — a worker learns only which of its runs are no longer open, never of another organization's or namespace's|--test check_runs -- --include-ignored --test-threads=1"
  "Metrics — storage operations are counted|--test metrics_storage_test -- --include-ignored --test-threads=1"
)

CREATED_DB=""
drop_created_database() {
  [ -n "$CREATED_DB" ] || return 0
  for db in "$CREATED_DB" "${CREATED_DB}_fence_data" "${CREATED_DB}_undispatched_shard" \
    "${CREATED_DB}_misrouted_shard" "${CREATED_DB}_deadclaims_shard" "${CREATED_DB}_behind_shard" \
    "${CREATED_DB}_heartbeat_shard" "${CREATED_DB}_sentevent_shard" "${CREATED_DB}_lapsed_shard" \
    "${CREATED_DB}_crossref_shard" "${CREATED_DB}_overlap_shard" "${CREATED_DB}_matching_shard"; do
    psql "$ADMIN_URL" -qtAc "DROP DATABASE IF EXISTS \"$db\" WITH (FORCE)" >/dev/null 2>&1 || true
  done
}

ensure_database() {
  [ -z "${DB_URL:-}" ] || return 0
  if [ -n "${CI_DATABASE_URL:-}" ]; then
    DB_URL="$CI_DATABASE_URL"
  else
    ADMIN_URL="${CI_POSTGRES_ADMIN_URL:-postgresql://$(whoami)@localhost:5432/postgres}"
    CREATED_DB="orcher_ci_${GITHUB_RUN_ID:-local}_${GITHUB_RUN_ATTEMPT:-$$}"
    trap drop_created_database EXIT
    drop_created_database
    step "fresh database $CREATED_DB"
    psql "$ADMIN_URL" -qtAc "CREATE DATABASE \"$CREATED_DB\"" >/dev/null
    DB_URL="${ADMIN_URL%/*}/$CREATED_DB"
  fi
  export DATABASE_URL="$DB_URL" TEST_DATABASE_URL="$DB_URL"

  step "create the schema"
  cargo run --locked -p orcher-storage --bin orcher-migrate -- run
}

# Fail for an integration suite that no guard runs.
every_suite_is_a_guard() {
  local missing=0 suite
  for file in crates/*/tests/*.rs services/*/tests/*.rs; do
    [ -e "$file" ] || continue
    suite=$(basename "$file" .rs)
    # grep -q would stop reading early and fail printf with a broken pipe.
    if ! printf '%s\n' "${GUARDS[@]}" | grep -- "--test $suite " >/dev/null; then
      echo "not a guard: $file" >&2
      missing=1
    fi
  done
  return "$missing"
}

run_guards() {
  step "every integration suite is a guard"
  every_suite_is_a_guard
  ensure_database

  # --workspace on every guard, as on the unit tests: selecting one package
  # with -p changes which features cargo unifies, so each guard used to
  # recompile shared crates — minutes per guard. Each guard's --lib/--test
  # target and name filter still select exactly the tests they did.
  local failed=0
  for guard in "${GUARDS[@]}"; do
    step "${guard%%|*}"
    # shellcheck disable=SC2086 # the argument list is split on purpose
    cargo test --locked --workspace ${guard#*|} </dev/null || failed=1
  done
  return "$failed"
}

# Real workflows against a real engine, then the tenancy checks against one
# in api-key mode — see scripts/contract-suite.sh. The only check here that
# a change still lets the engine orchestrate anything.
run_contract() {
  ensure_database
  step "contract suite and tenancy checks"
  VERIFY_DATABASE_URL="$DB_URL" bash scripts/contract-suite.sh
}

# A rolling upgrade from the previous release to this build, and a rollback
# to it, under load — see scripts/upgrade-test.sh. The previous release's
# binaries come from its published image, unless UPGRADE_OLD_BIN names them.
run_upgrade() {
  ensure_database
  local sdk_rust="${CONTRACT_SDK_RUST_DIR:-$PWD/../sdk-rust}"
  step "build the engine and the stress harness"
  cargo build --locked -q --bin orchestrator --bin orcher-migrate
  cargo build --locked -q -p orcher-server --example cron_start
  cargo build -q --manifest-path "$sdk_rust/Cargo.toml" -p orcher-contract --bin stress
  if [ -z "${UPGRADE_OLD_BIN:-}" ]; then
    # The newest release whose image is published: a release's image follows
    # its tag by a few minutes.
    local version image="" container
    # Releases before it fail with more than one engine whatever this build
    # does (worker permits and relayed polls across engines), so there is
    # nothing to upgrade from until it is out.
    local min_release="${UPGRADE_MIN_RELEASE:-0.7.18}" newest
    newest=$(git ls-remote --tags --refs origin 'v*' | sed 's#.*refs/tags/v##' | sort -V | tail -n 1)
    if [ "$(printf '%s\n%s\n' "$min_release" "$newest" | sort -V | head -n 1)" != "$min_release" ]; then
      echo "upgrade: skipped until $min_release is released (newest: $newest)"
      return 0
    fi
    for version in $(git ls-remote --tags --refs origin 'v*' | sed 's#.*refs/tags/v##' \
      | sort -V -r | head -n 3); do
      if docker pull -q "ghcr.io/orcher-io/orcher:$version" >/dev/null 2>&1; then
        image="ghcr.io/orcher-io/orcher:$version"
        break
      fi
    done
    [ -n "$image" ] || { echo "no published engine image among the last three releases" >&2; return 1; }
    UPGRADE_OLD_BIN="$(mktemp -d)"
    container=$(docker create "$image")
    docker cp "$container:/usr/local/bin/orchestrator" "$UPGRADE_OLD_BIN/"
    docker cp "$container:/usr/local/bin/orcher-migrate" "$UPGRADE_OLD_BIN/"
    docker rm "$container" >/dev/null
  fi
  step "rolling upgrade and rollback under load"
  UPGRADE_OLD_BIN="$UPGRADE_OLD_BIN" \
  UPGRADE_STRESS_BIN="$(cd "$sdk_rust" && cargo metadata --format-version 1 --no-deps \
    | python3 -c 'import json,sys; print(json.load(sys.stdin)["target_directory"])')/debug/stress" \
  UPGRADE_DATABASE_URL="${DB_URL%/*}/orcher_upgrade" \
    bash scripts/upgrade-test.sh
}

case "${1:-all}" in
  check) run_check ;;
  guards) run_guards ;;
  contract) run_contract ;;
  upgrade) run_upgrade ;;
  # One stage after another, not `run_check && run_guards && ...`: bash
  # ignores `set -e` inside a function called from an && list, so a failing
  # step there, rustfmt or clippy among them, would not stop the run.
  all)
    run_check
    run_guards
    run_contract
    run_upgrade
    ;;
  *)
    echo "usage: scripts/ci.sh [all|check|guards|contract|upgrade]" >&2
    exit 2
    ;;
esac
