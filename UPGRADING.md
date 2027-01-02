# Upgrading

What changes for an existing deployment or client when you move to a release,
beyond the bug fixes listed in [CHANGELOG.md](CHANGELOG.md). Read the section
for every release between the one you run and the one you are moving to.

A change adds its note as a file of its own in [`upgrading.d/`](upgrading.d/),
which says how. The release pull request moves those notes here, under its
version.

## 0.9.0

- A worker session that serves actor operations now counts as a sighting of
  its worker process for as long as it is open, as a poll does. Before, a
  process serving only actors was never recorded as seen, so it was marked
  released a lapse after it connected and could not resume its session
  after a short disconnect.
- With several engines (actor operations in the database), each engine now
  records which actor workers poll over a connection open to it (migration
  V142, tables `actor_taker_connections` and `actor_connection_recorders`),
  and writes them all again every two seconds. When a polling actor
  worker's connections to an engine close, that engine fails the
  operations it took for the worker before then once the worker has been
  disconnected for its heartbeat interval and 3 seconds more (13 seconds by
  default) without a heartbeat, unless another live engine records a
  connection from it. Before, it waited until the worker had been silent
  for 25 seconds, and the callers of a killed worker's operations waited up
  to about a minute. While any live engine does not record connections (one
  from before V142), every engine waits the 25 seconds, as before. One
  engine alone, with the operations in memory, is unchanged.
- An actor worker may now name how often it heartbeats when it registers
  (`RegisterHandlersRequest.heartbeat_interval`, protos 0.44). A named
  interval is kept within 1 to 60 seconds. A worker whose connections to
  the engine closed is taken for gone once it has been silent for two of
  its intervals and 5 seconds more: 25 seconds for the default 10, as
  before, 7 seconds for a worker heartbeating every second. The other waits
  on its heartbeats (still healthy, gone with its connections open,
  forgotten) grow with an interval longer than 10 seconds and never get
  shorter than before. Workers that name none are counted as before.
  Migration V136 adds the column that keeps the interval; while engines from
  before it still run, those count every worker as before.
- An actor worker that serves every organization now takes operations in turns between the organizations that have some waiting, so one organization's backlog no longer goes ahead of all the others. One claim in ten still takes the oldest operation, whatever its organization. Workers that serve one organization are unchanged. Migration V137 adds an index on `actor_ready_operations`. It is quick to build, because the table holds only operations waiting for a worker.
- **A clustered engine needs an id of its own.** With
  `ORCHER_CLUSTER_ENABLED=true`, an engine that has no `ORCHER_NODE_ID`, no
  advertise address (`ORCHER_ADVERTISE_ADDR` or `cluster.advertise_address`)
  and a wildcard or loopback gRPC bind address (such as `0.0.0.0:50051` or
  the default `127.0.0.1:50051`) now refuses to start, and says which
  setting to give. Before, such an engine took its bind address as its id,
  which is the same on every engine, so engines took each other's shards and
  claims. Set `ORCHER_NODE_ID` to a name unique to each engine, as the Helm
  chart and the Kubernetes manifests already do. An engine bound to a
  specific address keeps that address as its id. One with only an advertise
  address now takes that address as its id, where before it took the bind
  address.
- A config file that cannot be read is now reported by line, column and
  setting, with what was expected, but without the text of the line or its
  value, which can hold a password.
- A call that fails on its connection to a database is now answered UNAVAILABLE, which means the call may be tried again, also in the second before the engine's health check finds that database down. It used to be answered INTERNAL until then. Such a call may already have taken effect, so give a start its own workflow ID before retrying it.
- When more task retries kept by an engine are due than it hands out at once, they now go in turns: organizations take turns, then the queues of each organization. In a queue, a task whose last attempt was handed out less than a second ago waits until the retries that waited for their backoff have gone. So tasks that retry with no interval slow down only each other, and only when the engine is busy with retries: each of them is held back for at most about a second. When an engine keeps as many retries as it can (10,000), it makes room for a new one by letting go of the latest retry of the organization that keeps the most; a retry let go is still handed out by the once-a-second sweep.
- A workflow completion whose data holds a NUL character (`\u0000`) where
  the engine keeps it as text or JSON now fails the run once, for good,
  with failure type `PayloadNotStorable` and a message that names the
  field: an id or name (of a task, timer, child workflow, step, patch,
  query, rate-limit or fairness key, or a task header), a JSON result or
  input, a task's input, or a step result. A task result that holds one
  fails the task the same way, and `CompleteTaskExecution` answers
  `INVALID_ARGUMENT`. The data is never changed to fit. Event payloads,
  header values and query arguments are kept as bytes, and are applied
  as before. A NUL character in failure messages, stack traces, labels and
  identities is stored as U+FFFD.
- **Priority now orders work within an organization, and no longer across organizations.** When workers that serve every organization have runs, tasks or actor operations from several organizations waiting, the organizations take turns, and a higher priority no longer puts one organization's work ahead of another's. The same holds for fairness weights. Within each organization, its higher-priority work still goes first, and its fairness keys still share its turns by their weights. Installs with one organization, and workers that serve one organization, see no difference. One claim in ten still takes the oldest work, whatever its organization or priority. Migration V138 adds two indexes, on `workflow_executions` and `matching_partitions`, built without blocking writes.
- A task retry is now handed to a worker when its backoff ends. It used to wait for the next once-a-second sweep, so retries came up to a second late: with a 1 s interval and a coefficient of 1, attempts were about 2 s apart.
- A retry policy with no interval, or a very short one, used to be held to about one attempt a second by that sweep. It now retries as fast as it asks, so give such tasks an interval or a limit on attempts.
- Migration V139 builds an index on scheduled task retries, by organization and due time, without blocking writes. The once-a-second retry sweep now takes turns between organizations and reads at most its budget of each one's retries.
- When a worker's stream session ends because its key was revoked or expired, and the worker has no other connection or poll open on that engine, the tasks and workflow steps it held are now handed to other workers after the disconnect grace (`disconnect_grace_ms`, 2 s by default). They used to wait for the worker to be judged gone (15 s by default) or for their own timeouts. A worker that reconnects with a valid key within the grace keeps its work.
- When a worker session's stream is dropped, rather than ended by the
  worker, the engine or a revoked key, its actor handler registration is
  now kept for the disconnect grace (2 seconds by default), as what its
  process holds already is, and ended after it. Before, it was ended at
  once, so until the worker was back calls to its actors found no handler,
  and the operations it was running could be taken for lost. A worker that
  comes back registers again as before; ending the old registration after
  the grace leaves the new one alone.
- **A task's start-to-close timeout now ends the attempt when it runs out,
  not up to 10 seconds later.** The engine used to find a task past its
  start-to-close timeout only at the timeout watcher's next check (every
  5 seconds by default) and after a 5-second grace, so an attempt that
  finished a few seconds after its timeout often still counted. Now an
  attempt started by an engine of this release is timed out within moments
  of its timeout and, under its retry policy, run again. Give each task a
  start-to-close timeout with room above its longest expected run. Heartbeat
  timeouts keep the grace.
- **An update asked again under its id is answered as the first time.** A
  client that names its update's id (`update_id`) and asks again under it
  now gets the answer the run journaled for that id, even once the run has
  ended, instead of the update running again. One that a worker has been
  sent and has not answered yet waits for that answer. A run continued as
  new still answers the updates its earlier run answered, for 10 minutes
  after it continued. Only an id the run does not know runs as a new
  update. Migration V135 adds the index that finds an answer by its id,
  built without blocking writes to the journal; run `orcher-migrate` first.
  Engines of the release before this one run such an update again, so
  during a rolling upgrade a repeat answered by an older engine can still
  run twice.
- Each engine now records which worker processes have a connection open to
  it (migration V140, table `worker_connections`), and removes the record
  when the last one closes. It writes them all again on every refresh. When
  a worker's connections to one engine close, that engine releases what the
  worker held only if no other running engine records a connection from it.
  Before, it went by when other engines had last written that they saw the
  worker, which they do only every refresh, so a worker still connected to
  another engine, as when a load balancer recycles one of its connections,
  could have its work released and run again. An engine counts as running
  while its heartbeat in `cluster_members` is no older than the heartbeat
  timeout. An engine clears its own records when it starts, and removes
  those of engines without a heartbeat for 10 minutes. Engines from before
  V140 ignore the table; while they still run beside newer ones, a worker's
  connections to them are not recorded and it is judged by sightings alone,
  as before.
- **Worker sessions: credential checks and limits.** On engines that serve
  worker sessions (`ORCHER_WORKER_SESSIONS_ENABLED`), an open session checks
  its credential every 30 seconds, and at the credential's expiry. A
  credential that is revoked or has expired ends the session with
  `UNAUTHENTICATED`. One whose organization, namespace, task queues or scopes
  changed ends it with `PERMISSION_DENIED`. The worker then opens it again, as
  after any other ended session. With a refused credential it gets no work, by
  session or by polling, until it has a valid one. A check the engine can't
  make, for example while the key store is down, keeps the session open until
  the credential's expiry, if it has one. A session takes work from at most
  256 task queues, with names of at most 1,024 bytes. It keeps at most 100,000
  runs a worker says it holds, and reads no more of a worker's messages while
  it is answering 1,024 of them or holds 128 MiB of them. A worker that serves
  more than 256 task queues polls instead; other workers built with Orcher's
  SDKs need no change.
- **The worker stream is served by default.** Engines now answer `WorkerSession.Open`, so SDKs that prefer the stream use it without any engine setting. Polling is served as before, and workers that poll keep working unchanged. To keep the stream off, set `ORCHER_WORKER_SESSIONS_ENABLED=false`, `enabled = false` under `[worker_sessions]`, or `engine.workerSessions: false` in the Helm chart. Workers that ask for the stream then poll instead. A worker that was answered UNIMPLEMENTED, such as by an older engine during a rolling upgrade, polls and asks for the stream again later (the SDKs ask every 5 minutes), so nothing needs restarting.
- **A proxy or load balancer in front of the engine must let the worker stream stay open.** The stream is one long-lived gRPC call per worker process. A proxy with a maximum stream duration or a short idle timeout cuts it, and workers then reconnect or poll. Raise those limits for `orcher.v1.WorkerSession`, or set `engine.workerSessions: false` until you can.
- **A workflow start that names no id reuse policy now starts each workflow id only once.** An unset `workflow_id_reuse_policy` (`WORKFLOW_ID_REUSE_POLICY_UNSPECIFIED`) now means `REJECT_DUPLICATE`; before, it meant `ALLOW_DUPLICATE`. Starting an id that an earlier run carried, however that run closed, is refused with `ALREADY_EXISTS`, and the answer names the earlier run in its `x-orcher-workflow-id` and `x-orcher-execution-id` metadata, so a caller can go on with it. To allow a rerun, set the policy: `ALLOW_DUPLICATE_FAILED_ONLY` starts again only after a run that did not complete, and `ALLOW_DUPLICATE` after any closed run. The REST start (`POST /api/v1/workflows/execute`) takes the same choice as `workflowIdReusePolicy`.
  - Callers that start the same id again on purpose, for example a nightly job with a fixed id, must now set `ALLOW_DUPLICATE`.
  - An event sent with a start still starts a new run when the id's last run has closed.
  - Schedules, child workflows, retries, resets and fresh restarts are not affected.
  - An id is remembered while its run is kept: once retention removes the run, the id can start again.
  - Java SDK 0.2.0 and older send `ALLOW_DUPLICATE` themselves, so their starts still rerun a closed id unless the program sets another policy.

## 0.8.1

- **Runs held for a saved completion no longer slow every claim.** A run
  whose completion was saved and not yet applied whole (V132) is not
  handed out, and every claim used to filter such runs out of its
  candidates: with many held, as while a database is down, each claim
  slowed with their number (12 ms at 20,000 held, and far more past what
  fits in memory). Migration V134 keeps a held run out of the candidates
  instead: released while held, it keeps its claim time with no claimant,
  so no claim reads it, and it holds no worker's place and counts in no
  work in flight. It is a candidate again once its completion is applied
  or forgotten. This is kept in the database, so engines of 0.8.0 and this
  release agree on it during a rolling upgrade, and a rollback to 0.8.0
  keeps working with it. Run `orcher-migrate` first.
- **Queries and updates move off a stopping engine.** In a cluster, a query or update waiting on an engine that is shutting down now moves to the run's new owner instead of waiting out its timeout. It is answered UNAVAILABLE only when no other engine can take it, or just before the drain deadline. That refusal carries the response header `x-orcher-retry: not-delivered`, which means no worker received the question, so it is safe to ask again. SDKs on sdk-core 0.30.1 or later retry only on that header. A client of your own that retries UNAVAILABLE should do the same for updates, because any other UNAVAILABLE may come after a worker ran the update.
- **An engine now starts while a shard database does not answer.** It used to exit after about 30 seconds. If engines have run with the same list of databases before, it takes the missing database's identity from that recorded list, reports ready, and serves the runs on the databases that answer, while runs on the missing one wait as they do during an outage. If an alert or a restart policy relied on the engine exiting, alert on the engine's "database does not answer" warning instead. An engine whose list has not been used before still refuses to start until every database answers.

## 0.8.0

- Events one workflow sends another arrive in the order they were sent. A
  send whose delivery failed used to be retried after a backoff while a
  later send from the same run to the same workflow went through at once.
  Now a send waits while an earlier one from the same run to the same
  target is owed, so a send that keeps failing holds back every later send
  from that run to that target until it is delivered. Migration V131
  numbers the sends owed in `event_sends`;
  run `orcher-migrate` first. Engines from before this version deliver as
  before, so the order holds once every engine runs this one.
- **Tasks without a retry policy retry like the SDKs' default.** A task
  that came with no policy (Python and TypeScript send none unless asked)
  never retried a failure of type `ValidationError`,
  `AuthenticationError`, `AuthorizationError` or `BadRequestError`, and
  backed off up to an hour. Rust, Go and Java always send a policy, so the
  same failure was retried from them. Such a task now gets the SDKs' own
  default: 3 attempts, 1 second doubling up to 1 minute, every error type
  retried. To keep an error type from being retried, list it in the task's
  `non_retryable_errors`.
- **A task's first retry waits the initial interval.** Every task, with a
  policy or without, waited twice its initial interval before the first
  retry and doubled from there (2 and 4 seconds for a 1-second interval).
  It now waits the initial interval, as a workflow's retry does and as the
  SDKs document it: 1, then 2 seconds.
- A query or update asked right after an update was answered waits, if it
  must, for an activation whose history has that update. Before, it could
  run without it. Migration V130 adds a small index for this (built
  without blocking writes); run `orcher-migrate` first. An engine without
  it still works, but each query and update reads its run's whole journal.

- **Shard databases: a long outage no longer stalls the others.** A run on a
  healthy database whose completion needs the one that does not answer (to
  start a child there, for example) was handed out again at once each time
  it failed. Over minutes, enough such runs kept workers busy that runs on
  the healthy databases stopped too. Such a run now keeps its claim for
  10 seconds, so its worker's retry goes through once the database answers,
  and it is handed out again after that otherwise. The stuck-task clean-up
  and next-timer passes skip a database that does not answer, and claims
  that fail in the second it is found down are counted in the periodic
  warning rather than logged one by one.
- **Shard databases: starts while a database is added.** While engines run
  with different lists, a start under a workflow id holds the id with a
  connection of the primary and writes its run with another. A burst of
  starts could each hold one and wait for another until the pool's acquire
  timeout. At most a quarter of the primary's pool now holds ids at once.
  On 0.7.23, add a database at a quiet time.
- **Shard databases: no runs wait while engines get a new list.** Engines
  split the shards among themselves by the number of databases in their
  own list. While some ran with the old list and some with the new one,
  they split them differently: some runs had no engine to hand them out,
  and engines refused each other's relayed completions, until the last
  engine was restarted with the new list. Engines now split the shards by
  the list new runs are made under, which they all agree on. On 0.7.23,
  restart every engine with the new list without a long break.
- A worker killed while it runs an exclusive actor operation frees the
  operation's key within about 25 seconds, instead of once its heartbeats
  have stopped (about a minute): the engine its polls reached sees its
  connections close, and once `ORCHER_WORKER_DISCONNECT_GRACE_MS` (2
  seconds by default; 0 turns this off) has passed and the worker has not
  heartbeated for 25 seconds either, the operations it took are failed
  with "call again". A live worker whose connection closed and that went
  on through another engine heartbeats there within that time, even when
  one heartbeat is lost, and is left alone. That assumes the SDKs' default
  heartbeat interval of 10 seconds: if your workers heartbeat less often
  (Rust `heartbeat_interval`, TypeScript `heartbeatIntervalMs`), set
  `ORCHER_WORKER_DISCONNECT_GRACE_MS=0`. This needs the worker's own connection
  to reach the engine: behind a proxy or load balancer that pools
  connections to the engines (Envoy, nginx, most Kubernetes ingresses), the
  engine sees the proxy's connection, which stays open when a worker dies,
  and the key is freed once the worker's heartbeats stop, as before.
  Migration V129 adds two columns to
  `actor_operation_takers` and the table `actor_draining_registrations`;
  run `orcher-migrate` first. Engines from before this version keep using
  heartbeats alone.
- A worker that stops gracefully finishes the actor operations it is
  running. Before, once it ended its registration (the first step of a
  graceful stop), the operations it still ran were failed as lost a few
  seconds later and the key's next operation started on another worker
  beside them. The ended registration is now kept while the worker
  heartbeats, and its operations are failed only once those heartbeats
  stop. A worker session that ends without a graceful stop still frees its
  keys at once.
- **Settings the engine could not use now stop it from starting.** Before,
  an engine started with them and kept its defaults without a word.
  - A config file key the engine has no setting for (a typo such as
    `grpc_adr`, or a section such as `[tuning]`) is refused, named in the
    error. Check your file against `config.example.toml` before you upgrade.
  - The `[orchestrator]` and `[health]` sections were never read. A file
    with them still loads, with a warning that names them; delete them.
  - A number or on/off environment setting that cannot be read, such as
    `ORCHER_PG_MAX_CONNECTIONS=many` or `ORCHER_CLUSTER_ENABLED=enabled`, is
    refused, with the setting and what it takes. Every on/off setting now
    takes `1`, `true`, `on` or `yes`, and `0`, `false`, `off` or `no`, in
    any case. Before, some read only `true` and `1`, so
    `ORCHER_CLUSTER_ENABLED=yes` started a single engine; it now starts a
    clustered one.
- **`[logging]` in the config file works.** `level` and `format` were
  ignored. `format` takes `compact`, `json`, `pretty` or `bunyan`; a file
  with another value (the shipped `development.toml` had `text`) stops the
  start unless `--log-format` or `LOG_FORMAT` sets one. The command line
  (`--log-level`, `--log-format`) and the environment (`LOG_LEVEL`,
  `LOG_FORMAT`) still win over the file.
- **The `--coordination-mode` flag is removed.** It only logged its value.
  An engine started with it refuses the unknown flag: drop it. The
  `COORDINATION_MODE` environment variable is ignored with a warning.
- **Actor operations are limited per organization.** Each organization may
  have at most 10,000 actor operations, of 256 MiB in all, waiting or running
  on one engine. Set the limits with `ORCHER_ACTOR_MAX_OPERATIONS` and
  `ORCHER_ACTOR_MAX_OPERATION_BYTES` (a whole number above 0; any other
  value refuses to start). A call past either limit is refused
  with `RESOURCE_EXHAUSTED` and a `retry-after` of 1 second; an engine that is
  stopping still answers `UNAVAILABLE`. A namespace, actor name, key or
  operation name longer than 1 KiB is refused with `INVALID_ARGUMENT`, both
  on a call and when a worker registers handlers.

- An actor call's `timeout_ms` is honoured. Before, the engine ignored it:
  a call waited until a worker answered, or for the engine's completion
  timeout (300 seconds). Now a call is answered with status `TIMEOUT` and
  error code `TIMEOUT` once `timeout_ms` passes (0 keeps waiting as
  before). If no worker has taken the operation by then, it does not run.
  If a worker is running it, it runs to its end and keeps its instance
  until then, so the instance's next operation never starts beside it.
  A call whose caller hangs up is handled the same way, and a call queued
  behind its instance's earlier operations is dropped when its turn comes
  if its caller no longer waits. Before, it ran anyway.
- **A Helm chart.** `charts/orcher` installs a cluster of engines on your own
  PostgreSQL, with the migration as a hook, a network policy on by default,
  and checks that refuse an install whose connections, drain time or
  authentication would not work. See its README. The kustomize bundle in
  `infra/k8s/deploy` stays as it is for now.
- **A workflow completion takes effect whole or not at all.** An engine that
  stopped while it applied a completion, or a write that failed part way,
  could leave a recorded value without the event, task or child that came
  after it in the same completion. The worker then skipped that code on
  replay, and what it asked for was never done: an event sent from a
  workflow could be lost for good, in every SDK. A completion of more than
  one command is now saved before it is applied (V132, a new table,
  `unfinished_completions`). Until it is applied whole, its run is not
  handed out, and each engine applies, once a second, the saved completions
  of the runs it owns, as the worker sent them. A run whose engine stopped
  part way through a completion goes on within a few seconds. A completion
  that keeps failing is never given up, since handing its run out would lose
  what it had not applied: it is tried again at most a minute apart, and
  logged as an error every 10 tries. While a database is down it waits for
  it, however long the outage. Terminating the run lets the completion go. A
  cancel request waits until the completion is applied, or until its cleanup
  timeout ends the run. While a 0.7.23 engine is still in the cluster, a
  completion it applies is not saved first, so an engine stopping part way
  through it can still lose what came after, as before; the protection is
  whole once every engine runs this release. Rolling back to 0.7.23 leaves
  the table in place, unused.
- **Clusters: queries and updates reach the run's engine.** With
  clustering on, a query or update asked of an engine that did not own the
  run waited there until it timed out, because only the owner hands out the
  activations that carry it to a worker. Behind a balancer with two engines
  about half of them failed. The engine that receives one now relays it to
  the owner, with the caller's credentials, as it does completions and actor
  calls. An owner that cannot be reached is asked nothing, and the question
  is asked where it arrived, as before. An engine's occasional sweep of
  every shard can hand out a run's activation without the questions waiting
  on the owner; the owner now hands the run out again when that activation
  completes. While engines briefly disagree on who owns a run, as one
  starts, stops or comes back, a worker's answer can reach an engine other
  than the one where the question waits. Each update an activation carries
  is now recorded with the run as it goes out, and the engine that takes
  the worker's answer journals the update; a query's answer is kept for
  the engine where it waits (migration V133, two new tables,
  `carried_updates` and `question_answers`; run `orcher-migrate` first). An
  update answered elsewhere is never sent to a worker twice, once every
  engine runs this release: an engine still on 0.7.23 drops an answer that
  reaches it with nothing waiting, so during a rolling upgrade such an
  update can be sent to a worker again. Rolling back
  leaves the tables in place, unused. An `UpdateWorkflow` whose update id is
  longer than 1 KiB, or holds a NUL character, is now refused with
  `INVALID_ARGUMENT`.
- **Waiting queries and updates are limited per organization.** Each
  organization may have at most 256 queries and updates waiting on one
  engine at once (`ORCHER_MAX_WAITING_QUESTIONS`, a whole number above 0;
  any other value refuses to start). One more is refused at once with `RESOURCE_EXHAUSTED` and a `retry-after` of 1 second.
- **Actors on one engine: a dead worker's key is freed too.** On an engine
  that runs alone, without clustering, an operation handed to a worker that
  died was failed only at the completion timeout (5 minutes by default), so
  its exclusive key waited that long. The engine now tells from its own
  registrations and heartbeats that the worker has gone, as a cluster does,
  and the key is freed within about 25 seconds, or about a minute when its
  connection's close is not seen, such as behind a proxy that holds its own
  connections to the engine (see 0.7.11). A worker that ends
  its registration to stop gracefully is now also counted as heard from
  while it finishes what it holds, and is no longer asked to register
  again meanwhile. Nothing to migrate.

## 0.7.23

- **Shard databases can be added.** Before, a run's database was worked
  out from its id and the number of databases, so adding one, with engines
  running or all stopped, sent about half of the open runs' requests to the
  wrong database, where they stood still (or ran twice while engines
  disagreed). Migration V128 numbers each list of databases engines run
  with, and a new run's id carries the number of the list in use when it
  was made: every engine finds a run's database from its id alone, under
  that list. Ids made before carry no number and belong to the first list
  recorded. To add a database: run `orcher-migrate` on it, then restart
  engines with it appended to `ORCHER_SHARD_DATABASE_URLS`, one at a time
  or all at once. New runs use the new list once no running engine has the
  old one. Never remove or reorder a database in the list. Start this
  version with the list your runs were written under first: an engine
  started with another list over older runs refuses to start and says so.
  Engines older than this one do not say which list they run with, so do
  not change the list while any of them runs. An engine started with a list
  that leaves out, replaces or reorders a database refuses to start and
  names it. Once the list has grown, do not go back to an older version:
  it would look for runs by the number of databases, not their list.
- **Shard databases: one that stops answering no longer stops the others.**
  Each database is checked every second on a connection of its own. After
  two failed checks, claims and sweeps pass over it, and requests for its
  runs fail at once (and are retried) instead of waiting 30 seconds for a
  connection. An engine now stays ready (`/health/ready` answers 200) while
  the primary answers; a shard database that does not answer is listed
  under `degraded` in `/health`, and the new gauge `orcher_database_up`
  (`database="primary"` or `"shard N"`) says which. If you alerted on
  `orcher_ready` to catch a shard database outage, alert on
  `orcher_database_up == 0` instead. Calls that fail because a shard
  database does not answer are answered UNAVAILABLE ("a shard database does
  not answer; retry"), which clients retry, not INTERNAL. In the engine's
  log their errors read "No such file or directory": the database's pool
  points at a socket that does not exist until it answers again. A database
  that stops answering without closing its connections (a frozen server)
  is passed over the same way: its idle connections are no longer handed
  out, and each is given 5 seconds to answer the check before use.
- Migration V127 gives each database an identity (`database_identity`) and
  keeps on the primary every list of databases engines have run with
  (`database_layouts`). A start under a workflow id then reads only the
  databases that id can be on. Runs written before are read on every
  database until a check, run by one engine at most every 6 hours, finds
  each on its id's database. Run `orcher-migrate` on every shard database
  as well as the primary. A shard database made as a copy of another (for
  example restored from its dump) has the same identity: give it its own
  with `UPDATE database_identity SET id = gen_random_uuid()`, or starts
  read every database.

## 0.7.22

- A credential the engine cannot check right now, because its database or
  the identity provider cannot be reached, is answered UNAVAILABLE (HTTP 503)
  with a fixed message, instead of UNAUTHENTICATED (401). Clients retry it
  as any call the engine could not serve, rather than dropping the call as
  refused. API key lookups use at most a quarter of
  `ORCHER_PG_MAX_CONNECTIONS` (at least 2) at once; a lookup that waits more
  than 2 seconds is answered UNAVAILABLE too. Refused credentials are logged
  as a count every 10 seconds. An identity provider that cannot be reached
  is asked again every 30 seconds, or every 5 while the engine holds none of
  its keys.
- **Upgrading a cluster that runs actors: stop every older engine before
  starting the new ones, for this one upgrade (or pause actor calls while
  you upgrade).** An older engine writes actor state without the check
  below, so while old and new engines run side by side the old problem
  remains: a confirmed actor change can be lost, and keys can stop
  answering until the old engines are gone (in a test, a rolling upgrade
  from 0.7.21 lost 3 of 1,728 confirmed writes). The same applies when
  rolling back. Workflows are not affected and upgrade one engine at a time
  as before.
- Actors with several engines. When engines restarted or stopped, two
  exclusive operations could run on one actor instance at once, and a
  change one of them made and confirmed could be overwritten. Migration V126
  adds `actor_key_holders`: a worker taking an exclusive operation records
  it as the one its instance runs, and a state write is accepted only from
  that operation. A write from one a later operation replaced fails with
  ABORTED, and the operation fails to its caller, who may call again. An
  instance whose last operation was taken by an older engine takes writes
  as before, so a rolling upgrade keeps working.
- A stopping engine first finishes the actor operations it admitted, for at
  most `ORCHER_SHUTDOWN_DRAIN_SECS`, while still serving, and admits no new
  ones: an invoke reaching it is answered UNAVAILABLE, and one still queued
  behind an earlier operation fails the same way without running. It then
  stops serving and refuses new connections, which a client or balancer
  sends elsewhere at once. Before, it kept owning its actor instances while
  it no longer served, and calls for them waited until it exited.
- A state write or completion for an actor operation is decided on the
  engine that admitted the operation, and is answered UNAVAILABLE (retried)
  while that engine cannot be reached, instead of being dropped and leaving
  the operation to wait out its completion timeout.
- An actor operation handed to a worker that then stopped heartbeating
  (for twice the heartbeat timeout, 60 seconds by default), or to a poll on
  an engine that has left the cluster, fails within seconds of that, and
  its instance moves on. Before, it held its instance for the completion
  timeout, 5 minutes. V126 also adds `actor_operation_takers`, which records
  who took each operation.
- New call `ExecutionService.CheckRuns` (orcher-proto 0.43): a worker names
  up to 1,000 execution ids and learns which runs are no longer open, and
  nothing else about them. It needs a polling right (`workers:run`). A run
  that is missing, or in another organization or namespace, answers "not
  open". Workers use it to close what they hold for a run once it closes;
  an older engine answers UNIMPLEMENTED.
- Worker stream metrics. `orcher_worker_sessions_open` (gauge),
  `orcher_worker_sessions_opened_total{resumed}`,
  `orcher_worker_sessions_ended_total{reason}` (`shutdown`, `disconnected`,
  `error`, `refused`) and `orcher_worker_session_work_handed_back_total{kind}`
  (`task`, `activation`: work a resuming worker never received, handed out
  again). Work pushed over a session is claimed by the poll's code, so it
  was counted as polls with nothing to tell them apart: `orcher_poll_total`,
  `orcher_poll_duration_seconds`, `orcher_schedule_to_start_seconds` and
  `orcher_task_schedule_to_start_seconds` now carry `transport` (`poll` or
  `stream`). Queries that sum over those series are unchanged; a query that
  matches every label exactly needs the new one.

- Long runs no longer get slower with each step. Migration V125 adds
  statistics on the journal's (workflow_id, execution_id) and analyzes the
  journal, which reads a sample of it. Before, PostgreSQL estimated every run
  at under one journal entry, so each append read all of a run's entries to
  find the next event id, and when runs share task ids, as SDKs number them,
  a task's completion could read all of them too. `get_next_event_id` now
  reads the run's last entry directly.

## 0.7.21

- An event one workflow sends another (the SendEvent command) is now
  delivered once and never lost. The send is recorded in the sender's
  journal and owed in a new table, `event_sends`, in one transaction; the
  target saves it once by its send id, and a delivery that fails, or that an
  engine stopped before finishing, is retried by a sweep every 5 seconds on
  every engine. Before, a failed delivery was only logged, and a completion
  applied twice delivered the event twice. A send to a workflow that does not
  exist is still dropped, with a warning. Workers recognise a repeated send by
  its step id (`SendEventCommandAttributes.step_id`, orcher-proto 0.43);
  workers that do not send it still get the event delivered once per command,
  without that check. Migration V124 builds two partial journal indexes
  concurrently. A retried send can arrive after later sends from the same
  workflow to the same target: events are delivered once, but not yet in
  order when a delivery had to be retried. Before rolling back to an older
  engine, check that `event_sends` is empty (`SELECT count(*) FROM
  event_sends`) before the last engine of this release stops: older engines
  have no sweep, so a send still owed waits until an engine of this release
  or later runs again.
- Change listeners (new work, cache invalidations, schedule changes, worker
  shutdowns, retries, actors, run streams, key revocations) now hold
  connections of their own instead of taking them from the engine's pool:
  `ORCHER_PG_MAX_CONNECTIONS` is all work, and each engine opens up to nine
  more connections to Postgres than it (one more for each extra database in
  `ORCHER_SHARD_DATABASE_URLS`), so count them against Postgres'
  `max_connections`. An engine with `ORCHER_PG_MAX_CONNECTIONS` below 4
  refuses to start. The Kubernetes bundle in `infra/k8s/deploy` now sets
  `ORCHER_PG_MAX_CONNECTIONS` to 6, so its six pods still fit PostgreSQL's
  default of 100 (6 × (6 + 9) = 90): if you copied its 14, lower it or raise
  `max_connections`.
- Data retention now deletes a run's step rows (`execution_log`, which hold
  each task's input and result) with the run, and a sweep deletes the step
  rows that earlier releases left behind for runs already deleted, once a
  run's rows are older than the longest retention period of its
  organization (the engine's, or a namespace's own). Each retention run
  reads the whole table for it, 10,000 rows per statement.
- An activation sent in parts is limited to `limits.journal_max_bytes`
  (`ORCHER_JOURNAL_MAX_BYTES`), all its parts together, counting what it
  carries rather than payloads already stripped from it. Unset, it is
  `limits.grpc_max_message_bytes` (after `ORCHER_GRPC_MAX_MESSAGE_BYTES`), the
  largest activation sent whole, so nothing changes for an engine that raised
  its message limit. Set, it must be at least that. A larger activation fails
  its run with `PayloadTooLarge`.
- An activation larger than the worker can receive no longer fails its
  workflow when the worker says it reads journals in parts
  (`reads_journal_parts`, orcher-proto 0.42): it is sent with the first
  entries that fit and `journal_end_entry_id`, and the worker reads the rest
  with `ReadActivationJournal` (also on the worker stream), each read
  renewing the activation's claim. Workers that don't say so are failed with
  `PayloadTooLarge` as before, and so are runs started before 0.7.6's
  journaled step results.

## 0.7.20

- A schedule's `maxRuns` must be from 1 to 2,147,483,647; a value outside
  that is refused (400). Schedules with a `maxRuns` now fire, list and
  delete as others do.
- The `WorkflowExecutionStarted` entry of an activation's journal now
  carries no input bytes; the run's input is the activation's own `input`.
  It carried `null`, so a worker refusing unencrypted payloads ran no
  workflow. The journal read API (`GetExecutionJournal`) still shows the
  stored input there. A completion entry
  with no result now carries no bytes instead of `null`. A
  `WorkflowExecutionCanceled` entry carries the details the workflow sent
  with `CancelWorkflow`, kept as sent; it carried their text or
  `Canceled`. An entry written before carries none.
- A namespace's `quota.max_starts_per_second` must now be at least one start
  a day (1/86400); a lower value is refused (`INVALID_ARGUMENT`). A lower
  value stored before is read as one start a day on each engine, and a start
  over the rate is never given a slot more than a year off.
- A worker in REST `GET /api/v1/workers` shows
  `transport`: `poll`, or `stream` for a worker on the worker stream, which
  is experimental. It is recorded when the worker registers, in the row's
  `metadata`, so no column is added; a worker registered by an older engine
  shows none until it registers again.

## 0.7.19

- `SetState` and `DeleteState` decide a write that names its operation
  (`operation_id`, sent by sdk-core) by that operation: it is accepted only
  from an exclusive operation the instance's owner admitted and is still
  running. A write from one admitted by an engine that owned the instance
  before it moved is refused with `ABORTED`, so it no longer races the
  operation the new owner admitted next (#121); one from a shared operation
  with `FAILED_PRECONDITION`. A write naming none, as from an SDK that
  predates the field, is decided as before.
- `orcher_schedule_to_start_seconds` measures how long each workflow
  activation waited for a worker: from when its run became ready for it
  (submitted, came due, or released for its next activation) to when it was
  handed out, on every claim path. Before, it measured from the run's
  submission, and only on one path, so a run that slept counted its whole age
  at its next activation; expect lower values, and alerts set on it to need a
  second look. A new `orcher_task_schedule_to_start_seconds` does the same
  for task attempts, from when each became due. V122 adds a nullable
  `ready_at` column to `workflow_executions`, which rewrites nothing.
- A namespace's own retention period (`retention_days`) now holds for a
  run's journal and ended tasks too, which carry its inputs and results:
  they are deleted with the run. Before, they stayed until the engine's
  `[retention]` journal_entries and task_executions periods, so a period
  shorter than those left the data in place, and a longer one still lost
  the tasks after task_executions days. Runs in namespaces without their
  own period are cleaned up as before.
- A namespace's retention period (`retention_days`, and the older
  `retention_period_days` an update still applies) can be at most 36,500
  days; creating or updating a namespace with more is refused
  (INVALID_ARGUMENT). A period stored before that is read as 36,500 days.
- A namespace update can merge settings into the namespace's data instead of
  replacing it: gRPC `set_data` and `remove_data` (orcher-proto 0.41), and
  `data` in REST `PUT /api/v1/namespaces/{name}` as a JSON merge patch (a
  string sets a key, `null` removes it). The REST namespace now shows its
  `data`. gRPC `data` still replaces the whole map and is deprecated.
- A setting the engine reads (`rate_limit.<key>.requests_per_minute`,
  `.tokens_per_minute`, `.max_in_flight`, the `fairness.` and `quota.`
  settings) is checked when a namespace is created or updated: a value the
  engine can't read, or a name under those prefixes it doesn't know, is
  refused with INVALID_ARGUMENT. Before, it was stored and ignored, leaving
  the limit off. Values already stored are still read as before.

## 0.7.18

- In a rolling upgrade from 0.7.17, and after a rollback to it, a 0.7.17
  engine refuses every start with a cron schedule (INTERNAL, "there is no
  unique or exclusion constraint matching the ON CONFLICT specification")
  once V121 has run: V121 drops the unique schedule name per organization
  that 0.7.17's start writes against. Schedules that exist keep firing, and
  0.7.18 engines take cron starts. Replace every 0.7.17 engine before
  relying on cron starts, and don't roll back to 0.7.17 if you need them.
- A start with a cron expression names its schedule after the run's
  workflow id, in its namespace, and the start answers with that id. Before,
  it named it "{workflow type}:{cron}" within the organization and saved over
  any schedule of that name: a second start of the same workflow and cron,
  with another id, input or namespace, replaced the first. Now a repeat of a
  start is answered with its schedule, and a start whose workflow id has a
  schedule with another cron, input or settings is refused (ALREADY_EXISTS);
  change a schedule through the schedule API. A start that names neither a
  workflow id nor a request id keeps the old name, and the same rules. A
  schedule made under the old name is renamed by the
  first start in its namespace with the same definition, so it is not
  doubled. V121 makes schedule names unique per namespace.
- The engine runs its queries with JIT compilation off (`jit = off` on its
  own connections, set once each connects), whatever the server's setting. Under a backlog of a few
  thousand open runs, PostgreSQL's default JIT made each claim compile for
  seconds, and handouts stopped. Nothing to change; other clients of the
  database are not affected.
- On SIGTERM the engine drains instead of dropping its connections: it takes
  no new connection, answers every waiting poll with no work and hands out
  nothing more, tells clients waiting on a result to ask again (UNAVAILABLE,
  which the SDKs retry), and lets calls in flight finish for up to 25 seconds
  (`ORCHER_SHUTDOWN_DRAIN_SECS`) before it exits. Keep the pod's
  `terminationGracePeriodSeconds` above that, as Kubernetes' default of 30
  is.
- Retention now deletes runs that ended in any way once they are older than
  `[retention] workflow_executions` (90 days by default): terminated,
  timed-out, reset and restarted runs, and their journals, were kept for
  ever. So were timed-out and cancelled task executions. The first clean-up
  after upgrading deletes all such rows older than the period at once; back
  them up first if you need them.
- A namespace can now keep its runs for its own period, set with the new
  optional `retention_days` field (gRPC) or `retentionDays` (REST), or
  `orcher namespace create|update --retention-days`. Unset, the engine's
  `[retention] workflow_executions` period applies; on update, 0 returns a
  namespace to it. Every namespace carried a `retention_period_days` (7 days
  by default) that was never applied, so V120 marks them all unset: set the
  period again for it to apply. `retention_period_days` is still stored and
  read back, but on create it no longer sets anything, because clients filled
  it with a default nobody chose; an update that names it still applies it.
  CLIs before this release always send 7 on create, which is now ignored.
- While the database does not answer, gRPC calls are answered UNAVAILABLE at
  once, which clients retry, instead of INTERNAL after the pool's 30-second
  wait for a connection. The engine asks the database once a second, on a
  connection of its own, so a busy pool never makes it look down.
- The Kubernetes bundle (`infra/k8s/deploy`) now requires API keys and no
  longer sets `ORCHER_INSECURE`. Applied over a deployment that ran without
  keys, its engines refuse every worker and client that sends none: issue
  keys and give them to workers and clients first (and, over the cluster's
  plain `http://`, set `ORCHER_ALLOW_PLAINTEXT_CREDENTIALS=true` on them), as
  its README describes.
- Migration runners take turns: each takes a Postgres advisory lock for its
  run, so replicas that start together, each migrating, no longer collide.
  One that finds another at work waits for it and then applies nothing.

## 0.7.17

- The engine checks at start that each database delivers notifications
  (`LISTEN`/`NOTIFY`), which engines tell each other changes with, and refuses
  to start where it does not. A connection pooler in transaction mode, such
  as PgBouncer with `pool_mode = transaction`, delivers none: connect the
  engine to PostgreSQL directly, or through a pooler in session mode.
- REST refusals now keep their status instead of a 500: a namespace or
  schedule name that is taken is a 409, deleting `default` is a 400 with its
  reason, and a `rateLimitPerSecond` outside 1 to 1000 is a 400. A batch
  operation that names no rate runs at 50 a second. `GET /api/v1/version`
  lists only `v1`, the one version served, and has no migration guides.
  Runs started with `tags` show them in their status and in listings, and
  a schedule's `successCount` and `failureCount` count its runs as they end
  (each is counted at the schedule's next tick after its run ends). A
  schedule created, changed or resumed is picked up at once, not up to 30
  seconds later.

## 0.7.16

- Actors are kept apart by namespace, as workflows and tasks are. Every actor
  request names a namespace (orcher-proto 0.37); one naming none is in
  `default`. A worker is handed only operations invoked in its namespace, an
  invoke counts only workers registered in it, and an instance's state and
  streams belong to its namespace. Actor state, streams and registrations
  kept before the upgrade are the `default` namespace's, unchanged. Clients
  and workers that set a namespace other than `default` start from empty
  actor state there: to keep state written before under such a namespace,
  rewrite its keys from `org:<org>:actor:...` to
  `org:<org>:ns:<namespace>:actor:...`.
- Migration V118 only adds columns and indexes, so engines of this release
  and the one before can run side by side while a deployment upgrades.
  Until every engine is upgraded, an older engine still hands any of the
  organization's operations to a worker polling it, as before, and puts
  what it is invoked with in `default`. A worker's service id (its identity)
  serves one namespace of its organization at a time: registering it in
  another namespace moves it there. Give workers of different namespaces
  different identities.
- Actor workers and the clients or workflows that call them must agree on the
  namespace. sdk-core 0.27.2 and later (and the SDKs built on it) name the
  connection's namespace on every actor call and registration; older ones
  name none, which now means `default`. Actors used only in `default` are not
  affected. In any other namespace, a worker on 0.27.2 or later registers its
  actors there, so callers on an older SDK, whose calls now land in `default`,
  get `NO_HANDLER`; and a worker on an older SDK registers in `default`, so
  callers on 0.27.2 or later miss it. Before you upgrade the engine, move both
  the actor workers and everything that calls their actors in such a
  namespace to sdk-core 0.27.2 or later: the engine before this release
  ignores the namespace on actor calls, so they keep working there meanwhile.
- Prometheus metrics (`/metrics`, `/metrics/orchestration`) moved off the HTTP
  port to their own address, `server.metrics_addr` (`METRICS_BIND_ADDR`,
  `--metrics-addr`), `127.0.0.1:9464` by default. Their labels name every
  organization's namespaces and workflow types, and they ask for no
  credential. Point scrapers at the new address. A scraper on another machine
  or container needs it set to an address it reaches (for example
  `0.0.0.0:9464`, on a network only the scraper reaches). To serve them
  beside the API as before, set it to the same address as
  `server.http_addr`. Several engines on one machine each need their own
  metrics address, as they need their own HTTP address. The metrics address
  answers only `localhost`, IP addresses and the names in
  `ORCHER_ALLOWED_HOSTS`, so a scraper that reaches it by another name needs
  that name listed.

- Without sign-in (`security.auth_mode = "none"`), the REST API answers only
  requests whose `Host` is `localhost`, an IP address, the name the HTTP
  address is bound to, or a name in `ORCHER_ALLOWED_HOSTS` (comma-separated).
  If you reach an engine without sign-in by another name, such as a container
  name in a private network, add it there.
- REST writes (`POST`, `PUT`, `PATCH`, `DELETE`) that carry an `Origin` are
  refused unless it is the engine's own or one of `CORS_ALLOWED_ORIGINS`.
  Clients that send no `Origin` (the CLI, the SDKs, scripts) are not affected.
  If your own web app writes to the API, list its origin in
  `CORS_ALLOWED_ORIGINS`, as its reads already needed.
- `RespondQueryTask` and `RespondUpdateTask` need the activation token of the
  workflow activation their answers are for, in `task_token`. The SDKs answer
  on the workflow completion instead and are not affected.
- A worker's `service_id` stays with the organization that registered it:
  another organization registering the same id is refused.

## 0.7.11

- A worker process that dies has what it held released 2s after its
  connections to the engine close, instead of after the 15s lapse (#136): its
  unanswered activations are handed to other workers, and its task attempts
  that have not heartbeated since are timed out and retried. A live worker
  whose connection breaks keeps its work if it polls again, on any engine,
  within that grace; one that cannot reach any engine for longer is treated
  as dead, as it would be after a lapse. `worker_liveness.disconnect_grace_ms`
  (`ORCHER_WORKER_DISCONNECT_GRACE_MS`) sets the grace; 0 turns this off.
  Behind a proxy that holds its own connections to the engine, a worker's
  connection closing is not seen, and its work waits for the lapse as before.
- A worker that dies mid-task has the task retried about 20s after the
  crash instead of about 35s (#136). Two defaults change: the heartbeat
  timeout given to a task that sets none, when its worker heartbeats on its
  own, is 30s instead of 60s (`timeout_watcher.default_heartbeat_timeout_secs`,
  `ORCHER_DEFAULT_HEARTBEAT_TIMEOUT_SECS`), so such a task is heartbeated
  every 10s instead of every 20s; and the timeout watcher looks for timed-out
  tasks and workflows every 5s instead of every 30s
  (`timeout_watcher.poll_interval_secs`,
  `ORCHER_TIMEOUT_WATCHER_POLL_INTERVAL_SECS`), so a timeout fires at most 5s
  (plus the grace period) after it expires. Both mean more small writes and
  queries against the database; set the old values to keep the old load.
- `[polling] affinity_enabled`, `affinity_lease_secs` and
  `affinity_max_lease_secs` no longer do anything: a resumed run is held for
  the worker process that keeps its journal (`journal_holder_hold_ms`)
  instead (#27). A file that sets them still loads, and the engine names them
  in a warning at startup; a later release will refuse them. Remove them.

## 0.7.10

- With clustering and owner forwarding on, `InvokeOperation`, `SetState` and
  `DeleteState` are relayed to the engine owning the actor instance, placed
  by its organization, actor name and key as a workflow is by its id (#51).
  So one instance's exclusive operations run one after another, and its state
  refuses writes while shared operations run, whichever engines the calls
  reach. A relayed invoke waits up to the completion timeout plus the relay
  timeout (`ORCHER_FORWARD_TIMEOUT_MS`, default 30s); when the owner is gone,
  the call is handled where it arrived.

## 0.7.9

- With more than one database, a child can be started on another database
  than its parent, and log lines and schedule fires for runs off the primary
  database are kept (#47). Migration V092 drops the foreign keys from
  `workflow_executions.parent_execution_id`,
  `workflow_execution_logs.execution_id` and
  `schedule_executions.workflow_execution_id` to `workflow_executions`, each
  locking both tables for a moment. Deleting a run no longer deletes its
  children, its log lines or its fires' link to it: retention deletes each by
  its own age, and a child left running when its parent ended is no longer
  deleted with it.
- With clustering on, actor workers' handler registrations are kept in the
  database, so a worker whose register, heartbeat and poll reach different
  engines is known to all of them (#51). Migration V093 creates
  `actor_services` and `actor_service_handlers`; one engine alone still keeps
  registrations in memory. On every engine, a registration is now the
  organization's: an invoke counts only the workers of the caller's
  organization and those that name none, so an invoke whose only workers
  belong to another organization is answered `NO_HANDLER` at once instead of
  waiting out the completion timeout. Registering again replaces the
  operations a worker registered before.
- A worker renews the claim of a workflow activation it is still running
  (`CheckpointWorkflowExecution`), so an activation longer than its claim's
  term (the run's task timeout, or `claim_timeout_secs`) is no longer handed
  to another worker while it runs. A poll now carries the claim's term
  (`claim_term`), and a worker only renews when it gets one; workers from
  before keep today's behaviour. Migration V094 adds
  `workflow_executions.claim_renewed_at`, a nullable column, without
  rewriting the table. `[polling] max_activation_secs`
  (`ORCHER_MAX_ACTIVATION_SECS`, default 86400) caps how long one activation
  may keep renewing; past it the claim runs out with its term, as before.
- With clustering and owner forwarding on, an admitted actor operation waits
  for a worker in the database rather than in the memory of the engine that
  admitted it, so a worker polling any engine is handed it, and its completion
  is relayed to the engine whose invoker waits for it (#51). Migration V095
  creates `actor_ready_operations`. Operation ids handed to workers now name
  the admitting engine, `<node>.<uuid>`; workers treat them as opaque. An
  operation no worker took before its completion timeout is taken back on
  every engine, rather than staying on offer to a worker that comes later.

## 0.7.8

- A timer whose fire fails is retried after a backoff, 1s doubling to at
  most 5 minutes, until it fires, rather than at once and three times at
  most (#45). `timer_queue.max_retries` no longer limits a timer, and the
  timer processor no longer moves timers to the dead letter queue. Migration
  V091 drops the check that held `attempt_count` to `max_retries + 1`. It
  holds an exclusive lock on `timer_queue` only for a moment, without reading
  the table, and validates its new check without blocking reads or writes.
  A timer that ended `failed` before the upgrade stays failed: to wake its
  workflow, set it back to `pending` with `fire_at = NOW()`.

## 0.7.4

- Task polls carry `client_workflow_id`, as workflow polls do since 0.7.3,
  and so do tasks returned eagerly with an activation, naming the task's run
  the same way (#56). Workers on sdk-core 0.23.2 and later tell task code this
  id rather than the engine's UUID, which they still fall back to against an
  older engine. Task code that builds an idempotency key from its workflow id
  gets a different key for an attempt that runs after the upgrade than for
  one that ran before it: let a task whose attempts may straddle the upgrade
  finish first, or key it by something other than the workflow id.
- Migration V089 sets `autovacuum_analyze_scale_factor = 0` and
  `autovacuum_analyze_threshold = 1000` on `outbox_queue`, so the outbox is
  analyzed after a thousand changes whatever its size, and its claims are
  planned for a burst of pending rows once the next autovacuum round has
  analyzed it (#63). It
  replaces any value you had set on the table yourself; set yours again
  after migrating if you want it back. It takes no lock that blocks reads or
  writes.

## 0.7.3

- Workflow polls carry `client_workflow_id` (orcher-proto 0.16): the workflow
  id clients know the run by, the one it was started with or, for a run
  started without one, its `execution_id`. A poll's `workflow_id` is
  unchanged: it is still the engine's own id for the run, and still the one
  a completion sends back.

## 0.7.2

- A child workflow now holds its workflow id in its namespace, as a top-level
  run does: while it is open, no other run there may start under that id. A
  child started under an id another open run holds, top-level or child, does
  not run; its parent receives `ChildWorkflowExecutionFailed` with failure
  type `ChildWorkflowIdInUse`. Before, children of different parents could
  run under one id at once, and addressing that id reached any of them.
  Children started without an id are unaffected on current SDKs, which derive
  the id from the parent's. A TypeScript workflow that began under protocol
  version 2 or earlier still names such a child `child_{n}`, so two of those
  parents running at once now have the second one's child refused. Children
  that were already open when you upgrade hold nothing and are not checked
  against.

## 0.7.0

- `security.tenancy` is no longer inferred from the `organizations` table.
  Unset, a deployment serves one tenant, and the engine **refuses to start**
  if an active API key is bound to an organization or if
  `security.oidc.organization_claim` is set, since either says it serves
  several. If yours does, set `security.tenancy = "multi"` before upgrading.
  `orcher api-key create --organization` likewise refuses while tenancy is
  unset.

- V085 drops the foreign keys from the engine's tables to `organizations`
  and `users` (17 on `organization_id`, and `api_keys.user_id`). An
  organization id is now a tenancy key the engine never looks up: runs, keys
  and schedules can be stored for a tenant named by an identity provider's
  token, or on a shard database, without a row in `organizations`.
  `orcher api-key create --organization` no longer checks that the
  organization exists. The keys were `ON DELETE CASCADE`: if you hard-delete
  organization or user rows (the cloud deletes them softly), that no longer
  removes the engine data or API keys that carried them; remove those
  yourself. The migration takes each table's lock briefly and fails rather
  than waits beyond five seconds; it is retried at the next start.

## 0.7.0, coming from 0.5.5

These changes also arrive with 0.7.0, the first published release, for a
deployment still on 0.5.5.

### Before you start

- Run `orcher-migrate run` before starting the new engine. This release adds
  migrations V064 to V069:
  - V064 backfills `completed_at` on runs that ended without one.
  - V065 adds the run and task timeout columns.
  - V066 builds an index concurrently and drops `idx_workflow_exec_workflow_id`,
    which the new index covers. Building it does not block writes, but it takes
    time on a large `workflow_executions` table.
  - V067 adds `execution_deadline`, settles every `timed_out` run that still
    had a `next_retry_at` (the old timeout watcher left one on every timeout
    and nothing ever took it, so none of them is retried now), and rebuilds
    the workflow id hold index and the retry scan index concurrently. Neither
    rebuild blocks writes.
  - V068 builds `idx_outbox_pending_dispatch_by_queue` concurrently and drops
    `idx_outbox_pending_by_organization` and `idx_outbox_pending_unstamped`,
    which only the old task claim used. Like V066 it does not block writes but
    takes time on a large `outbox_queue` table.
  - V069 adds `annotations`, `start_request_id`, `start_after` and
    `awaiting_start` to `workflow_executions` (no table rewrite), builds the
    start request id's unique index and the delayed-start index concurrently,
    and rebuilds the two workflow claim indexes (`idx_workflow_executions_claim`,
    `idx_workflow_executions_claim_by_organization`) concurrently, beside the
    old ones, without the runs waiting out a delay. None of it blocks writes;
    the rebuilds take time on a large `workflow_executions` table. Until every
    engine runs this release, do not start workflows with a `start_delay`: an
    engine from before it does not know a run is waiting and hands it out at
    once. The rebuilt claim indexes leave waiting runs out, so an engine from
    before this release cannot use them for its workflow claims; roll every
    engine forward promptly after migrating, since until then those claims
    read the table without them.
- Redis is no longer read by anything. The Redis and stream settings
  (`REDIS_URL`, `ORCHER_USE_STREAMS`, `storage.redis_url`, `streams_*`) are
  ignored; the engine warns at startup if the environment variables are still
  set.

### Run resolution

- A call that names a run by workflow id looks only in the request's namespace
  (an empty namespace means `default`). A client that started a run in one
  namespace and looks it up from a client whose default namespace differs now
  gets `NOT_FOUND`; pass the namespace the run was started in.
- Describe and the execution journal no longer match a run by workflow type.
- `GetWorkflowResult` with a run id follows that run's successors (retries,
  restarts, resets) instead of returning the latest run that reused the
  workflow id.
- A workflow's send-event command resolves its target the same way, so a run
  id given in the workflow id field now reaches that run.

### Cancellation

- A cancelled workflow is told and may clean up before it ends (`feat!`); a
  worker must speak protocol version 1 or later to receive the request.
- Tasks the workflow scheduled before the cancel request and that had not
  started do not start. Each ends with a non-retryable `Cancelled` step the
  workflow replays; tasks scheduled after the request (cleanup) still run. A
  workflow terminated without a cancel request has its queued tasks refused
  the same way.
- A task step that ends cancelled, by its worker or by its workflow's cancel,
  replays to the workflow as a non-retryable failure of type `Cancelled`.

### Timeouts

- `run_timeout` and `task_timeout` on StartWorkflow are enforced. A run past
  its run timeout ends timed out; an activation unanswered for the task timeout
  is handed to another worker.
- A run timeout is retried under the workflow's retry policy, as a failure is:
  a fresh run starts with its own run clock. Until then the timed-out run holds
  its workflow id and is not the workflow's result. Its failure type is
  `WorkflowRunTimedOut`; list it in the policy's non-retryable types to turn
  this off.
- `execution_timeout` bounds the whole workflow, not each run: the deadline
  (`execution_deadline`) is fixed at start and carried by every retry and
  restart-fresh. A run past it ends timed out (`WorkflowExecutionTimedOut`)
  and is never retried, and no retry or restart-fresh starts after it. Runs
  started before this release keep being measured from their own start.
- A reset starts a fresh execution deadline, measured from the reset run's
  start, so a workflow that timed out can still be reset and run again.
- The `execution_timeout` on a restart-fresh command is
  ignored: the new run keeps the workflow's deadline.

### Workflow retry policy

- A workflow `RetryPolicy.maximum_attempts` counts runs, the first one
  included, as a task's does: `N` allows at most `N` runs (`N - 1` retries),
  and `1` means no retry. It used to be taken as the number of retries, so a
  workflow ran once more than its policy said: `maximum_attempts = 2` ran
  three times, and `1` still retried once. To keep a policy's old behaviour,
  raise its `maximum_attempts` by one.
- `maximum_attempts = 0` is unlimited, as the proto documents it: the workflow
  is retried until it succeeds or its `execution_timeout` runs out. It used to
  mean no retry. A start with no retry policy is still never retried; a
  policy whose attempt count is left unset (the Python and TypeScript SDKs
  send 0 when a policy object omits it) is now unlimited. A negative count is
  refused with `INVALID_ARGUMENT`.
- Runs started before this release keep the retries they were started with:
  the stored `max_retries` is a retry count and keeps that meaning; only new
  starts are converted.
- A batch start, a scheduled run and a restarted-fresh run now carry the
  workflow's retry policy. A batch start used to drop it and give every
  workflow three retries; a schedule dropped it, so scheduled runs were never
  retried; a restarted-fresh run got three retries and no policy. A
  restarted-fresh run counts its retries afresh.
- `GetWorkflowResult` answers with the workflow's final outcome only. A run
  that fails with a retry to come no longer answers a waiting client with its
  failure: the wait follows the workflow to the retry and returns its outcome.
  A run that completed without a result is answered as completed with no
  result; a client that began waiting after such a run ended used to wait
  until its timeout.
- A scheduled retry wakes the retry scheduler, so a retry starts when its
  backoff ends rather than at the next poll (every 30 seconds by default),
  whether or not `workflow_retry.enable_realtime_notifications` is set; with it
  off, the scheduler now holds one database connection to listen on.
  `ORCHER_WORKFLOW_RETRY_POLL_INTERVAL_SECS` sets the poll interval.

### Non-retryable workflow failures (orcher-io/sdk-core#102)

- A workflow failure marked `non_retryable` is not retried, whatever the
  workflow's retry policy allows, as a task's is. A failure whose type the
  policy lists in `non_retryable_error_types` is still not retried either.
- The mark is honoured only from workers that report worker protocol version
  2 or later on `CompleteWorkflowExecution` and `FailWorkflowExecution`
  (`protocol_version`). Released SDKs report version 1 or below and mark every
  workflow failure non-retryable, or none, whatever the workflow code raised;
  honouring that would end every workflow retry for them. Their failures are
  retried by the policy alone, as before, so no deployment loses a retry by
  upgrading the engine first.
- SDK releases that report version 2 mark a workflow failure non-retryable
  only when the workflow code raises the error the SDK gives task code for it
  (Rust `TaskError::non_retryable`, a truthy `non_retryable` attribute in
  Python, a truthy `nonRetryable` property in TypeScript). Upgrade the engine
  before or with those SDKs: an engine from before this release ignores the
  mark and retries such a workflow by its policy.
- The mark is stored in the failed run's `error_details` as `non_retryable`,
  so the retry scheduler decides as the failure path did. No migration.

### Start paths

- StartWorkflow, BatchStartWorkflow and SendEventWithStartWorkflow read a
  start the same way and store the same run. A batch-started workflow now
  keeps its `execution_timeout`, `run_timeout`, `task_timeout` and `labels`
  (it used to drop all four), runs on its own `task_queue` (every workflow in
  a batch used to run on the first one's), and is given a generated workflow
  id when it names none, as a single start is.
- A batch honours each workflow's `workflow_id_reuse_policy`, as a single
  start does. The batch is still all or nothing: a refused start fails it
  with `ALREADY_EXISTS` (the message names `workflow[i]`, the trailing
  metadata the run in the way), and nothing in it is started or terminated.
  A workflow id named twice in one batch is refused the same way.
- A batch checks every namespace it starts in, not only the first
  workflow's, and refuses a workflow with a cron schedule
  (`INVALID_ARGUMENT`) instead of starting it at once; schedule it with
  StartWorkflow.
- A batch-started run wakes the workflow polls waiting on its queue and is
  announced on the event bus, as a single start's is.
- A child workflow keeps the `execution_timeout`, `run_timeout` and
  `task_timeout` its start command gives it. Its execution deadline is
  measured from its own start; a child still inherits none of its parent's
  limits.
- A start on a cron schedule keeps its labels and time limits for every
  scheduled run. Schedules created before this release start their runs
  without them, as before.

### Start delay, annotations and request id

Every start path accepted these three fields and dropped them.

- `start_delay` delays a run's first activation: the run is created at once
  (it holds its workflow id, shows in listings and can be cancelled or
  terminated), and no worker is handed it until its submission plus the
  delay. It is handed out within a few milliseconds of being due by the
  engine that started it, and within a second by any other. Its clocks start
  when it is due: `run_timeout` is measured from then, and the execution
  deadline is `execution_timeout` from then, so the delay is not spent from
  either. A delayed start is answered with `started_at` set to when the run is
  due. A negative delay, one over
  100 years, or a delay on a start with a cron schedule is refused with
  `INVALID_ARGUMENT`; a zero delay is none. Batch starts honour each
  workflow's delay; SendEventWithStartWorkflow and child workflows have none.
- `annotations` are stored on the run and returned by Describe, ListWorkflows
  and SearchWorkflows. They are not searchable; use `labels` for that. A
  workflow's retries, resets and restarted-fresh runs carry its annotations,
  and a child carries the annotations its start command gives it. A schedule
  started with annotations gives them to every scheduled run.
- Retries already carried labels; a reset and a restarted-fresh run now carry
  them too (they used to start with none). A restart-fresh command's labels or
  annotations replace the run's when it gives any.
- `request_id` makes a start idempotent. A start repeating a request id
  already used in the same organization and namespace is answered with the
  run the first start made — under any `workflow_id_reuse_policy`, whether
  that run is still open or has closed, and without starting or terminating
  anything — instead of `ALREADY_EXISTS` or a second run. A request id is
  remembered for as long as the run its start made is kept; a retry,
  reset or restart-fresh of that run does not carry it. A request id given
  to a start of a different workflow (another type or workflow id) is refused
  with `INVALID_ARGUMENT`, naming the run it was used for. Request ids are at
  most 255 bytes. A start that names no workflow id but gives a request id is
  given a workflow id derived from the request id, so a repeat names the same
  workflow. Clients that send a fresh request id with every call (the Rust
  SDK does) see no change.
- A batch start repeating request ids is answered, in each such place, with
  the run the earlier start made, and starts the rest; one request id given
  twice in a batch is refused with `INVALID_ARGUMENT`.
- A SendEventWithStartWorkflow repeated with the request id of one that
  started the workflow is answered with that run (`workflow_started` true) and
  its event is seeded into it once. A repeat of one that delivered its event
  to a running workflow delivers nothing more (see below).

### Event delivery

- An event sent with a `request_id` is delivered once per target run.
  SendEvent, and SendEventWithStartWorkflow when it finds the workflow
  running, repeated with the same request id is answered as the first was
  (`recorded`; the same run, `workflow_started` false) and appends no second
  `EventReceived`, so a client retrying a send whose answer it lost no longer
  hands the workflow the event twice. Racing repeats also land once.
- The request id names one delivery to one run: a different request id is a
  different event and is delivered, as is the same request id sent to another
  run (including a later run of the same workflow id, if the first has ended
  or been replaced by then). A send without a request id is delivered every
  time, as before. Clients that send a fresh request id with every call (the
  Rust SDK does) see no change; a client that reused one request id for
  distinct events to one run now has every one after the first dropped and
  must give each event its own.
- A repeat opens no event gate, but still wakes the run, in case the request
  it repeats stopped before doing so.
- BatchStartWorkflow now answers each run's `started_at` (it was empty).

### Task retry policy

- A task `RetryPolicy.maximum_attempts` of `0` is unlimited, as the proto
  documents it and as a workflow's is: the task is retried until it succeeds,
  fails with a non-retryable error or its workflow ends. It used to be read
  as 3. `N` still allows `N` attempts, the first included, and a negative
  count now fails the workflow with the reason. A task scheduled without a
  retry policy is unchanged.
- Released SDKs send 3 for a task policy that leaves the count out, so only
  an explicit `0` changes meaning. Workers on the Python SDK (0.4.x), the Rust
  SDK up to 0.9.x or the TypeScript SDK up to 0.5.6 send a `0` a user wrote
  as it is, and those tasks are now retried without limit; give them the
  count they meant. Rust 0.10/0.11 and TypeScript 0.5.7 (on sdk-core 0.14)
  replace `0` with 3 before it is sent, so nothing changes for them until
  they move to sdk-core 0.15.

### Describe

- DescribeWorkflowExecution, ListWorkflows and SearchWorkflows fill in each
  run's `attempt`, counted from 1 as its activations carry it. It read 0.

### Tasks and logs

- A task's attempt number is 1 for its first attempt on every hand-off path.
- A task handed to a worker carries the retry policy it was scheduled with.
  It used to read as `maximum_attempts` 0 with no intervals whatever the
  workflow asked for; the engine's own retry decisions were not affected.
- A workflow activation's attempt number is counted from 1 as well: 1
  for the first run, 2 for the run of its first workflow-level retry, and so
  on. It used to be the run's retry count, 0 for the first run. The number is
  fixed for a run, so every activation and replay of it reads the same one.
  Worker code that compared the attempt against 0 to detect a first run should
  compare against 1; SDK releases that pass the number through unchanged
  expect this engine.
- Without the matching layer (the default), a task poll is handed the oldest
  pending task of its own queue. It used to take only the oldest pending task
  of each workflow across all queues, so a workflow's task on a queue no worker
  served held back its tasks on every other queue.
- The outbox processor claims the oldest ready rows, several of one workflow
  at once if they are ready. It used to take one row per workflow per poll,
  choosing workflows by id rather than by age, so under load a workflow whose
  id sorted late waited behind every other and a workflow's later rows waited
  a poll each. The unused lease-based outbox claims are removed, with
  `CoordinationRepositoryTrait::claim_outbox_tasks_parallel`.
- A task's `outbox_queue` row is marked `completed` when the task is handed
  out, by a poll or eagerly, and set back to `pending` if an eager hand-out is
  reclaimed. Delivered rows used to stay `processing`, be reset to `pending`
  by the stuck-task sweep every five minutes, and end up `pending` for good.
  Monitoring that counts outbox rows by status sees fewer `pending` and
  `processing` rows, and retention now deletes delivered ones.
- An execution's log reads in write order, and records "execution submitted"
  when the run is created and "execution started" once, on its first
  activation.

### Schedules

- A start with a cron schedule is accepted (it was refused as unconfigured),
  five-field expressions are accepted, and each scheduled run's workflow id is
  `<schedule id>@<fire time>`.

### Security

- An API key with no owner is refused on a deployment that has organizations,
  unless it delegates.

### Gateway

- `--orchestrator-url` / `ORCHESTRATOR_URL` names the orchestrator the gateway
  connects to, over `ORCHESTRATOR_ENDPOINT`. It was printed and then ignored.
- The gateway's workflow event handler is gone, with
  `ORCHESTRATOR_EVENT_STREAM_ENABLED`, `ORCHESTRATOR_EVENT_RECONNECT_DELAY` and
  the `event_stream_enabled` field of the system configuration response. It
  listened on an event bus nothing published to, so it never ran; had it run,
  it would have written run statuses outside the engine. The two variables
  are now ignored.

### Tooling

- The CLI moved to its own repository, github.com/orcher-io/cli.

### Polls for several items

- `PollWorkflowExecutions` and `PollTaskExecutions` hand out up to
  `max_items` activations or tasks in one poll, at most 16, each claimed as a
  poll for one claims it. Workers on sdk-core 0.19 and later use them; older
  workers keep polling for one item and are unaffected.
- A workflow poll with a zero `poll_timeout` now looks for work once before
  answering. It used to answer empty without looking.

### Heartbeats for several tasks

- `RecordTaskHeartbeats` records the heartbeats of several running tasks in
  one call, two statements per database however many it carries, and answers
  each: recorded with its cancel flag, or refused with the status a single
  heartbeat would get. Workers on sdk-core 0.19 and later send the heartbeats
  due together this way; older workers send one call per task as before.
