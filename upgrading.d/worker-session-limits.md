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
