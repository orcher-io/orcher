- **A task's start-to-close timeout now ends the attempt when it runs out,
  not up to 10 seconds later.** The engine used to find a task past its
  start-to-close timeout only at the timeout watcher's next check (every
  5 seconds by default) and after a 5-second grace, so an attempt that
  finished a few seconds after its timeout often still counted. Now an
  attempt started by an engine of this release is timed out within moments
  of its timeout and, under its retry policy, run again. Give each task a
  start-to-close timeout with room above its longest expected run. Heartbeat
  timeouts keep the grace.
