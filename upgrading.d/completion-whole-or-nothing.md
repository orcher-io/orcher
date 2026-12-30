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
