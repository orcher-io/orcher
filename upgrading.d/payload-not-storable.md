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
