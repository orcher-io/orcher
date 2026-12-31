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
