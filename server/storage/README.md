# storage

Our tables and indexes as the database sees them: which transaction sees which rows, keys and uniqueness, what is logged and how it is recovered, and when segments are merged or removed. A `store` is one index of `iresearch/index` with all of that around it. The segments themselves know nothing of transactions and the log.

| Directory | What is in it |
|---|---|
| `backup` | base backups and restoring them |
| `keys` | the keys of a row, uniqueness, foreign keys and checks |
| `log` | what a change of the rows writes to the log, and replaying it |
| `maintenance` | merging and removing segments in the background |
