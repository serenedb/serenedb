# app

The process around the database. `main` chooses a command, `cli` reads its options, and `init`, `lifecycle`, `signals` and `lockfile` are about starting and stopping. `embedded` runs the database inside another command, the shell for example. `job_scheduler` runs the jobs that CREATE JOB defines, and `metrics` counts what the process does.

| Directory | What is in it |
|---|---|
| `docs` | the documentation built into the binary, and the search in it |
| `docs/builder` | makes the index of that documentation while the binary is built |
