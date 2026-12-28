# app

The process around the database. `main` starts the command that `command` finds by name; the commands register themselves in `command_registry`. `server` is the server, whose options `process` reads, and `shell_commands` has the two of the shell. `init`, `lifecycle`, `signals` and `lockfile` are about starting and stopping, and `async_runtime` is the library's runtime with the server's threads for the network and for background work. `embedded` runs the database inside another command, the shell for example. `job_scheduler` runs the jobs that CREATE JOB defines, and `metrics` counts what the process does.

| Directory | What is in it |
|---|---|
| `docs` | the documentation built into the binary, and the search in it |
| `docs/builder` | makes the index of that documentation while the binary is built |
