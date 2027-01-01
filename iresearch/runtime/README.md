# runtime

What a running program has once, and what one query has of its own. Other code takes the part it needs (the buffer manager, the scheduler, a file system), never all of it to look something up in.

`runtime` is the process: its files, memory, threads, caches and log. `client_context` is one query's side of it: whether it was cancelled, the memory it may use, its threads and settings; a program that uses the library makes one per query. The server's connection, `server/session/connection_context`, derives from it and adds the transaction, the catalog and running SQL. `config` and `client_config` are the configuration of the two, and `settings.json` lists the settings of the library, from which the build generates their classes.

| Directory | What is in it |
|---|---|
| `log` | where the log goes: memory, a file, the terminal |
