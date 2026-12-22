# database

The running instance: `database` itself, the databases attached to it, its connections, and the configuration and errors that concern all of them. What belongs to one client is in `server/session`, what a database contains in `server/catalog`, and the process around the instance in `server/app`.

| Directory | What is in it |
|---|---|
| `files` | the file systems of the instance: which one a path means, compressed files, and what a statement may open |
| `logging` | the log a user queries with SQL; the process log is in `iresearch/utils/log` |
