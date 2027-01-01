# session

One client and what it has: its connection, prepared statements, settings and results. `connection_context` holds all of it and runs its statements; it derives from `iresearch/runtime/client_context`, which is what the code below SQL needs of a query. The transaction and what it sees are in `server/catalog`.

| Directory | What is in it |
|---|---|
| `profiler` | what a query spent its time on |
| `progress` | how far a query is, and showing it |
| `result` | the result of a query, streamed or kept, and as a table on the screen |
| `settings` | what SQL does with settings: SHOW, SET, RESET, their scopes, and who may change them |
| `settings/specs` | the settings themselves, one file per module; the build generates their classes |
