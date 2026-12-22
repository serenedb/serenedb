# session

One client and what it has: its connection, prepared statements, settings, open transaction and results. `client_context` holds all of it and is passed to nearly everything a query calls. What all clients share is in `server/database`.

| Directory | What is in it |
|---|---|
| `profiler` | what a query spent its time on |
| `progress` | how far a query is, and showing it |
| `result` | the result of a query, streamed or kept, and as a table on the screen |
| `settings` | settings: their values, scopes and changes |
| `settings/specs` | the settings themselves, one file per module; the build generates their classes |
| `transaction` | a transaction over all databases it touches |
