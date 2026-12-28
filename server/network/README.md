# network

The ways in over the network. The files outside the directories are what every protocol needs: accepting connections, TLS, reading and writing streams, and the threads that wait for sockets. Queries never run on those threads.

| Directory | What is in it |
|---|---|
| `auth` | who may log in and how: pg_hba, passwords, LDAP, RADIUS, OAuth |
| `http` | the HTTP server and client; an API is a directory with its routes and handlers |
| `http/es` | Elasticsearch's API |
| `http/mcp` | the Model Context Protocol, for language models |
| `http/otel` | receiving OpenTelemetry's logs, metrics and traces |
| `http/test` | an API for our tests |
| `io` | the threads that wait for sockets, and coroutines on them |
| `pg` | PostgreSQL's protocol, as a server and as a client |
