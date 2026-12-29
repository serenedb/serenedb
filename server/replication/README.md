# replication

CREATE SUBSCRIPTION: receiving the changes of a PostgreSQL publication and applying them to our tables. `subscription_engine` keeps the subscriptions running, `publisher_session` talks to the publisher, and `sync_session` copies a table before its changes follow. `pgoutput` reads the messages, `change_batch` collects them, and `apply_session` applies them.

The connection itself is PostgreSQL's protocol in `server/network/pg`; reading a PostgreSQL table without copying it is `server/remote/postgres`.
