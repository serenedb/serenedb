# replication

CREATE SUBSCRIPTION: receiving the changes of a PostgreSQL publication and applying them to our tables. `subscription_engine` keeps the subscriptions running, `publisher_session` talks to the publisher, `sync_session` copies a table before its changes follow, and `pgoutput` reads the messages.

The connection itself is PostgreSQL's protocol in `server/network/pg`; reading a PostgreSQL table without copying it is `server/remote/postgres`.
