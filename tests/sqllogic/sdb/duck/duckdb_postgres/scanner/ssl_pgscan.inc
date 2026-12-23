control substitution on

# description: Connection with SSL

# The subscription test enables TLS on the PostgreSQL service. The scanner needs a separate copy of the cars fixture.
statement ok
ATTACH 'host=${PGHOST} port=${PGPORT} user=${PGUSER} dbname=postgres' AS pg_admin_${__DATABASE__} (TYPE POSTGRES);

statement ok
CALL postgres_execute('pg_admin_${__DATABASE__}', 'CREATE DATABASE ssl_${__DATABASE__} TEMPLATE postgresscanner', use_transaction = false);

statement ok
DETACH pg_admin_${__DATABASE__};

statement ok
ATTACH 'host=${PGHOST} port=${PGPORT} user=${PGUSER} dbname=ssl_${__DATABASE__} sslmode=require' AS ssl_${__DATABASE__} (TYPE POSTGRES);

# Check encryption on the scanner connection itself before comparing the named columns in brand order.
query
SELECT * FROM postgres_query('ssl_${__DATABASE__}', 'SELECT ssl FROM pg_stat_ssl WHERE pid = pg_backend_pid()');
----
ssl
t

statement ok
USE ssl_${__DATABASE__};

query
SELECT * FROM cars ORDER BY brand;
----
brand	model	color
aston martin	db2	blue
bentley	mulsanne	gray
ferari	testarosa	red
ford	T	black

statement ok
USE ${__DATABASE__};

connection ssl_waiting
statement ok
CREATE TABLE ssl_waiting AS SELECT pg_backend_pid() AS pid;

connection ssl_waiting
statement async error
SELECT * FROM postgres_query('ssl_${__DATABASE__}', 'SELECT pg_sleep(60 * ${SDB_SLOWDOWN})');
----
db error: ERROR: canceling statement due to user request


query ok retry 40 backoff 250ms
SELECT * FROM postgres_query('ssl_${__DATABASE__}', 'SELECT count(*) AS encrypted_waits FROM pg_stat_activity JOIN pg_stat_ssl USING (pid) WHERE ssl AND datname = current_database() AND wait_event = ''PgSleep''');
----
encrypted_waits
1

query
SELECT pg_cancel_backend(pid) AS canceled FROM ssl_waiting;
----
canceled
t

query ok retry 40 backoff 250ms
SELECT * FROM postgres_query('ssl_${__DATABASE__}', 'SELECT count(*) AS encrypted_waits FROM pg_stat_activity JOIN pg_stat_ssl USING (pid) WHERE ssl AND datname = current_database() AND wait_event = ''PgSleep''');
----
encrypted_waits
0

connection ssl_waiting
wait

statement ok
DETACH ssl_${__DATABASE__};
