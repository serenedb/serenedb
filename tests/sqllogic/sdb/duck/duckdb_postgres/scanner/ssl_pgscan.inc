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

statement ok
DETACH ssl_${__DATABASE__};
