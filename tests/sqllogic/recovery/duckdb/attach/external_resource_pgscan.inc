# The PostgreSQL fixture supplies a real catalog endpoint without loading Quack.
# Callback connections need the full function name to reach this test's database (#3569).
statement ok
CREATE MACRO provision(p) AS TABLE SELECT MAP {'id': 'r1'} AS handle;

statement ok
CREATE MACRO ready(h) AS TABLE SELECT 'ready' AS state,
    MAP {'uri': 'host=${PGHOST} port=${PGPORT} user=${PGUSER} dbname=postgres', 'attached_db_type': 'postgres', 'connect_display': 'fixture'} AS result;

statement ok
CREATE MACRO destroy(h) AS TABLE SELECT 'gone' AS status;

statement ok
CALL register_external_resource_type('postgres@local', kind := 'catalog',
    create_function := '${__DATABASE__}.public.provision', status_function := '${__DATABASE__}.public.ready',
    destroy_function := '${__DATABASE__}.public.destroy');
