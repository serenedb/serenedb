import sys
from contextlib import closing
from pathlib import Path

import es_ingest
import psycopg2


def check(server, datatype, expression):
    with closing(server.connect()) as conn, conn.cursor() as cur:
        cur.execute(f'CREATE TABLE split_keys (id {datatype} PRIMARY KEY)')
        cur.execute(f'INSERT INTO split_keys SELECT {expression} FROM range(0, 400000, 2) t(i)')
        cur.execute(f'DELETE FROM split_keys WHERE id IN (SELECT {expression} FROM range(0, 400000, 10) t(i))')
        outcomes = []
        for flush in (False, True):
            if flush:
                cur.execute('VACUUM (FLUSH_TABLE) split_keys')
            for name, where in [
                ('fresh', 'i % 2 = 1 OR i % 10 = 0'),
                ('last', 'i % 2 = 1 OR i = 399998'),
                ('several', 'i % 2 = 1 OR i IN (16, 200004, 399998)'),
                ('repeat', 'i % 2 = 1'),
            ]:
                values = f'SELECT {expression} AS id FROM range(400000) t(i) WHERE {where}'
                if name == 'repeat':
                    values += f' UNION ALL SELECT {expression} FROM range(200001, 200002) t(i)'
                cur.execute('BEGIN')
                try:
                    cur.execute('INSERT INTO split_keys ' + values)
                    assert name == 'fresh' and cur.rowcount == 240000
                    cur.execute('SELECT count(*) FROM split_keys')
                    assert cur.fetchone() == (400000,)
                    outcomes.append('ok')
                except psycopg2.Error as exc:
                    assert name != 'fresh' and exc.pgcode == '23505', (name, exc)
                    assert exc.diag.message_detail
                    outcomes.append(exc.diag.message_detail)
                finally:
                    cur.execute('ROLLBACK')
                cur.execute('SELECT count(*) FROM split_keys')
                assert cur.fetchone() == (160000,)
        cur.execute('DROP TABLE split_keys')
    return outcomes


def run(tag):
    server = es_ingest.Server(str(Path(tag+'-bin/serened').absolute()))
    try:
        results = check(server, 'INTEGER', 'i::INTEGER') + check(server, 'TEXT', "'doc-' || i::VARCHAR")
        print(tag, results, flush=True)
        return results
    finally:
        server.stop()


expected = run('worker')
for trial in sys.argv[1:]:
    assert run(trial) == expected
    print(trial, len(expected), 'matched')
