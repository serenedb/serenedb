import random
import sys
from pathlib import Path

import es_ingest
import psycopg2


def check(server, kind):
    rng = random.Random(3951)
    values = rng.sample(range(1, 1500000), 16384)
    if kind == 'int':
        schema = 'id INTEGER PRIMARY KEY'
        values = [(v,) for v in values]
    elif kind == 'text':
        schema = 'id TEXT PRIMARY KEY'
        values = [('prefix-' + str(v) + '-' + 'x' * (v % 40),) for v in values]
    else:
        schema = 'id INTEGER, suffix INTEGER, PRIMARY KEY (id, suffix)'
        values = [(v % 7, v) for v in values]
    conn = server.connect()
    cur = conn.cursor()

    def insert(rows):
        body = ','.join(cur.mogrify('%s', (v,)).decode() for v in rows)
        cur.execute('INSERT INTO test_keys VALUES ' + body)
        assert cur.rowcount == len(rows)

    cur.execute(f'CREATE TABLE test_keys ({schema})')
    for i in range(0, 8192, 512):
        insert(values[i:i+512])
    field = 'suffix' if kind == 'composite' else 'id'
    cur.execute(f'DELETE FROM test_keys WHERE {field} IN (' +
                ','.join(cur.mogrify('%s', (v[-1],)).decode() for v in values[:2048:7]) + ')')
    cur.execute('SELECT * FROM test_keys')
    live = sorted(cur.fetchall())
    assert 0 < len(live) < 8192
    available = sorted(set(values) - set(live))
    count = 0
    observed = []
    for flush in (False, True):
        if flush:
            cur.execute('VACUUM (FLUSH_TABLE) test_keys')
        for width in (2, 3, 32, 127, 500, 1024, 2047, 2048, 2049):
            for mode in ('fresh', 'live', 'repeated', 'several'):
                batch = rng.sample(available, width)
                if mode == 'live':
                    batch[-1] = rng.choice(live)
                if mode == 'repeated':
                    batch[-1] = batch[0]
                if mode == 'several':
                    n = min(width, 10)
                    batch[:n] = rng.sample(live, n)
                rng.shuffle(batch)
                cur.execute('BEGIN')
                try:
                    insert(batch)
                    assert mode == 'fresh'
                    cur.execute('SELECT count(*) FROM test_keys')
                    assert cur.fetchone()[0] == len(live) + width
                    observed.append('ok')
                except psycopg2.Error as exc:
                    assert mode != 'fresh' and exc.pgcode == '23505', (kind, width, mode, exc)
                    observed.append(exc.diag.message_detail)
                finally:
                    cur.execute('ROLLBACK')
                count += 1
        cur.execute('SELECT * FROM test_keys')
        assert sorted(cur.fetchall()) == live
    cur.execute('DROP TABLE test_keys')
    conn.close()
    print(kind, count, 'cases,', len(live), 'live keys preserved', flush=True)
    return observed


def run(tag):
    server = es_ingest.Server(str(Path(tag+'-bin/serened').absolute()))
    try:
        return {k:check(server,k) for k in ('int','text','composite')}
    finally:
        server.stop()


base, trial = sys.argv[1:]
expected = run(base)
actual = run(trial)
for kind in expected:
    for i, (a, b) in enumerate(zip(expected[kind], actual[kind], strict=True)):
        assert a == b, (kind, i, a, b)
print(sum(map(len, actual.values())), 'matched')
