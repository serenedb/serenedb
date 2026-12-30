"""begins.py <binary>: makes run/begins-data, 6M rows each: b10 and b20, whose first 10 and 20% of the rows have keys that are all different, the others one of 10, 100, 1000, 10000 or 100000 keys (k..: BIGINT, t..: text); and sql/begins.tsv"""
import sys; from lib import *
D = f'{HERE}/run/begins-data'; s = Server(os.path.abspath(sys.argv[1]), 8, {}, data=None, name='begins'); N = 6000000
K = (10, 100, 1000, 10000, 100000); T = (10, 1000, 100000)
for p in (10, 20):
    key = lambda k: f'(CASE WHEN i < {N * p // 100} THEN hash(i) >> 2 ELSE hash(i + 7) % {k} END)'
    s.c.q(f'CREATE TABLE b{p} WITH (compaction_interval = 0) AS SELECT ' + ', '.join(f'{key(k)}::bigint AS k{k}' for k in K) + ', ' + ', '.join(f"'https://example.com/pages/' || {key(k)} AS t{k}" for k in T) + f', (hash(i + 13) % 100000)::int AS v, (hash(i + 17) % 1000)::int AS w FROM range({N}) r(i)')
    s.c.q(f'VACUUM (FLUSH_TABLE) b{p}'); print(p, s.c.q(f'SELECT count(*), count(DISTINCT k10), count(DISTINCT k100000) FROM b{p}'), flush=True)
s.p.terminate(); s.p.wait(); shutil.rmtree(D, ignore_errors=True); shutil.move(s.dir, D); open(D + '/no-hits', 'w').close()
with open(HERE + '/sql/begins.tsv', 'w') as o:
    for p in (10, 20):
        for c in [f'k{k}' for k in K] + [f't{k}' for k in T]:
            for l in (10, 1000):
                for a, more in (('', ''), (' +3', ', sum(v), min(w), max(v)')):
                    if l == 1000 and a: continue
                    o.write(f'b{p} {c} {l}{a}\tSELECT {c}, count(*) c{more} FROM b{p} GROUP BY {c} ORDER BY c DESC LIMIT {l}\n')
