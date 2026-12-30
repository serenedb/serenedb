"""cases.py <binary>: makes run/cases-data with the second reader's tables (six/cache/pz.sql, pc.sql, ps.sql) and mine for the rule; six/countfirst/sql/cases.tsv holds the statements"""
import sys, re; from lib import *
D = f'{HERE}/run/cases-data'; s = Server(os.path.abspath(sys.argv[1]), 8, {}, data=None, name='cases'); C = f'{HERE}/cache/'
for f in ('pz.sql', 'pc.sql', 'ps.sql'):
    for q in open(C + f).read().split(';'):
        q = re.sub(r"md5\(h::text\) \|\| .*?md5\(\(h \+ 4\)::text\)", "''", q.strip())
        if q and not q.startswith('SET'): s.c.q(q)
h = lambda x: f'(hash(i * 7919 + {x}) >> 1)'
cols = ', '.join(f"(CASE WHEN {h(n)} % 100 < {p} THEN {h(n + 1000)} % {n} ELSE {h(p + 2000)} END)::BIGINT AS f{n}_{p}" for n in (100, 1000, 10000) for p in (25, 50, 65, 80))
s.c.q(f"CREATE TABLE fr WITH (compaction_interval = 0) AS SELECT {cols}, ({h(1)} % 1000)::INTEGER AS v, ({h(2)} % 100000)::INTEGER AS w, ({h(3)} % 7)::SMALLINT AS x, ({h(4)} % 100)::INTEGER AS f FROM range(6000000) r(i)"); s.c.q('VACUUM (FLUSH_TABLE) fr')
print([(t, s.c.q(f'SELECT count(*) FROM {t}')[0][0]) for t in ('pz', 'pc', 't2', 't4', 't10', 't20', 'fr')])
s.p.terminate(); s.p.wait(); shutil.rmtree(D, ignore_errors=True); os.rename(s.dir, D); open(D + '/no-hits', 'w').close()
with open(HERE + '/sql/cases.tsv', 'w') as o:
    for f in ('pz.tsv', 'pf.tsv', 'ps.tsv'):
        for l in open(C + f):
            if '\t' in l and ' FROM pc GROUP' not in l: o.write(l)
    for n in (100, 1000, 10000):
        for p in (25, 50, 65, 80):
            k = f'f{n}_{p}'
            for name, what, where in (('', '', ''), (' +3', ', sum(v), avg(w), max(x)', ''), (' f', '', ' WHERE f < 30')): o.write(f'{k}{name}\tSELECT {k}, count(*) c{what} FROM fr{where} GROUP BY {k} ORDER BY c DESC LIMIT 10\n')
