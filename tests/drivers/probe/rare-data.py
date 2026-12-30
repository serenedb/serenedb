"""rare-data.py <binary>: run/rare-data, 20M rows: a hundred keys hold 80 to 99% of them, the other rows have keys of their own (k80 .. k99), and the same beside 50,000 keys (m80 .. m99)"""
import sys; from lib import *
os.environ.setdefault('MEMORY', '6000MB'); s = Server(os.path.abspath(sys.argv[1]), 16, {}, data=None, name='rare'); P = (80, 90, 93, 95, 98, 99); r = 'hash(i)::UBIGINT >> 2'
s.c.q('CREATE TABLE w WITH (compaction_interval = 0) AS SELECT ' + ', '.join(f'(CASE WHEN i % 1000 < {10 * p} THEN ({r}) % 100 ELSE {r} END)::BIGINT AS k{p}' for p in P) + ', ' + ', '.join(f'(CASE WHEN i % 1000 < {10 * p} THEN ({r}) % 100 ELSE 1000 + ({r}) % 50000 END)::BIGINT AS m{p}' for p in P) + ', (i % 1000)::INTEGER AS v FROM range(20000000) t(i)')
s.c.q('VACUUM (FLUSH_TABLE) w'); time.sleep(1); s.p.terminate(); s.p.wait(); shutil.rmtree('run/rare-data', ignore_errors=True); shutil.move(s.dir, 'run/rare-data'); open('run/rare-data/no-hits', 'w').close()
open('rare.tsv', 'w').write(''.join(f'{c}{p}{a}\tSELECT {c}{p}, count(*) AS c, sum(v){m} FROM w GROUP BY 1 ORDER BY c DESC LIMIT 10\n' for c in 'km' for p in P for a, m in (('', ''), (' +2', ', min(v), max(v)'))))
