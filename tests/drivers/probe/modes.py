"""modes.py <data dir> <threads,...> <runs> <queries, or a tsv file> <name=binary[;ENV=value;...]>...: time and CPU of each query for every mode; one server at a time, CPUs 0..n-1; answers are compared by their counts"""
import re, sys; from lib import *
def ranks(rows, column):
    v = [r[column] for r in rows]
    try: v = [float(x) for x in v]
    except (TypeError, ValueError): v = [str(x) for x in v]
    return v, all(x >= y for x, y in zip(v, v[1:])) or all(x <= y for x, y in zip(v, v[1:]))
def top_level(sql, word, start=0):
    depth = quote = 0
    for i in range(start, len(sql)):
        c = sql[i]
        if c == "'": quote ^= 1
        if quote: continue
        depth += (c == '(') - (c == ')')
        if depth == 0 and sql.startswith(word, i): return i
    return -1
def split_list(text):
    out, depth, quote, last = [], 0, 0, 0
    for i, c in enumerate(text):
        if c == "'": quote ^= 1
        if quote: continue
        depth += (c == '(') - (c == ')')
        if c == ',' and depth == 0: out.append(text[last:i]); last = i + 1
    return [x.strip() for x in out + [text[last:]]]
def with_order(sql):
    """the statement with its ORDER BY expressions as last columns, and how many they are; None without an order"""
    sql = ' '.join(sql.rstrip('; \n').split()); o, f = top_level(sql, ' ORDER BY '), top_level(sql, ' FROM ')
    if o < 0 or f < 0: return None
    e = max(top_level(sql, ' LIMIT ', o), -1); order = [re.sub(r'(?i)( (asc|desc))?( nulls (first|last))?$', '', x) for x in split_list(sql[o + 10:e if e > 0 else len(sql)])]
    return sql[:f] + ''.join(', ' + x for x in order) + sql[f:], len(order)
def compared(sql, a, b):
    if sorted(map(str, a)) == sorted(map(str, b)): return ''
    if len(a) != len(b): return f'WRONG, {len(b)} rows instead of {len(a)}'
    if 'LIMIT' in sql and 'ORDER BY' not in sql: return 'other rows of a LIMIT without order'
    if any(ranks(a, c)[1] and ranks(a, c)[0] == ranks(b, c)[0] for c in range(len(a[0]))): return 'other ties'
    return 'WRONG, other values'
data, threads, runs, what = sys.argv[1], [int(x) for x in sys.argv[2].split(',')], int(sys.argv[3]), sys.argv[4]
if os.path.exists(what): Q = [l.rstrip('\n').split('\t') for l in open(what) if l.strip() and not l.startswith('#')]
else: Q = [(k, QUERIES[k]) for k in what.split(',')]
WARM = int(os.environ.get('WARM', '2')); SEEN = {}; ROUNDS = int(os.environ.get('ROUNDS', '2')); INSIDE = os.environ.get('PLAIN') is None
for n in threads:
    T, C, A = {}, {}, {}
    names = [a.split('=', 1)[0] for a in sys.argv[5:]]
    for r in range(ROUNDS):
        for a in (sys.argv[5:] if r % 2 == 0 else sys.argv[:4:-1]):
            name, b = a.split('=', 1); b, *env = b.split(';')
            s = Server(os.path.abspath(b), n, dict(x.split('=', 1) for x in env), data=data, name=name, cpus=f'0-{n - 1}')
            for k, q in Q:
                [s.c.q(q) for _ in range(WARM)]; c = cpu(s.pid); v = [s.c.t(q) for _ in range(runs)]
                C.setdefault((k, name), []).append((cpu(s.pid) - c) / runs); T.setdefault((k, name), []).extend(x[0] for x in v); A[k, name] = v[-1][1]; os.makedirs('results', exist_ok=True); print(what, n, k, name, *(f'{x[0]:.3f}' for x in v), sep='\t', file=open('results/times.tsv', 'a'))
                if 'RULE_LOG=1' in env:
                    L = [l for l in open(s.log, errors='replace') if l.startswith('seen ')]
                    if len(L) > SEEN.get(s.log, 0): os.makedirs('results', exist_ok=True); print(what, n, k, L[-1].strip(), sep='\t', file=open('results/seen.tsv', 'a'))
                    SEEN[s.log] = len(L)
            s.stop()
    print(f'=== {n} threads, median ms (CPU ms)', flush=True)
    print(f'{"":28s}' + ''.join(f'{x:>20s}' for x in names))
    doubtful = []
    for k, q in Q:
        l = f'{k[:28]:28s}'
        for x in names: l += f'{S.median(T[k, x]):11.2f} ({S.median(C[k, x]):6.0f})'
        for x in names[1:]:
            if d := compared(q, A[k, names[0]], A[k, x]):
                l += f'  {x}: {d}'
                if d == 'WRONG, other values' and with_order(q): doubtful.append((k, q))
        print(l, flush=True)
    if doubtful:
        O = {}
        for a in sys.argv[5:]:
            name, b = a.split('=', 1); b, *env = b.split(';'); s = Server(os.path.abspath(b), n, dict(x.split('=', 1) for x in env), data=data, name=name, cpus=f'0-{n - 1}')
            for k, q in dict(doubtful).items():
                e, m = with_order(q)
                try: O[k, name] = [x[-m:] for x in s.c.q(e)]
                except RuntimeError as x: O[k, name] = str(x)[:200]
            s.stop()
        for k in dict(doubtful):
            for x in names[1:]: print(f'{k}: ordered by {O[k, names[0]]}' if x == names[1] else '', f'{x}: ' + ('other ties, the values it is ordered by are the same' if O[k, x] == O[k, names[0]] and isinstance(O[k, x], list) else f'WRONG, ordered by {O[k, x]}'), flush=True)
