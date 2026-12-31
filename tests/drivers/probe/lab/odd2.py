"""odd2.py <program> <main> <seed> <seconds>: tables as in odd.py (row groups that end at odd rows, habits that change in stretches), with more types, a word index and rows not flushed yet; statements odd.py lacks: searches with column filters, filters over two columns or with a division, filters from joins, semi joins, CTEs with several readers, samples, prepared statements. Compared with main, each statement twice"""
import os,random,shutil,sys,tempfile,time
F=os.path.dirname(os.path.abspath(__file__)); sys.path.insert(0,F)
from lab import Server
prog,ref,seed,secs=sys.argv[1],sys.argv[2],int(sys.argv[3]),float(sys.argv[4]); STATEMENTS=int(os.environ.get('STATEMENTS','120')); end=time.time()+secs; n=bad=tables=err=0; one=int(os.environ.get('ONE','0'))
KIND={'v':'BIGINT','k1':'INTEGER','k2':'BIGINT','s1':'SMALLINT','d1':'DOUBLE','m1':'DECIMAL(9,2)','m2':'DECIMAL(30,3)','g1':'DATE','b1':'BOOLEAN','y1':'UUID','t1':'TIMESTAMP','c1':'INTEGER','n1':'INTEGER','p':'INTEGER','x':'TEXT','f':'INTEGER','w':'TEXT'}
KEYS=['k1','k1','k2','k2','s1','d1','m1','m2','g1','b1','y1','t1','c1','n1','x','p']
def columns(r):
    lengths=[1,1,1,2,2,3] if r.focus else r.choice([[1,1,2,2,3],[2,3,5,9],[9,40,300],[300,2048,5000,20000]]); S=lambda lo,hi: int(2**r.uniform(lo,hi))|1
    def runs(most):
        s=S(8,15); l=[r.choice(lengths) for _ in range(4)]; return f"(hash(i // {s} * 31 + (i % {s}) // (CASE hash(i // {s} + {r.randrange(99)}) % 4 WHEN 0 THEN {l[0]} WHEN 1 THEN {l[1]} WHEN 2 THEN {l[2]} ELSE {l[3]} END) + {r.randrange(9)}) % {most})"
    null=lambda e: f"CASE WHEN hash(i // {S(1,13)} + {r.randrange(99)}) % {r.choice([4,9,50])} <> 1 THEN {e} END" if r.random()<.3 else e
    few=r.choice([5,40,400])
    e={'v':'i','k1':null(runs(r.choice([50,3000,2000000000]))+'::INTEGER'),'k2':null(runs(r.choice([50,3000,2000000000]))+'::BIGINT'),'s1':null(runs(3000)+'::SMALLINT'),'d1':null(runs(5000)+'::DOUBLE / 8'),'m1':null('('+runs(90000)+'::INTEGER / 100.0)::DECIMAL(9,2)'),'m2':null(f"({runs(1000)}::DECIMAL(30,3) * {r.choice(['1','1000000000000000000000'])})::DECIMAL(30,3)"),'g1':null(f"DATE '2020-01-01' + {runs(2000)}::INTEGER"),'b1':null(runs(2)+'::INTEGER = 1'),
      'y1':null(f"md5({runs(500)}::TEXT)::UUID"),'t1':null(f"TIMESTAMP '2020-01-01' + {runs(4000)}::INTEGER * INTERVAL 7 SECOND"),'c1':f"(hash(i // {S(6,15)} + 7) % {few})::INTEGER",'n1':f"CASE WHEN hash(i // {S(5,14)} + 3) % 6 <> 1 THEN (hash(i // {r.choice([1,3,20])}) % 100)::INTEGER END",'p':'(hash(i + 4) % 100)::INTEGER','x':f"'text ' || (hash(i // {S(1,9)}) % {r.choice([30,100000])})",
      'f':f"(CASE WHEN hash(i // {S(9,14)} + 11) % {r.choice([2,3,5])} = 0 THEN hash(i) % {r.choice([30,300,900,3000])} = 0 WHEN hash(i // {S(9,14)} + 11) % 7 = 1 THEN hash(i // {r.choice([5,10,60])}) % 3 = 0 ELSE false END)::INTEGER",
      'w':f"concat_ws(' ', 'base', CASE WHEN hash(i // {S(6,13)} + 21) % 4 = 0 THEN 'some' END, CASE WHEN hash(i * 7) % 97 = 0 THEN 'rare' END, CASE WHEN hash(i // {S(9,13)} + 5) % 3 = 0 AND hash(i) % {r.choice([2,30,500])} = 0 THEN 'mixed' END)"}
    return [e[c] for c in KIND]
def value(r,c):
    return {'k1':lambda: r.choice([r.randrange(50),r.randrange(2000000000)]),'k2':lambda: r.choice([r.randrange(50),r.randrange(2000000000)]),'s1':lambda: r.randrange(3000),'d1':lambda: r.randrange(5000)/8,'m1':lambda: r.randrange(90000)/100,'m2':lambda: f"{r.randrange(1000)}{r.choice(['','000000000000000000000'])}::DECIMAL(30,3)",'g1':lambda: f"(DATE '2020-01-01' + {r.randrange(2000)})",'t1':lambda: f"(TIMESTAMP '2020-01-01' + {r.randrange(4000)} * INTERVAL 7 SECOND)",'b1':lambda: r.choice(['true','false']),'y1':lambda: f"md5('{r.randrange(500)}')::UUID",
      'c1':lambda: r.randrange(40),'n1':lambda: r.randrange(100),'p':lambda: r.randrange(100),'x':lambda: "'text %d'"%r.randrange(100000)}[c]()
def one_filter(r):
    u=r.random()
    if u<.25: return 'f = 1'
    if u<.38: return r.choice(['k1 < k2','p + c1 > 60','k1 % 7 = p % 7','c1 = p % 40','n1 < c1','k2 - k1 > 1000'])
    if u<.5: return r.choice([f'1000000 / (p + 1) > {r.choice([20000,100000])}',f'1000000 / (c1 + 1) < {r.choice([50000,500000])}',f'100 / (n1 + 1) >= {r.randrange(1,30)}'])
    c=r.choice(KEYS); a=value(r,c); b=value(r,c); k=r.choice(['=','=','<','>=','between','in','or','null','<>','notnull'])
    if k in ('=','<','>=','<>'): return f'{c} {k} {a}'
    if k=='between': return f'{c} BETWEEN {a} AND {b}' if c in ('b1','y1') or str(a)<str(b) else f'{c} BETWEEN {b} AND {a}'
    if k=='in': return f"{c} IN ({', '.join(str(value(r,c)) for _ in range(r.choice([2,4,20])))})"
    if k=='or': return f'({c} < {a} OR {c} = {b})'
    return f'({c} IS NULL OR {c} < {b})' if k=='null' else f'{c} IS NOT NULL'
def search(r):
    t=lambda: r.choice(["'some'","'rare'","'mixed'","'base'","'some'","'mixed'"]); return r.choice([f'w @@ {t()}',f'w @@ {t()}',f'(w @@ {t()} OR w @@ {t()})',f'(w @@ {t()} AND w @@ {t()})',f"(w @@ 'base' AND NOT w @@ {t()})"])
def where(r,index):
    if r.focus and r.random()<.4: return ' WHERE f = 1'
    w=[one_filter(r) for _ in range(r.choice([0,1,1,1,2,2,3,4]))]
    if index and r.random()<.6: w.insert(0,search(r))
    return ' WHERE '+' AND '.join(w) if w else ''
def statement(r,index):
    sharp=r.focus and r.random()<.6; a,b,c=r.sample(KEYS[1:2]+KEYS[3:12] if sharp else sorted(set(KEYS)),3); w=(' WHERE f = 1' if r.random()<.7 else f' WHERE f = 1 AND {one_filter(r)}') if sharp and r.random()<.85 else where(r,index); q=r.choice(['two','two','two','one','one','cd','minmax','join','semi','cte','prepared']) if sharp else r.choice(['two','two','one','cd','minmax','count','count','sum','sum','join','join','semi','semi','anti','cte','sample','prepared','first','firstv','groups','having','union','exists','bools'])
    H=lambda *k: 'count(*), '+f"bit_xor(hash({', '.join(k)}))"; more=w or ' WHERE true'
    return {'two':f'SELECT {H("a","b")} FROM (SELECT DISTINCT {a} AS a, {b} AS b FROM o{w}) q','one':f'SELECT {H("a")} FROM (SELECT DISTINCT {a} AS a FROM o{w}) q','cd':f'SELECT count(DISTINCT {a}), count(DISTINCT {b}) FROM o{w}','minmax':f'SELECT min({a}), max({b}), max({c}) FROM o{w}',
      'count':f'SELECT count(*), count({a}) FROM o{w}','sum':f'SELECT count(*), sum(v), bit_xor(hash({a}, {b})) FROM o{w}',
      'join':f'SELECT {H("a","b")} FROM (SELECT DISTINCT o.{a} AS a, o.{b} AS b FROM o JOIN little l ON l.z = o.c1{w}) q','semi':f'SELECT {H("a")} FROM (SELECT DISTINCT {a} AS a FROM o{more} AND {r.choice(["c1","p"])} IN (SELECT z FROM little WHERE z % {r.choice([1,2,5])} = 0)) q',
      'anti':f'SELECT count(*), sum(z) FROM little WHERE z NOT IN (SELECT c1 FROM o{w})','exists':f'SELECT count(*), sum(z) FROM little l WHERE EXISTS (SELECT 1 FROM o{more} AND o.{r.choice(["c1","p","n1"])} = l.z)',
      'cte':f'WITH r AS (SELECT {a} AS a, {b} AS b FROM o{w}) SELECT (SELECT count(DISTINCT a) FROM r), (SELECT max(b) FROM r), (SELECT count(*) FROM (SELECT DISTINCT a, b FROM r) q)','sample':f'SELECT {H("a")} FROM (SELECT DISTINCT {a} AS a FROM o TABLESAMPLE BERNOULLI (100){where(r,False)}) q',
      'prepared':f'EXECUTE few({r.choice([1,1,0])}, {r.randrange(60)})','first':f'SELECT DISTINCT {a} FROM o{w} ORDER BY {a} LIMIT {r.choice([1,20,1000])}','firstv':f'SELECT v, {a} FROM o{w} ORDER BY v {r.choice(["","DESC"])} LIMIT {r.choice([1,20,3000])}','groups':f'SELECT {H("a","n")}, sum(n) FROM (SELECT {a} AS a, count(*) AS n FROM o{w} GROUP BY 1) q',
      'having':f'SELECT {H("a","m")} FROM (SELECT {a} AS a, max({b}) AS m FROM o{w} GROUP BY 1 HAVING min({b}) IS NOT NULL) q','union':f'SELECT {H("a")} FROM (SELECT {a} AS a FROM o{w} UNION SELECT {a} FROM o{where(r,index)}) q','bools':f'SELECT bool_or({a} IS NULL), bool_and(p < 200), min({b}) FROM o{w}'}[q]
def ask(s,q):
    try: x=s.query(q)[1]; return x if 'ORDER BY' in q else sorted(x,key=str)
    except RuntimeError as e: return 'error '+str(e)[:160]
def table(r,servers,log):
    cols=columns(r); index=r.random()<.6; group=r.choice([8192,16384,16384,30720]) if r.focus else r.choice([2048,4096,8192,16384,16384,30720]); codec=lambda c: ' USING COMPRESSION rle' if r.focus and c in KEYS[:12] else ' USING COMPRESSION '+r.choice(['rle']*4+['uncompressed']) if c in KEYS[:12] and r.random()<.75 else ''
    D=[f"CREATE TABLE o ({', '.join(f'{c} {t}{codec(c)}'+(' PRIMARY KEY' if c=='v' and index else '') for c,t in KIND.items())}) WITH (compaction_interval = 0, row_group_size = {group})",'CREATE TABLE little (z INTEGER)','INSERT INTO little SELECT i * 3 FROM generate_series(0, 20) t(i)']; at=1
    if index: D+=['CREATE TEXT SEARCH DICTIONARY words AS split_text() WITH (frequency, position)','CREATE INDEX oi ON o USING inverted (v, w words)']
    insert=lambda rows: f"INSERT INTO o SELECT {', '.join(cols)} FROM (SELECT unnest(generate_series({at}, {at+rows-1})) AS i)"
    for part in range(10 if r.focus else r.choice([2,4,8])):
        rows=group*r.randrange(0,3)+2048*r.randrange(2,group//2048+1)-r.choice([1,2,6,17,30,47]) if r.focus else max(1,r.choice([group*r.randrange(1,9)//2+r.randrange(1,group)-r.choice([1,6,17,40]),r.randrange(1,group*3),r.randrange(1,5000),2048*r.randrange(1,12)-r.choice([1,2,6,17,30,47])])); D.append(insert(rows)); at+=rows
        if r.random()<.7: D.append('VACUUM (FLUSH_TABLE) o')
    D.append('VACUUM (FLUSH_TABLE) o')
    if r.focus or r.random()<.7: D.append('VACUUM (COMPACT_TABLE) o')
    if r.random()<.35: D.append(f'DELETE FROM o WHERE {r.choice([f"v % {r.choice([7,900,20011])} = 3",f"v BETWEEN {at//3} AND {at//3+r.randrange(1,9000)}"])}'); D.append('VACUUM (FLUSH_TABLE) o')
    if r.random()<.35: D.append(f'UPDATE o SET {r.choice(["p = 99 - p","k1 = k1 + 1","c1 = c1 + 1, k2 = 5","m2 = 7, y1 = NULL","g1 = NULL, t1 = NULL"])} WHERE {r.choice([f"v % {r.choice([900,20011])} = 5",f"v BETWEEN {at//2} AND {at//2+r.randrange(1,3000)}"])}'); D.append('VACUUM (FLUSH_TABLE) o')
    if r.random()<.3: rows=r.choice([1,700,5000]); D.append(insert(rows)); at+=rows
    a,b=r.sample(['k1','k2','s1','g1','m2'],2); D.append(f'PREPARE few AS SELECT count(*), bit_xor(hash(a, b)) FROM (SELECT DISTINCT {a} AS a, {b} AS b FROM o WHERE f = $1::INTEGER AND p >= $2::INTEGER) q')
    log.extend(D)
    for d in D:
        for s in servers: s.query(d)
    return at,index
while time.time()<end:
    r=random.Random(seed); r.focus=seed%2==0; dirs=[tempfile.mkdtemp(prefix='run.',dir=os.environ['ODD_DIR']) for _ in range(2)]; servers=[]; log=[]; turn=-1; t=0; q=''
    try:
        servers=[Server(b,d,4,env={'UBSAN_OPTIONS':'print_stacktrace=1'}) for b,d in zip((ref,prog),dirs)]; rows,index=table(r,servers,log); tables+=1
        for turn in range(STATEMENTS):
            if time.time()>end+60: break
            q=statement(r,index); t=r.choice([1,1,1,4]); out=[]
            for s in servers: s.query(f'SET threads = {t}'); out.append(ask(s,q))
            out.append(ask(servers[1],q)); n+=1; e=[isinstance(x,str) for x in out]; err+=any(e)
            if all(e) and os.environ.get('SHOW'): print('ERROR',q,out[0],flush=True)
            if any(e) and 'LIMIT' in q: continue
            if e[0]!=e[1] or e[0]!=e[2] or (not any(e) and (out[0]!=out[1] or out[0]!=out[2])): bad+=1; print('DIFFERS seed',seed,'turn',turn,'rows',rows,'threads',t,q,'|',str(out[0])[:100],'|',str(out[1])[:100],'|',str(out[2])[:60],flush=True)
    except OSError:
        time.sleep(.5); bad+=1; print('CRASH seed',seed,'turn',turn,'threads',t,q,flush=True); open(F+f'/runs/odd2-crash-{seed}.sql','w').write(';\n'.join(log+[f'SET threads = {t}',q])+';\n')
        l=[x for x in open(F+f'/server-{os.getpid()}.log').read().split('\n') if 'assertion' in x or 'SIG' in x or '  @ ' in x]; print('   '+'\n   '.join(x[:230] for x in l[:12]),flush=True)
    except RuntimeError as x: print('SETUP seed',seed,str(x)[:300],flush=True)
    finally:
        for s in servers:
            try: s.p.kill(); s.p.wait()
            except Exception: pass
        for d in dirs: shutil.rmtree(d,ignore_errors=True)
    seed+=1
    if one: break
print(f'next seed {seed}: {tables} tables, {n} statements, {bad} bad, {err} with an error',flush=True)
