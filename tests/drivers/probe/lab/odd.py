"""odd.py <program> <main> <seed> <seconds>: tables whose row groups and segments end at odd rows, columns whose habits change in stretches (runs of 1 to thousands, filters that let nothing pass for long and then everything), deleted and updated rows; random DISTINCT, GROUP BY, min, max and searches with zero to four filters, compared with main. A new table every STATEMENTS statements"""
import os,random,shutil,sys,tempfile,time
F=os.path.dirname(os.path.abspath(__file__)); sys.path.insert(0,F)
from lab import Server
prog,ref,seed,secs=sys.argv[1],sys.argv[2],int(sys.argv[3]),float(sys.argv[4]); STATEMENTS=int(os.environ.get('STATEMENTS','120')); end=time.time()+secs; n=bad=tables=err=0; one=int(os.environ.get('ONE','0'))
def columns(r):
    lengths=[1,1,1,2,2,3] if r.focus else [1,1,2,2,3,5,9,40,300,5000]
    S=lambda lo,hi: int(2**r.uniform(lo,hi))|1
    def runs(name,cast):
        s=S(8,15); l=[r.choice(lengths) for _ in range(4)]; return f"(hash(i // {s} * 31 + (i % {s}) // (CASE hash(i // {s} + {r.randrange(99)}) % 4 WHEN 0 THEN {l[0]} WHEN 1 THEN {l[1]} WHEN 2 THEN {l[2]} ELSE {l[3]} END) + {r.randrange(9)}) % {r.choice([50,3000,2000000000])}){cast} AS {name}"
    s1,s2,s3,s4=S(6,15),S(8,16),S(5,14),S(9,15); few=r.choice([5,40,400])
    return [runs('k1','::INTEGER'),runs('k2','::BIGINT'),runs('k3','::INTEGER'),
      f"(hash(i // {s1} + 7) % {few})::INTEGER AS c1", f"(CASE WHEN hash(i // {s2}) % {r.choice([3,9,40])} = 0 THEN hash(i // {r.choice([1,2,7,50])}) % 1000 ELSE 5000 + hash(i // {s3}) % 100 END)::INTEGER AS c2",
      f"(i // {s4} * 1000 + hash(i) % 900)::INTEGER AS c3", f"CASE WHEN hash(i // {s3} + 3) % 6 <> 1 THEN (hash(i // {r.choice([1,3,20])}) % 100)::INTEGER END AS n1", "(hash(i + 4) % 100)::INTEGER AS p", "(hash(i * 3) % 2000000000)::INTEGER AS u",
      f"'text ' || (hash(i // {S(1,9)}) % {r.choice([30,100000])}) AS x", "i AS v",
      f"(CASE WHEN hash(i // {S(9,14)} + 11) % {r.choice([2,3,5])} = 0 THEN hash(i) % {r.choice([30,300,900,3000])} = 0 WHEN hash(i // {S(9,14)} + 11) % 7 = 1 THEN hash(i // {r.choice([5,10,60])}) % 3 = 0 ELSE false END)::INTEGER AS f"]
def one_filter(r):
    c=r.choice(['f','f','f','f','c1','c1','c2','c2','c3','n1','p','k1','k2','k3','x','u'])
    if c=='f': return 'f = 1'
    val={'c1':lambda: r.randrange(40),'c2':lambda: r.choice([r.randrange(1000),5000+r.randrange(100)]),'c3':lambda: r.randrange(400000),'n1':lambda: r.randrange(100),'p':lambda: r.randrange(100),'k1':lambda: r.choice([r.randrange(50),r.randrange(2000000000)]),'k2':lambda: r.choice([r.randrange(50),r.randrange(2000000000)]),'k3':lambda: r.choice([r.randrange(50),r.randrange(2000000000)]),'u':lambda: r.randrange(2000000000),'x':lambda: "'text %d'"%r.randrange(100000)}[c]
    a,b=sorted([val(),val()],key=lambda y:(str(type(y)),y)); k=r.choice(['=','=','<','>=','between','in','or','null','<>','mod'])
    if k in ('=','<','>=','<>'): return f'{c} {k} {val()}'
    if k=='between': return f'{c} BETWEEN {a} AND {b}'
    if k=='in': return f"{c} IN ({', '.join(str(val()) for _ in range(r.choice([2,4,20])))})"
    if k=='or': return f'({c} < {a} OR {c} > {b} OR {c} = {val()})'
    if k=='null': return f'({c} IS NULL OR {c} < {b})'
    return f"{c} LIKE '%{r.randrange(100)}%'" if c=='x' else f'{c} % {r.choice([2,3,7])} = {r.randrange(2)}'
def statement(r):
    if r.focus and r.random()<.6:
        w='f = 1' if r.random()<.6 else f'f = 1 AND {one_filter(r)}' if r.random()<.6 else one_filter(r); a,b=r.sample(['k1','k2','k3'],2); return r.choice([f'SELECT count(*), bit_xor(hash(a)), sum(a::DECIMAL(20,0)) FROM (SELECT DISTINCT {a} AS a FROM o WHERE {w}) q',f'SELECT count(*), bit_xor(hash(a, b)) FROM (SELECT DISTINCT {a} AS a, {b} AS b FROM o WHERE {w}) q',f'SELECT count(DISTINCT {a}), max({b}) FROM o WHERE {w}',f'SELECT min({a}), max({b}) FROM o WHERE {w}'])
    w=' AND '.join(one_filter(r) for _ in range(r.choice([0,1,1,1,2,2,3,4]))); w=f' WHERE {w}' if w else ''; ks=r.sample(['k1','k2','k3','c1','c2','n1','x','u','p'],3); k=ks[0]
    q=r.choice(['two','two','two','three','cd','cd','dist','minmax','first','last','groups','count','sum','any'])
    return {'two':f'SELECT count(*), bit_xor(hash(a, b)) FROM (SELECT DISTINCT {ks[0]} AS a, {ks[1]} AS b FROM o{w}) q','three':f'SELECT count(*), bit_xor(hash(a, b, c)) FROM (SELECT DISTINCT {ks[0]} AS a, {ks[1]} AS b, {ks[2]} AS c FROM o{w}) q','cd':f'SELECT count(DISTINCT {k}) FROM o{w}','dist':f'SELECT count(*), bit_xor(hash(a)) FROM (SELECT DISTINCT {k} AS a FROM o{w}) q','minmax':f'SELECT min({ks[0]}), max({ks[1]}), max({ks[2]}) FROM o{w}',
      'first':f'SELECT DISTINCT {k} FROM o{w} ORDER BY {k} LIMIT {r.choice([1,20,1000])}','last':f'SELECT {k}, max({ks[1]}) FROM o{w} GROUP BY {k} ORDER BY {k} DESC LIMIT {r.choice([3,200])}','groups':f'SELECT count(*), sum(n), bit_xor(hash(a, n)) FROM (SELECT {k} AS a, count(*) AS n FROM o{w} GROUP BY 1) q','count':f'SELECT count(*), count({k}) FROM o{w}','sum':f'SELECT count(*), sum(v), bit_xor(hash({k})) FROM o{w}','any':f'SELECT count(*) FROM (SELECT DISTINCT {ks[0]}, {ks[1]} FROM o{w} LIMIT {r.choice([1,50,3000])}) q'}[q]
def ask(s,q):
    try: x=s.query(q)[1]; return x if 'ORDER BY' in q else sorted(x,key=str)
    except RuntimeError as e: return 'error '+str(e)[:160]
def table(r,servers,log):
    cols=columns(r); kind={'k1':'INTEGER','k2':'BIGINT','k3':'INTEGER','c1':'INTEGER','c2':'INTEGER','c3':'INTEGER','n1':'INTEGER','p':'INTEGER','u':'INTEGER','x':'TEXT','v':'BIGINT','f':'INTEGER'}; group=r.choice([8192,16384,16384,30720]) if r.focus else r.choice([2048,4096,8192,16384,16384,30720,122880])
    codec=lambda c: '' if c in ('x','v') else ' USING COMPRESSION rle' if r.focus and c[0]=='k' else r.choice([' USING COMPRESSION rle']*(4 if c[0]=='k' else 1)+[' USING COMPRESSION uncompressed',' USING COMPRESSION bitpacking',''])
    D=[f"CREATE TABLE o ({', '.join(f'{c} {t}{codec(c)}' for c,t in kind.items())}) WITH (compaction_interval = 0, row_group_size = {group})"]; at=1
    for part in range(12 if r.focus else r.choice([3,6,12])):
        rows=group*r.randrange(0,3)+2048*r.randrange(2,group//2048+1)-r.choice([1,2,6,17,30,47]) if r.focus else r.choice([group*r.randrange(1,4)-r.choice([1,6,17,40]),r.randrange(1,group*3),r.randrange(1,5000),r.randrange(2000,40000)]); D.append(f"INSERT INTO o SELECT {', '.join(cols)} FROM (SELECT unnest(generate_series({at}, {at+rows-1})) AS i)"); at+=rows
        if r.random()<.7: D.append('VACUUM (FLUSH_TABLE) o')
    D.append('VACUUM (FLUSH_TABLE) o')
    if r.focus or r.random()<.8: D.append('VACUUM (COMPACT_TABLE) o')
    if r.random()<.35: D.append(f'DELETE FROM o WHERE {r.choice([f"v % {r.choice([7,900,20011])} = 3",f"v BETWEEN {at//3} AND {at//3+r.randrange(1,9000)}"])}'); D.append('VACUUM (FLUSH_TABLE) o')
    if r.random()<.3: D.append(f'UPDATE o SET {r.choice(["p = 99 - p","k1 = k1 + 1","c1 = c1 + 1, k2 = 5"])} WHERE {r.choice([f"v % {r.choice([900,20011])} = 5",f"v BETWEEN {at//2} AND {at//2+r.randrange(1,3000)}"])}'); D.append('VACUUM (FLUSH_TABLE) o')
    log.extend(D)
    for d in D:
        for s in servers: s.query(d)
    return at
while time.time()<end:
    r=random.Random(seed); r.focus=seed%2==0; dirs=[tempfile.mkdtemp(prefix='run.',dir=os.environ['ODD_DIR']) for _ in range(2)]; servers=[]; log=[]; turn=-1; t=0; q=''
    try:
        servers=[Server(b,d,4,env={'UBSAN_OPTIONS':'print_stacktrace=1'}) for b,d in zip((ref,prog),dirs)]; rows=table(r,servers,log); tables+=1
        for turn in range(STATEMENTS):
            if time.time()>end+60: break
            q=statement(r); t=r.choice([1,1,1,4]); out=[]
            for s in servers: s.query(f'SET threads = {t}'); out.append(ask(s,q))
            out.append(ask(servers[1],q)); n+=1; e=[isinstance(x,str) for x in out]; err+=any(e)
            if any(e) and 'LIMIT' in q: continue
            if e[0]!=e[1] or e[0]!=e[2] or (not any(e) and (out[0]!=out[1] or out[0]!=out[2])): bad+=1; print('DIFFERS seed',seed,'turn',turn,'rows',rows,'threads',t,q,'|',str(out[0])[:100],'|',str(out[1])[:100],'|',str(out[2])[:60],flush=True)
    except OSError:
        time.sleep(.5); bad+=1; print('CRASH seed',seed,'turn',turn,'threads',t,q,flush=True); open(F+f'/runs/odd-crash-{seed}.sql','w').write(';\n'.join(log+[f'SET threads = {t}',q])+';\n')
        l=[x for x in open(F+f'/server-{os.getpid()}.log').read().split('\n') if 'assertion' in x or 'SIG' in x or '  @ ' in x]; print('   '+'\n   '.join(x[:230] for x in l[:12]),flush=True)
    finally:
        for s in servers:
            try: s.p.kill(); s.p.wait()
            except Exception: pass
        for d in dirs: shutil.rmtree(d,ignore_errors=True)
    seed+=1
    if one: break
print(f'next seed {seed}: {tables} tables, {n} statements, {bad} bad, {err} with an error',flush=True)
