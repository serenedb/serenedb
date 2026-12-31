"""ms.py <dir> <name>...: the short table in milliseconds for all rows, medians, percent against main ("same" when the ranges of the rounds overlap), and the memory at the peak in MB"""
import collections,os,statistics as st,sys
HEAD='| Keys | Rows | Groups | Threads | main | #5766 | #4941 | new, calls | new | MB: main | #5766 | #4941 | new, calls | new |\n|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|'
titled=[a for a in sys.argv[2:] if '=' in a]  # name=title: a table of its own with this title
if not titled: print(HEAD)
def human(n): return '%.3gM'%(n/1e6) if n>=1e6 else '%.0fK'%(n/1e3) if n>=1e4 else '{:,}'.format(n)
NAMES={'i64':'BIGINT','i32':'INTEGER','i32i64':'INTEGER, BIGINT','text':'text','i64text':'BIGINT, text'}
SHAPE={'skew':', skewed','runs':', in runs of 5','all':', all different','chosen':', chosen by hash() % 65536','nulls':', with NULLs','seq':' 1, 2, 3 …','step':' in steps of a million','high':', only the upper half differs','cents':', DOUBLE 0.01, 0.02 …'}
def f(x): return '%.0f'%x if x>=100 else '%.1f'%x
for name in sys.argv[2:]:
    name,_,title=name.partition('=')
    if titled: print(f'\n### {title or name}\n\n{HEAD}')
    R=collections.defaultdict(lambda: collections.defaultdict(float)); info={}; order=[]
    for side in('main','5766','4941'):
        head=None
        if not os.path.exists(f'{sys.argv[1]}/{name}.{side}.tsv'): continue
        for l in open(f'{sys.argv[1]}/{name}.{side}.tsv'):
            c=l.rstrip('\n').split('\t')
            if c[0]=='workload': head=c; continue
            if len(c)<len(head): continue
            x=dict(zip(head,c)); k=(x['workload'],int(x['threads'])); t=x['table']; t=side if t in('ours','single') else t if side=='main' else None
            if k not in order: order.append(k)
            if t and x['phase'] in '12': R[k,t][int(x['round'])]+=float(x['wall_ns'])*int(x['rows'])/1e6; info[k,t]=float(x['peak'])/1e6
            info[k]=(int(x['rows']),int(x['groups']))
    for k in order:
        if not R.get((k,'main')): continue
        base=R[k,'main'].values(); m=st.median(base); cells=[f(m)]
        for t in('5766','4941','fresh_calls','fresh'):
            v=R.get((k,t)); v=v and list(v.values())
            if not v: cells.append('—'); continue
            n=st.median(v); cells.append(f(n)+(' same' if max(v)>min(base) and min(v)<max(base) else ' (%+.0f%%)'%(100*n/m-100)))
        w=k[0].split('/'); keys=NAMES.get(w[0],w[0].replace('+',', '))+SHAPE.get(w[1],'')+({'sums':', count and 2 sums','none':', no aggregate'}.get(w[2],''))
        print(f"| {keys} | {human(info[k][0])} | {human(info[k][1])} | {k[1]} | {' | '.join(cells)} | {' | '.join('%.0f'%info[k,t] if (k,t) in info else '—' for t in('main','5766','4941','fresh_calls','fresh'))} |")
