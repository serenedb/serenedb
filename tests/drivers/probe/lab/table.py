"""table.py <title> <name=results.tsv[:table]> [...]: one markdown table, medians over the rounds, all numbers per row of the input, both phases together. What the machine can't count is left out"""
import collections,statistics as st,sys
R=collections.defaultdict(lambda: collections.defaultdict(list)); names=[]; order=[]; info={}
for a in sys.argv[2:]:
    name,path=a.split('=',1); path,_,only=path.partition(':'); names.append(name); head=None
    for l in open(path):
        f=l.rstrip('\n').split('\t')
        if f[0]=='workload': head=f; continue
        d=dict(zip(head,f)); k=(d['workload'],'',int(d['threads']))
        if only and d['table']!=only: continue
        if k not in order: order.append(k)
        info[k]=(int(d['rows']),int(d['groups'])); r=R[k,name][int(d['round'])]; r.append(d)
wanted=[('ns',lambda g:g('wall_ns'),1,True),('cycles',lambda g:g('cycles'),1,True),('with kernel',lambda g:g('cycles')+g('kcycles') if g('cycles') else 0,1,True),('instructions',lambda g:g('instr'),1,False),('wrong jumps',lambda g:g('brmiss'),2,False),('not in L2',lambda g:g('l2miss'),2,False),('from memory',lambda g:g('memfill'),2,False)]
def human(n): return '%.1fM'%(n/1e6) if n>=1e6 else '%.0fK'%(n/1e3) if n>=1e4 else str(n)
lines=[]
for k in order:
    base=None
    for name in names:
        rounds=R.get((k,name))
        if not rounds: continue
        rows=[]
        for r in rounds.values():
            two=[d for d in r if d['phase'] in '12']; g=lambda c:sum(float(d[c]) for d in two)
            rows.append([w[1](g) for w in wanted]+[float(two[0]['peak'])/int(two[0]['groups'])])
        m=[st.median(x) for x in zip(*rows)]; low,high=min(r[0] for r in rows),max(r[0] for r in rows); base=base or m; lines.append((k,name,m,base,low,high))
use=[i for i in range(len(wanted)) if any(l[2][i]>0 for l in lines)]
print('### '+sys.argv[1]+'\n'); print('| Workload | Groups | | '+' | '.join(wanted[i][0]+(' (lowest to highest)' if i==0 else '') for i in use)+' | bytes per group at the peak |'); print('|---|---:|---|'+'---:|'*(len(use)+1))
for k,name,m,base,low,high in lines:
    first=name==names[0]; cells=[]
    for i in use:
        c='%.*f'%(wanted[i][2],m[i])
        if wanted[i][3] and not first and base[i]>0: c+=' (%+.0f%%)'%(100*m[i]/base[i]-100)
        if i==0: c+=', %.1f to %.1f'%(low,high)
        cells.append(c)
    print('| %s | %s | %s | %s | %s |'%(k[0]+(' %d threads'%k[2] if k[2]>1 else '') if first else '',human(info[k][1]) if first else '',name,' | '.join(cells),'%.0f'%m[-1] if m[-1]<5000 else '-'))
print()
