import csv
import itertools
import json
import sys
from collections import Counter, defaultdict
from pathlib import Path
from statistics import median

root = Path(__file__).parent
out = root / 'results'
out.mkdir(exist_ok=True)


def save(name, records):
    with (out / (name + '.csv')).open('w') as stream:
        writer = csv.DictWriter(stream, fieldnames=list(records[0]))
        writer.writeheader()
        writer.writerows(records)


def group(rows):
    latency = sorted((x['end']-x['begin'])/1e6 for r in rows for x in r['rows'])
    result = dict(n=len(latency), p99_ms=latency[int(.99*len(latency))],
                  docs_s=median(r['documents']*1000/r['wall_ms'] for r in rows),
                  wall_ms=median(r['wall_ms'] for r in rows),
                  segments=median(r['state']['num_segments'] for r in rows),
                  wait_ms=median(r['sched_wait_ms'] for r in rows),
                  cpu_ms=median(r['cpu_ms'] for r in rows),
                  idle_min=min(min(r['idle1'], r['idle2']) for r in rows),
                  idle_max=max(max(r['idle1'], r['idle2']) for r in rows))
    for event in ('cycles','instructions'):
        result[event] = median(r['counters'][event+':u']/r['documents'] for r in rows)
    return {k: round(v, 3) for k,v in result.items()}


def http(folder, builds, names, clients=8):
    rows = defaultdict(dict)
    for path in (root / 'harness' / folder).glob('*.json'):
        r = json.loads(path.read_text())
        key = (r['block'],r['build'])
        assert r['size'] in names and key not in rows[r['size']]
        assert min(r['idle1'], r['idle2']) >= 95 and not r['profile']
        assert r['requests'] == len(r['rows'])
        assert sorted(x['n'] for x in r['rows']) == list(range(r['requests']))
        assert {x['client'] for x in r['rows']} == set(range(clients))
        assert r['end']-r['start'] == max(x['end'] for x in r['rows'])-min(x['begin'] for x in r['rows'])
        assert r['counters']['instructions:u']>0 and r['counters']['cycles:u']>0
        rows[r['size']][key]=r
    stats, deltas = [], []
    for size in names:
        table=rows[size]
        assert set(table)==set(itertools.product(range(6),builds)), (size,len(table))
        orders=Counter(tuple(sorted(builds,key=lambda b:table[i,b]['start'])) for i in range(6))
        if len(builds)==4:
            assert len(orders)==6
            assert len({tuple(b for b in order if b!='combined') for order in orders})==6
            for a,b in itertools.combinations(builds,2):
                assert sum(order.index(a)<order.index(b) for order in orders)==3
        else:
            assert set(orders)==set(itertools.permutations(builds)) and len(set(orders.values()))==1
        assert len({r['documents'] for r in table.values()})==1
        assert len({tuple(r['settings']) for r in table.values()})==1
        for build in builds:
            stats.append(dict(size=size,build=build,**group([table[n,build] for n in range(6)])))
        for a,b in itertools.combinations(builds,2):
            pairs=[(table[n,a],table[n,b]) for n in range(6)]
            change=[100*(x['wall_ms']/y['wall_ms']-1) for x,y in pairs]
            row=dict(size=size,base=a,trial=b,median=round(median(change),2),
                     wins=sum(d>0 for d in change),low=round(min(change),2),high=round(max(change),2))
            for event in ('cycles','instructions'):
                row[event]=round(median(100*(y['counters'][event+':u']/x['counters'][event+':u']-1)
                                        for x,y in pairs),2)
            for tag,group_rows in zip(('base','trial'),zip(*pairs)):
                for k,v in group(group_rows).items():
                    row[tag+'_'+k]=v
            deltas.append(row)
    save(folder,stats)
    save(folder+'-pairs',deltas)
    print(folder)
    print('| Case | Comparison | Median | Wins | Range | p99 ms | Cycles/doc | Instructions/doc |')
    print('|---|---|---:|---:|---:|---:|---:|---:|')
    for r in deltas:
        print('| {size} | {base} to {trial} | {median:+.2f}% | {wins}/6 | {low:+.1f} to {high:+.1f}% | '
              '{base_p99_ms:.2f} to {trial_p99_ms:.2f} | {base_cycles:.0f} to {trial_cycles:.0f} | '
              '{base_instructions:.0f} to {trial_instructions:.0f} |'.format(**r))
    print()


def profiles(folder):
    records=[]
    for path in sorted((root / 'harness' / folder).glob('*.json')):
        r=json.loads(path.read_text())
        phases=Counter()
        cycles=Counter()
        fallback=0
        with path.with_suffix('.tsv').open() as stream:
            for event in csv.DictReader(stream,delimiter='\t'):
                if event['kind']!='sample' or not r['start'] <= int(event['micros'])*1000 <= r['end']:
                    continue
                phases[event['phase']]+=1
                cycles[event['phase']]+=int(event['cycles'])
                fallback+=int(event['fallback'])
        assert phases.total() and cycles.total(), path
        row=dict(size=r['size'],build=r['build'],block=r['block'],samples=phases.total(),fallback=fallback,
                 segments=r['state']['num_segments'],cpu_ms=round(r['cpu_ms'],2),
                 wait_ms=round(r['sched_wait_ms'],2),approx_cycles=round(cycles.total()/r['documents']))
        for phase in ('keys','scan','handler','in-memory','merge','prepare','http','compression','other'):
            row[phase+'_pct']=round(100*phases[phase]/phases.total(),2)
            row[phase+'_cycles']=round(cycles[phase]/r['documents'])
        records.append(row)
    save(folder,records)


large = ['32m','64m','96m','e32','e64','e256','s64']
small = ['g500','feeder','spaced','explicit','2.7m','8m','19m']
pending = ['present','partial','missing','replace']
if __name__=='__main__':
    if len(sys.argv)>1:
        for tag in sys.argv[1:]:
            http(tag+'pairs',['before','mark','worker','combined'] if tag=='worker' else ['mark',tag],large+small)
    else:
        http('largeclients',['preid','before','mark'],large)
        http('markconcurrent',['ref','mark'],small)
        http('pendinghttp',['mark','pending'],pending)
        profiles('wideprofile')
        profiles('markprofile')
