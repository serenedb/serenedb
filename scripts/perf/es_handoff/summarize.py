from collections import defaultdict
from pathlib import Path
from statistics import median
import json
import sys

root=Path(__file__).parent
def report_http(folder, builds):
    bysize=defaultdict(dict)
    for path in (root/'harness'/folder).glob('*.json'):
        row=json.loads(path.read_bytes())
        key=(row['block'],row['build'])
        table=bysize[row['size']]
        assert key not in table and min(row['idle1'],row['idle2'])>=95
        assert row['requests']==len(row['rows'])
        assert row['counters']['instructions:u']>0
        table[key]=row
    print(folder)
    for size,table in sorted(bysize.items()):
        for a,b in list(zip(builds,builds[1:]))+([(builds[0],builds[-1])] if len(builds)>2 else []):
            if any((n,v) not in table for n in range(6) for v in (a,b)):
                print(size,a,b,'incomplete')
                continue
            pairs=[(table[n,a],table[n,b]) for n in range(6)]
            assert all(x['documents']==y['documents'] for x,y in pairs)
            delta=[100*(x['wall_ms']/y['wall_ms']-1) for x,y in pairs]
            ins=[100*(y['counters']['instructions:u']/x['counters']['instructions:u']-1) for x,y in pairs]
            print(f'{size} {a}->{b} throughput {median(delta):+.2f}% {sum(d>0 for d in delta)}/6 '
                  f'from {min(delta):+.2f}% to {max(delta):+.2f}%, instructions/doc {median(ins):+.2f}%')

def bench(filename):
    data=json.loads((root/filename).read_bytes())
    rows=data['benchmarks']
    assert rows and not any(r.get('error_occurred') for r in rows)
    return {r['name']:r['real_time']*{'ns':1e-6,'us':1e-3,'ms':1,'s':1000}[r['time_unit']] for r in rows}

if __name__=='__main__':
    if len(sys.argv)>1:
        report_http(sys.argv[1],sys.argv[2:])
        sys.exit(0)
    report_http('pendinghttp',['mark','pending'])
    report_http('largeclients',['preid','before','mark'])
    report_http('markconcurrent',['ref','mark'])
    if (root/'mb-statuses-returns.ok').is_file():
        results=bench('mb-statuses-returns.json')
        for k,t in results.items():
            if 'false' in k:
                after=results[k.replace('false','true')]
                print(k,f'{t*1000:.3f} -> {after*1000:.3f} us, time {100*(after/t-1):+.2f}%')
    if all((root/f'mb-scan{i}-{v}.ok').is_file() for i in range(1,5) for v in ('ref','mark')):
        pairs=[(bench(f'mb-scan{i}-ref.json'),bench(f'mb-scan{i}-mark.json')) for i in range(1,5)]
        for k in pairs[0][0]:
            print(k,f'median paired time {median(100*(y[k]/x[k]-1) for x,y in pairs):+.2f}%')
