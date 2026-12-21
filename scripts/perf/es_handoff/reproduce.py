from itertools import permutations
from pathlib import Path
import json
import sys
from statistics import median

snapshot = sys.argv[1:] == ['--snapshot']
base = Path(__file__).parent / 'harness'

def load_runs(folder, size):
    if snapshot:
        with (base.parent / f'{folder}.jsonl').open() as source:
            for line in source:
                row = json.loads(line)
                if row['size'] == size:
                    row['rows'] = [dict(n=n, client=c, begin=begin, end=end)
                                   for n, c, begin, end in row['rows']]
                    yield row
    else:
        for file in sorted((base / folder).glob(f'{size}-*.json')):
            yield json.loads(file.read_text())

for folder, versions, sizes in [
    ('largeclients', ['preid','before','mark'], ['e32','e64','e256','s64','32m','64m','96m']),
    ('markconcurrent', ['ref','mark'], ['feeder','spaced','g500','explicit','2.7m','8m','19m'])
]:
    print(folder, versions)
    for size in sizes:
        cases = {}
        for row in load_runs(folder, size):
            k = (row['block'],row['build'])
            assert k not in cases and row['size'] == size
            assert row['mode'] == 'keep' and row['compaction'] == 'default'
            assert min(row['idle1'],row['idle2']) >= 95
            assert row['requests'] == len(row['rows'])
            assert sorted(x['n'] for x in row['rows']) == list(range(row['requests']))
            assert set(x['client'] for x in row['rows']) == set(range(8))
            assert row['wall_ms'] == (max(x['end'] for x in row['rows']) - min(x['begin'] for x in row['rows'])) / 1e6
            assert row['counters']['instructions:u'] > 0
            cases[k] = row
        required = {(i,v) for i in range(6) for v in versions}
        if snapshot and folder == 'largeclients':
            assert set(cases) < required
            print(f'{size} incomplete, {len(cases)}/{len(required)} runs')
            continue
        assert set(cases) == required
        assert len({r['documents'] for r in cases.values()}) == 1
        assert len({round(r['mibs']*r['wall_ms']*2**20/1000) for r in cases.values()}) == 1
        orders = [tuple(sorted(versions, key=lambda v: cases[i,v]['start'])) for i in range(6)]
        assert set(orders) == set(permutations(versions))
        assert all(orders.count(o) == 6//len(set(orders)) for o in orders)
        print(size)
        for v in versions:
            runs = [cases[i,v] for i in range(6)]
            samples = sorted((x['end']-x['begin'])/1e6 for r in runs for x in r['rows'])
            print(f'  {v:8s} {median(r["mibs"] for r in runs):7.2f} MiB/s '
                  f'{median(r["documents"]*1000/r["wall_ms"] for r in runs):.0f} docs/s '
                  f'p99 {samples[int(.99*len(samples))]:.2f} ms n={len(samples)}')
        for v,w in list(zip(versions,versions[1:])) + ([('preid','mark')] if len(versions)>2 else []):
            pairs = [(cases[i,v],cases[i,w]) for i in range(6)]
            changes = [100*(a['wall_ms']/b['wall_ms']-1) for a,b in pairs]
            instructions = [100*(b['counters']['instructions:u']/a['counters']['instructions:u']-1) for a,b in pairs]
            print(f'  {v}->{w} {median(changes):+.2f}% {sum(diff>0 for diff in changes)}/6 '
                  f'[{min(changes):+.2f}%, {max(changes):+.2f}%] '
                  f'instructions/doc {median(instructions):+.2f}%')
