import json
import random

import cases
import edge
import groupcontrol
import pending
import results


def rotate_fields():
    data = cases.here / 'longer'
    stats = data / 'rotated.stats'
    if stats.is_file():
        return
    total = 0
    for i in range(1024):
        body = (data/f'feeder-{i}').read_bytes().splitlines(keepends=True)
        assert len(body) == 1000
        for at in range(1, len(body), 2):
            entries = list(json.loads(body[at]).items())
            n = (at//2) % len(entries)
            row = dict(entries[n:] + entries[:n])
            body[at] = json.dumps(row, separators=(',', ':')).encode() + b'\n'
        payload = b''.join(body)
        total += len(payload)
        (data/f'rotated-{i}').write_bytes(payload)
    stats.write_text(f'{1024*500} {total}')


rotate_fields()
cases.compare.sizes.update({'feeder':1024, 'rotated':1024, 'spaced':1024, 'g500':1024, 'mix500':1024,
                            'random500':512, '19m':16, 'e256':16, '96m':16,
                            'tiny64k':1024, 'tiny8m':24})
names = ['cycle', 'groupgen', 'replace', 'mix500', 'feeder', 'spaced', 'g500',
         'random500', '2.7m', '19m', '96m', 'e256', 'tiny64k', 'tiny8m', 'rotated']
builds = ['mark', 'worker', 'cursor', 'fields']
orders = [(0, 1, 2, 3), (2, 0, 3, 1), (3, 2, 1, 0),
          (1, 3, 0, 2), (2, 1, 3, 0), (0, 3, 1, 2)]
mapping = cases.bench.MAPPING
small = {'mappings': {'properties': {'title': {'type': 'keyword'}, 'year': {'type': 'integer'}}}}
rng = random.Random(3951)
for block in range(6):
    indices = list(range(len(names)))
    rng.shuffle(indices)
    for idx in indices:
        size = names[idx]
        opts = {}
        cases.bench.MAPPING = mapping
        if size in groupcontrol.names:
            cases.data = groupcontrol.data
            opts = dict(wire='wire-edge', seed=groupcontrol.seed)
        elif size in ('96m', 'e256'):
            cases.data = cases.here / 'larger'
        elif size in ('2.7m', '19m'):
            cases.data = cases.compare.data
        elif size in ('tiny64k', 'tiny8m'):
            cases.bench.MAPPING = small
            cases.data = cases.here / 'scan-inputs'
        else:
            cases.data = cases.here / 'longer'
        for n in orders[(block+idx) % len(orders)]:
            cases.run('fieldshttp', builds[n], size, 'default', 'keep', block, **opts)
results.http('fieldshttp', builds, names)

names = ['cycle', 'replace', 'missing']
cases.bench.MAPPING = mapping
cases.compare.sizes.update({size:64 for size in names})
short = builds[1:]
for block in range(6):
    for idx, size in enumerate(names):
        opts = {}
        if size == 'cycle':
            cases.data = edge.data
            opts = dict(seed=lambda server, name, n: n//3)
        else:
            cases.data = pending.data
            opts = dict(seed=pending.seed)
        for n in orders[(block+idx) % len(orders)]:
            if n:
                cases.run('fieldsshort', builds[n], size, 'default', 'keep', block, **opts)
results.http('fieldsshort', short, names)
