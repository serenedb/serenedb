import itertools
import random

import cases
import edge
import pending
import results


cases.compare.sizes.update({'feeder':1024, 'rotated':1024, 'cycle':64, 'missing':64})
builds = ['worker', 'cursor', 'fields']
rng = random.Random(3964)
for suffix in ('repeat1','repeat2'):
    names = ['feeder', 'rotated', 'cycle', 'missing']
    if suffix == 'repeat1':
        names.append('single')
    orders = list(itertools.permutations(builds))
    rng.shuffle(orders)
    for block in range(6):
        indices = list(range(len(names)))
        rng.shuffle(indices)
        for idx in indices:
            size = names[idx]
            opts = {}
            if size == 'single':
                cases.data = edge.data
                opts = dict(wire='wire-edge', seed=edge.seed, url='/bench/_doc')
            elif size == 'cycle':
                cases.data = edge.data
                opts = dict(seed=lambda server, name, n: n//3)
            elif size == 'missing':
                cases.data = pending.data
                opts = dict(seed=pending.seed)
            else:
                cases.data = cases.here / 'longer'
            for build in orders[(block+idx) % len(orders)]:
                cases.run('fields'+suffix, build, size, 'default', 'keep', block, **opts)
    results.http('fields'+suffix, builds, names)
