import random
import sys

import cases
import groupcontrol
import results


cases.compare.sizes.update({'feeder':1024, 'spaced':1024, 'g500':1024, 'mix500':1024,
                            'random500':512, '19m':16, 'e256':16, '96m':16})
names = groupcontrol.names + ['feeder','spaced','g500','mix500','random500','19m','e256','96m']
tag = sys.argv[1]
if tag == 'cursor':
    names = ['cycle','groupgen','feeder','g500','mix500','19m','96m','e256']
rng = random.Random(3951)
for i in range(6):
    order = list(range(len(names)))
    rng.shuffle(order)
    for k in order:
        size = names[k]
        opts = {}
        if size in groupcontrol.names:
            cases.data = groupcontrol.data
            opts = dict(wire='wire-edge', seed=groupcontrol.seed)
        elif size in ('96m','e256'):
            cases.data = cases.here / 'larger'
        elif size == '19m':
            cases.data = cases.compare.data
        else:
            cases.data = cases.here / 'longer'
        for build in ['mark',tag][::1 if (i+k)%2 == 0 else -1]:
            cases.run(tag+'tuned', build, size, 'default', 'keep', i, **opts)
results.http(tag+'tuned', ['mark',tag], names)
