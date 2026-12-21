import itertools
import random

import cases
import results


cases.compare.sizes.update({'32m':16, '64m':16, '96m':16,'feeder':1024,'g500':1024,
                            'mix500':1024, 'spaced':1024})
names = ['2.7m','8m','19m','32m','64m','96m','feeder','g500','spaced','mix500']
builds = ['worker','gallop','lean']
orders = list(itertools.permutations(builds))
rng = random.Random(3962)
for i in range(6):
    order = list(range(len(names)))
    rng.shuffle(order)
    for k in order:
        size = names[k]
        if size in ('32m','64m','96m'):
            cases.data = cases.here / 'larger'
        elif size in ('2.7m','8m','19m'):
            cases.data = cases.compare.data
        else:
            cases.data = cases.here / 'longer'
        for build in orders[(i+k) % len(orders)]:
            cases.run('reservation', build, size, 'default', 'keep', i)
results.http('reservation', builds, names)
