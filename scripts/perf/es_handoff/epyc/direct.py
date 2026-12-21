import random
import sys

import cases
import results


cases.compare.sizes.update({'32m':16, '64m':16, '96m':16, 'e256':16,
                            'random500':512, 'mix500':1024})
tag = sys.argv[1]
names = ['96m','32m','8m','19m','random500','mix500','e256']
rng = random.Random(3963)
for i in range(6):
    order = list(range(len(names)))
    rng.shuffle(order)
    for k in order:
        size = names[k]
        if size in ('96m','32m','e256'):
            cases.data = cases.here / 'larger'
        elif size in ('random500','mix500'):
            cases.data = cases.here / 'longer'
        else:
            cases.data = cases.compare.data
        for build in ['gallop',tag][::1 if (i+k)%2 else -1]:
            cases.run(tag+'direct', build, size, 'default', 'keep', i)
results.http(tag+'direct', ['gallop',tag], names)
