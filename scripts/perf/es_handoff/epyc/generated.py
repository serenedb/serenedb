import random
import sys

import cases
import results


cases.compare.sizes.update({'32m':16, '64m':16, '96m':16})
tag, phase, *names = sys.argv[1:]
profile = phase == 'profile'
name = tag + ('generatedprofile' if profile else 'no_compaction')
rng = random.Random(3961)
for i in range(2 if profile else 6):
    order = list(range(len(names)))
    rng.shuffle(order)
    for k in order:
        size = names[k]
        cases.data = cases.here / 'larger' if size in ('32m','64m','96m') else cases.compare.data
        for build in ['worker',tag][::1 if (i+k)%2 else -1]:
            cases.run(name, build, size, 'default' if profile else 'off', 'keep', i, profile)
if not profile:
    results.http(name, ['worker',tag], names)
