import random
import sys
import cases

tag=sys.argv[1]
if tag not in ('worker','request','pending','combined'):
    raise ValueError('unknown build')
if not (cases.root/f'{tag}-bin/serened').is_file():
    raise ValueError('missing candidate server')
sizes={'32m':16,'64m':16,'96m':16,'e32':128,'e64':64,'e256':16,'s64':64,
       'g500':128,'feeder':128,'spaced':128,'explicit':64,'2.7m':64,'8m':24,'19m':16}
cases.compare.sizes.update(sizes)
names=list(sizes)
rng=random.Random(3951)
for i in range(6):
    order=list(range(len(names)))
    rng.shuffle(order)
    for k in order:
        name=names[k]
        if k<7:
            cases.data=cases.here/'larger'
        elif name in ('spaced','g500'):
            cases.data=cases.here/'inputs'
        else:
            cases.data=cases.compare.data
        for b in ['mark',tag][::1 if (i+k)%2==0 else -1]:
            cases.run(f'{tag}pairs',b,name,'default','keep',i)
