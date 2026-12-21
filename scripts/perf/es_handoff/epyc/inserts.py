import random
import sys

import cases


tag=sys.argv[1]
names=['feeder','g500','explicit','8m']
cases.compare.sizes['g500']=128
rng=random.Random(3951)
for i in range(6):
    order=list(range(len(names)))
    rng.shuffle(order)
    for k in order:
        name=names[k]
        cases.data=cases.here/'inputs' if name=='g500' else cases.compare.data
        for build in ['mark',tag][::1 if (i+k)%2==0 else -1]:
            cases.run(tag+'inserts',build,name,'default','keep',i)
