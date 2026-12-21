import cases
import groupcontrol
import random
import sys

tag = sys.argv[1]
cases.data = groupcontrol.data
names = sys.argv[2:]
rng = random.Random(3951)
for i in range(6):
    order = list(range(len(names)))
    rng.shuffle(order)
    for k in order:
        for build in ['worker',tag][::1 if (i+k)%2 == 0 else -1]:
            cases.run(tag+'focus',build,names[k],'default','keep',i,wire='wire-edge',seed=groupcontrol.seed)
