import cases
import groupcontrol
import sys

tag = sys.argv[1]
names = ('cycle','groupgen','present')
if tag != 'actions':
    names += ('g500','s19m','missing')
if tag not in ('actions','grouped','slots'):
    names += ('mix16k',)
if tag in ('chunk','seek','step','gallop','cursor'):
    names += ('mix500',)
cases.compare.sizes.update({'g500':1024, 's19m':16, 'mix500':1024})
for i in range(2):
    for k,size in enumerate(names):
        opts = {}
        if size in ('g500','s19m','mix500'):
            cases.data = cases.here / ('larger' if size == 's19m' else 'longer')
        else:
            cases.data = groupcontrol.data
            opts = dict(wire='wire-edge', seed=groupcontrol.seed)
        for build in ['worker',tag][::1 if (i+k)%2 == 0 else -1]:
            period = True if size == 'mix16k' else 'short'
            cases.run(tag+'longprofile',build,size,'default','keep',i,period,**opts)
