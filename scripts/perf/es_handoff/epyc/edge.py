import random
import subprocess
import sys

import cases
import pending


data = cases.here/'edge'
sizes = {'mix16k':(24,16000), 'groupgen':(64,500), 'conflict':(64,500), 'single':(512,1)}
cases.compare.sizes.update({name:n for name,(n,k) in sizes.items()})


def prepare():
    data.mkdir(exist_ok=True)
    for name,(n,k) in sizes.items():
        length=0
        for i in range(n):
            if name=='mix16k':
                lines=(cases.compare.data/f'explicit-{i}').read_bytes().splitlines(keepends=True)
                lines[0::4]=[b'{"index":{"_index":"bench"}}\n']*(k//2)
                payload=b''.join(lines)
            elif name=='groupgen':
                payload=(b'{"delete":{"_id":"absent","_index":"bench"}}\n'+
                         b'{"index":{"_index":"bench"}}\n{"size":2000}\n'*(k-1))
            elif name=='conflict':
                payload=(pending.data/f'replace-{i}').read_bytes().replace(b'{"index":',b'{"create":')
            else:
                payload=b'{"size":12345}\n'
            (data/f'{name}-{i}').write_bytes(payload)
            length+=len(payload)
        (data/f'{name}.stats').write_text(f'{n*k} {length}')


def seed(server,size,n):
    if size=='groupgen':
        return n-sizes[size][0]
    if size=='conflict':
        subprocess.run([str(cases.here/'wire'),str(server.http_port),str(pending.data/'half'),
                        '/_bulk','64','8','1','0'],timeout=8,check=True,stdout=subprocess.DEVNULL)
        assert server.count()==n//2
    return n


def run(tag):
    cases.data=data
    rng=random.Random(3951)
    for i in range(6):
        order=list(range(len(sizes)))
        rng.shuffle(order)
        for k in order:
            size=list(sizes)[k]
            builds=['mark',tag][::1 if (i+k)%2==0 else -1]
            if tag=='worker':
                builds.insert(((i+k)//2)%3,'combined')
            for b in builds:
                cases.run(tag+'edge',b,size,'default','keep',i,seed=seed,
                          wire='wire-edge',url='/bench/_doc' if size=='single' else None)


if __name__=='__main__':
    if sys.argv[1]=='prepare':prepare()
    else:run(sys.argv[1])
