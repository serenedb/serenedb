import cases
import subprocess as sp
import sys
import random

data=cases.here/'pendingdata'
data.mkdir(exist_ok=True)
sizes=('present','partial','missing','replace')
clients=8
requests=64
limit=500
cases.compare.sizes.update({size:requests for size in sizes})

def prepare():
    for name in ('full','half','present','replace'):
        total=0
        for i in range(requests):
            payload=[]
            for n in range(i*limit,(i+1)*limit):
                key=f'virtual-group-{n}'
                if name=='half' and n%2==1:continue
                if name=='present':
                    payload.append('{"delete":{"_id":"'+key+'","_index":"bench"}}\n')
                else:
                    doc=1000 if name!='replace' else 2000
                    payload.append('{"index":{"_id":"'+key+'","_index":"bench"}}\n{"size":'+str(doc)+'}\n')
            raw=''.join(payload).encode()
            (data/f'{name}-{i}').write_bytes(raw)
            total+=len(raw)
        (data/f'{name}.stats').write_text(f'{limit*requests} {total}\n')
    for s in ('partial','missing'):
        for i in [*range(requests),'stats']:
            sep='.' if i=='stats' else '-'
            f=data/f'{s}{sep}{i}'
            if not f.exists():f.symlink_to(data/f'present{sep}{i}')

def seed(server,size,n):
    if size=='missing':return 0
    full=size=='present'
    name='full' if full else 'half'
    sp.run([str(cases.here/'wire'),str(server.http_port),str(data/name),'/_bulk',str(requests),str(clients),'1','0'],timeout=8,check=True,stdout=sp.DEVNULL)
    assert server.count()==(n if full else n//2)
    return n if size=='replace' else 0

def run(tag='pending'):
    prev=cases.data
    cases.data=data
    rng=random.Random(3951)
    for i in range(6):
        order=list(range(len(sizes)))
        rng.shuffle(order)
        for k in order:
            for b in ['mark',tag][::1 if (i+k)%2==0 else -1]:
                cases.run(tag+'http',b,sizes[k],'default','keep',i,seed=seed)
    cases.data=prev

if __name__=='__main__':
    if sys.argv[1]=='prepare':prepare()
    else:run(sys.argv[1])
