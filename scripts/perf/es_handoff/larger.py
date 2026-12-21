import cases
import sys
import itertools
import random

data=cases.here/'larger'
data.mkdir(exist_ok=True)
sizes={'32m':16, '64m':16, '96m':16, 'e32':128, 'e64':64, 'e256':16, 's64':64}
cases.compare.sizes.update(sizes)

def materialize(size):
    stats=data/f'{size}.stats'
    if stats.is_file():
        return
    total=0
    count=0
    for i in range(sizes[size]):
        if size.endswith('m'):
            chunk,n=cases.bench.make_chunk(count,cases.bench.parse_size(size))
            assert cases.bench.parse_size(size)<=len(chunk)<100*2**20
        else:
            n=int(size[1:])*1000
            pieces=[]
            for j in range(count//16000,(count+n)//16000):
                src=(cases.compare.data/f'explicit-{j%64}').read_bytes()
                if j>=64:
                    src=src.replace(b'"_id":"v-',b'"_id":"'+bytes([ord('v')+j//64])+b'-')
                if size.startswith('s'):
                    src=src.replace(b'{"index":{"_id":"',b'{ "index" : { "_id" : "').replace(
                        b'","_index":"bench"}}\n',b'" , "_index" : "bench" } }\r\n')
                pieces.append(src)
            chunk=b''.join(pieces)
        assert chunk.count(b'\n')==2*n
        total+=len(chunk)
        count+=n
        (data/f'{size}-{i}').write_bytes(chunk)
    stats.write_text(f'{count} {total}\n')
    print(size,sizes[size],count,total,total/sizes[size]/2**20,flush=True)

if sys.argv[1]=='prepare':
    for name in sys.argv[2:] or sizes:
        materialize(name)
else:
    cases.data=data
    status=cases.sp.run(['bash', str(cases.root/'scans'), 'returns'])
    if status.returncode:raise SystemExit(status.returncode)
    for size, builds in [('32m', ('before','mark','worker','request')), ('96m', ('request','worker','mark','before'))]:
        for build in builds:
            cases.run('wideprofile',build,size,'default','keep',0,True)
    import pending
    pending.run()
    rng=random.Random(3951)
    orders=list(itertools.permutations(('preid','before','mark')))
    ordered_sizes=list(sizes)
    for i in range(6):
        order=ordered_sizes.copy()
        rng.shuffle(order)
        for size in order:
            for b in orders[(i+ordered_sizes.index(size))%6]:
                cases.run('largeclients',b,size,'default','keep',i)
