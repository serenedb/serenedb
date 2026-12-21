import cases
import random
import sys

here = cases.here
target, phase = sys.argv[1:3]
rng = random.Random(3951)
data = here/'inputs'
data.mkdir(exist_ok=True)
for size in ('spaced','g500'):
    cases.compare.sizes[size] = 128
    if (data/f'{size}.stats').exists():
        continue
    length = 0
    for i in range(128):
        raw = (cases.data/f'feeder-{i}').read_bytes().splitlines(keepends=True)
        chunk = b''.join(
            (b'{"index":{"_index":"bench"}}\n' if size == 'g500' else
             b'{ "index" : { "_id" : "v-%d" , "_index" : "bench" } }\r\n' % (500*i+n)) + x
            for n,x in enumerate(raw[1::2]))
        assert chunk.count(b'\n') == 1000
        length += len(chunk)
        (data/f'{size}-{i}').write_bytes(chunk)
    (data/f'{size}.stats').write_text(f'64000 {length}')
sizes = {'concurrent':['g500','feeder','spaced','explicit','2.7m','8m','19m'],
         'profile':['feeder','spaced','explicit','2.7m'],
         'prepare':[]}[phase]
for i in range(1 if phase=='profile' else 6):
    order = list(range(len(sizes)))
    rng.shuffle(order)
    for k in order:
        size = sizes[k]
        cases.data = data if size in ('spaced','g500') else cases.compare.data
        for b in ['ref',target][::1 if (i+k)%2==0 else -1]:
            cases.run(target+phase,b,size,'default','keep',i,('short' if size in ('feeder','spaced') else True) if phase=='profile' else False)
