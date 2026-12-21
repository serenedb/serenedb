import random
import subprocess
import sys

import cases
import edge
import pending


names = ['present', 'partial', 'missing', 'replace', 'groupgen', 'conflict', 'cycle', 'mix16k']
data = cases.here / 'longgroups'
requests = 512
cases.compare.sizes.update({size:requests for size in names})
cases.compare.sizes['mix16k'] = 120


def prepare():
    data.mkdir(exist_ok=True)
    for size in ['full', 'half', *names]:
        stats = data / f'{size}.stats'
        if stats.exists():
            continue
        directory = edge.data if size in ('groupgen','conflict','cycle','mix16k') else pending.data
        period = 24 if size == 'mix16k' else 64
        count = cases.compare.sizes.get(size, requests)
        total = 0
        for i in range(count):
            body = (directory / f'{size}-{i % period}').read_bytes()
            token = b'v-' if size == 'mix16k' else b'group-'
            replacement = bytes([ord('a')+i//period]) + token[1:]
            body = body.replace(token,replacement)
            (data / f'{size}-{i}').write_bytes(body)
            total += len(body)
        actions = 768 if size=='cycle' else 16000 if size=='mix16k' else 500
        stats.write_text(f'{count*actions} {total}')


def seed(server,size,n):
    if size == 'cycle':
        return n//3
    if size == 'groupgen':
        return n-requests
    if size == 'mix16k':
        return n
    if size == 'missing':
        return 0
    prefix = 'full' if size == 'present' else 'half'
    subprocess.run([str(cases.here/'wire'),str(server.http_port),str(data/prefix),
                    '/_bulk',str(requests),'8','1','0'],timeout=25,check=True,stdout=subprocess.DEVNULL)
    assert server.count() == (n if size=='present' else n//2)
    return n if size in ('conflict','replace') else 0


if __name__ == '__main__':
    tag = sys.argv[1]
    prepare()
    rng = random.Random(3951)
    cases.data = data
    for i in range(6):
        order = list(range(len(names)))
        rng.shuffle(order)
        for k in order:
            size = names[k]
            for build in ['worker',tag][::1 if (i+k)%2 == 0 else -1]:
                cases.run(tag+'groups', build, size, 'default', 'keep', i, wire='wire-edge', seed=seed)
