import random
import sys

import cases
import edge
import pending


names = ['present', 'partial', 'missing', 'replace', 'groupgen', 'conflict', 'cycle',
         'mix16k', 'single', 'g500', 'feeder', 'spaced', 'explicit', '2.7m', '8m', '19m',
         '32m', '64m', '96m', 'e32', 'e64', 'e256', 's64']
cases.compare.sizes.update({'32m':16, '64m':16, '96m':16, 'e32':128, 'e64':64, 'e256':16,
                            's64':64, 'spaced':128, 'g500':128, 'cycle':64})


def prepare():
    total = 0
    for i in range(64):
        body = []
        for action in ('index', 'delete', 'create'):
            for k in range(i*256, (i+1)*256):
                body.append('{"'+action+'":{"_index":"bench","_id":"group-'+str(k)+'"}}\n')
                if action != 'delete':
                    body.append('{"size":2000}\n')
        data = ''.join(body).encode()
        (edge.data / f'cycle-{i}').write_bytes(data)
        total += len(data)
    (edge.data / 'cycle.stats').write_text(f'{64*768} {total}')


def run(tag, base='worker', profiles=False):
    rng = random.Random(3951)
    for block in range(1 if profiles else 6):
        order = list(range(len(names)))
        rng.shuffle(order)
        for k in order:
            size = names[k]
            args = {}
            if size in edge.sizes:
                cases.data = edge.data
                args = dict(wire='wire-edge', seed=edge.seed, url='/bench/_doc' if size == 'single' else None)
            elif size == 'cycle':
                cases.data = edge.data
                args = dict(seed=lambda server, name, n: n//3)
            elif size in pending.sizes:
                cases.data = pending.data
                args = dict(seed=pending.seed)
            elif size in ('spaced', 'g500'):
                cases.data = cases.here / 'inputs'
            elif size in ('e256', 'e32', 'e64', 's64', '32m', '64m', '96m'):
                cases.data = cases.here / 'larger'
            else:
                cases.data = cases.compare.data
            series = tag + 'vs' + base
            period = False
            if profiles:
                series += 'profile'
                if size not in ('present','partial','missing','replace','groupgen','conflict','cycle','mix16k','19m','e256'):
                    continue
                period = True if size in ('19m', 'e256') else 'short'
            for version in [base, tag][::1 if (k+block)%2 == 0 else -1]:
                cases.run(series,version,size,'default','keep',block,period,**args)


if __name__ == '__main__':
    prepare()
    run(*sys.argv[1:3])
    run(*sys.argv[1:3], profiles=True)
