import random
import runpy

import cases


names = ['feeder', 'spaced', 'g500']
cases.data = cases.here / 'longer'
cases.data.mkdir(exist_ok=True)
requests = 1024
for size in names:
    cases.compare.sizes[size] = requests
    stats = cases.data / f'{size}.stats'
    if stats.is_file():
        continue
    source = cases.compare.data if size == 'feeder' else cases.here / 'inputs'
    length = 0
    for i in range(requests):
        body = (source / f'{size}-{i % 128}').read_bytes()
        if size != 'g500':
            assert body.count(b'"v-') == 500
            body = body.replace(b'"v-', b'"' + bytes([ord('a') + i // 128]) + b'-')
        (cases.data / f'{size}-{i}').write_bytes(body)
        length += len(body)
    stats.write_text(f'{500 * requests} {length}')

rng = random.Random(3951)
for i in range(6):
    order = list(range(len(names)))
    rng.shuffle(order)
    for k in order:
        builds = ['mark', 'worker'][::1 if (i + k) % 2 == 0 else -1]
        builds.insert(((i + k) // 2) % 3, 'combined')
        for build in builds:
            cases.run('longruns', build, names[k], 'default', 'keep', i)

runpy.run_path(cases.here / 'segments.py')
