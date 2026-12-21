import base64
import random
import sys

import cases
import groupcontrol
import results


def prepare_random():
    output = cases.here / 'longer'
    if (output / 'random500.stats').is_file():
        return
    random_ids = random.Random(3951)
    total = 0
    for i in range(512):
        body = (output / f'g500-{i}').read_bytes().splitlines(keepends=True)
        assert len(body) == 1000
        for at in range(0, len(body), 2):
            key = base64.urlsafe_b64encode(random_ids.randbytes(15))
            body[at] = b'{"index":{"_id":"' + key + b'","_index":"bench"}}\n'
        payload = b''.join(body)
        (output / f'random500-{i}').write_bytes(payload)
        total += len(payload)
    (output / 'random500.stats').write_text(f'{512*500} {total}')


def compare(tag, suffix, names, seed):
    rng = random.Random(seed)
    versions = ['worker', tag]
    for block in range(6):
        order = list(range(len(names)))
        rng.shuffle(order)
        for k in order:
            missing = names[k] == 'missing'
            cases.data = groupcontrol.data if missing else cases.here / 'longer'
            opts = dict(wire='wire-edge', seed=groupcontrol.seed) if missing else {}
            for version in versions[::1 if (k + block) % 2 == 0 else -1]:
                cases.run(tag + suffix, version, names[k], 'default', 'keep', block, **opts)
    results.http(tag + suffix, versions, names)


if __name__ == '__main__':
    tag = sys.argv[1]
    cases.compare.sizes.update({'g500':1024, 'feeder':1024, 'spaced':1024, 'random500':512})
    prepare_random()
    compare(tag, 'random', ['random500'], 3951)
    repeat = ['g500','feeder','missing']
    if tag == 'cursor':
        repeat += ['spaced','random500']
    compare(tag, 'repeat1', repeat, 3952)
    compare(tag, 'repeat2', repeat, 3953)
