import random
import sys

import cases


names = ['s19m', 'feeder', 'spaced', 'g500']


def shapes(tag):
    return names + (['mix500'] if tag in ('chunk','seek','step','gallop','cursor') else [])


def prepare_mixed():
    data = cases.here / 'longer'
    size = 0
    for i in range(1024):
        body = (data/f'feeder-{i}').read_bytes().splitlines(keepends=True)
        assert len(body) == 1000
        body[::4] = [b'{"index":{"_index":"bench"}}\n'] * 250
        payload = b''.join(body)
        assert len(payload) < 256 * 1024
        (data/f'mix500-{i}').write_bytes(payload)
        size += len(payload)
    (data/'mix500.stats').write_text(f'{1024*500} {size}')


def prepare_spaced():
    data = cases.here / 'larger'
    total = 0
    docs = 0
    for i in range(16):
        body = (data/f's64-{2*i}').read_bytes() + (data/f's64-{2*i+1}').read_bytes()
        end = body.find(b'\n{ "index"', 19*1024*1024)
        assert end > 0
        body = body[:end+1]
        assert body.count(b'\n') % 2 == 0
        docs += body.count(b'\n') // 2
        total += len(body)
        (data / f's19m-{i}').write_bytes(body)
    (data / 's19m.stats').write_text(f'{docs} {total}')


if __name__ == '__main__':
    tag = sys.argv[1]
    names = shapes(tag)
    if 'mix500' in names and not (cases.here/'longer'/'mix500.stats').is_file():
        prepare_mixed()
    if not (cases.here/'larger'/'s19m.stats').is_file():
        prepare_spaced()
    rng = random.Random(3951)
    cases.compare.sizes.update({'s19m':16, 'feeder':1024, 'spaced':1024, 'g500':1024, 'mix500':1024})
    for i in range(6):
        order = list(range(len(names)))
        rng.shuffle(order)
        for k in order:
            size = names[k]
            cases.data = cases.here / ('larger' if size == 's19m' else 'longer')
            for build in ['worker',tag][::1 if (i+k)%2 == 0 else -1]:
                cases.run(tag+'controls', build, size, 'default', 'keep', i)
