import base64
import random
import sys

import cases


cases.data = cases.here / 'longer'
cases.compare.sizes.update({'random500':512, 'uniform':2048})


def prepare():
    if (cases.data / 'uniform.stats').is_file():
        return
    rng = random.Random(3951)
    total = 0
    for i in range(2048):
        body = (cases.data / f'g500-{i % 1024}').read_bytes().splitlines(keepends=True)
        assert len(body) == 1000
        for at in range(0, len(body), 2):
            key = base64.urlsafe_b64encode(rng.randbytes(15))
            body[at] = b'{"index":{"_id":"' + key + b'","_index":"bench"}}\n'
        payload = b''.join(body)
        if i < 512:
            assert payload == (cases.data / f'random500-{i}').read_bytes()
        (cases.data / f'uniform-{i}').write_bytes(payload)
        total += len(payload)
    (cases.data / 'uniform.stats').write_text(f'{2048*500} {total}')


tag, phase = sys.argv[1:]
profile = phase == 'profile'
name = tag + 'interleaved' + ('profile' if profile else '')
prepare()
for i in range(2 if profile else 6):
    for k, size in enumerate(['random500', 'uniform']):
        for build in ['worker',tag][::1 if (i+k)%2 else -1]:
            period = ('short' if k == 0 else True) if profile else False
            cases.run(name, build, size, 'default', 'keep', i, period)
