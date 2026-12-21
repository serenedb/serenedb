import cases
import results


names = {'tiny64k': (64, 1024), 'tiny8m': (8192, 24)}
cases.data = cases.here / 'scan-inputs'
cases.data.mkdir(exist_ok=True)
cases.bench.MAPPING = {
    'mappings': {'properties': {'title': {'type': 'keyword'}, 'year': {'type': 'integer'}}}
}
for size, (kib, requests) in names.items():
    cases.compare.sizes[size] = requests
    stats = cases.data / f'{size}.stats'
    if stats.is_file():
        continue
    total = 0
    key = 0
    for i in range(requests):
        body = bytearray()
        while len(body) < kib * 1024:
            body.extend(b'{ "index" : { "_id" : "v-%d" , "_index" : "bench" } }\r\n' % key)
            body.extend(b'{"title":"Blue sky","year":%d}\n' % (2000 + key % 25))
            key += 1
        total += len(body)
        (cases.data / f'{size}-{i}').write_bytes(body)
    stats.write_text(f'{key} {total}')

for i in range(6):
    for n, size in enumerate(names):
        for build in ['worker', 'cursor'][::1 if (i + n) % 2 == 0 else -1]:
            cases.run('cursorscan', build, size, 'default', 'keep', i)
results.http('cursorscan', ['worker', 'cursor'], list(names))
