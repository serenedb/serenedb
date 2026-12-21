import csv
import json
from pathlib import Path
from statistics import median

import results
from summarize import bench


root = Path(__file__).parent
out = root / 'report'
out.mkdir(exist_ok=True)


def save(name, rows):
    with (out / (name + '.csv')).open('w', newline='') as stream:
        writer = csv.DictWriter(stream, fieldnames=list(rows[0]), lineterminator='\n')
        writer.writeheader()
        writer.writerows(rows)


def export_http():
    pairs = []
    for folder, versions, names in [
        ('largeclients', ['preid', 'before', 'mark'], results.large),
        ('markconcurrent', ['ref', 'mark'], results.small),
        ('workerpairs', ['before', 'mark', 'worker', 'combined'], results.large + results.small),
        ('longruns', ['mark', 'worker', 'combined'], ['feeder', 'spaced', 'g500']),
        ('nocompact', ['mark', 'worker', 'combined'], ['e256']),
        ('mergebasepairs', ['mergebase', (root/'final-build').read_text().strip()], results.large + results.small),
        ('pendinghttp', ['mark', 'pending'], results.pending),
        ('workerhttp', ['mark', 'worker', 'combined'], results.pending),
        ('workeredge', ['mark', 'worker', 'combined'], ['mix16k', 'groupgen', 'conflict', 'single']),
        ('pendingedge', ['mark', 'pending'], ['mix16k', 'groupgen', 'conflict', 'single']),
        ('pendinginserts', ['mark', 'pending'], ['feeder', 'g500', 'explicit', '8m']),
    ]:
        results.http(folder, versions, names)
        affinity = '0-31' if folder in ('largeclients', 'pendinghttp') else '8-23'
        with (results.out / (folder + '-pairs.csv')).open() as stream:
            for row in csv.DictReader(stream):
                pairs.append(dict(series=folder, cpus=affinity, **row))
        observations = []
        for path in sorted((root / 'harness' / folder).glob('*.json')):
            r = json.loads(path.read_text())
            times = ' '.join(str(t['end']-t['begin']) for t in r['rows'])
            observations.append(dict(
                size=r['size'], block=r['block'], build=r['build'], documents=r['documents'],
                requests=r['requests'], start_ns=r['start'], end_ns=r['end'],
                segments=r['state']['num_segments'], cpu_ms=r['cpu_ms'], wait_ms=r['sched_wait_ms'],
                idle_before=r['idle1'], idle_after=r['idle2'],
                cycles=int(r['counters']['cycles:u']), instructions=int(r['counters']['instructions:u']),
                latency_ns=times))
        save(folder, observations)
    save('http', pairs)
    profiles = []
    for folder, affinity in [('wideprofile', '0-31'), ('markprofile', '8-23'), ('focus', '8-23')]:
        results.profiles(folder)
        with (results.out / (folder + '.csv')).open() as stream:
            for row in csv.DictReader(stream):
                profiles.append(dict(series=folder, cpus=affinity, **row))
    save('profiles', profiles)


def export_micro():
    data = []

    def compare(stage, base, trial, key, a, b):
        delta = [100 * (y / x - 1) for x, y in zip(a, b, strict=True)]
        data.append(dict(series=stage, base=base, trial=trial, case=key,
                         samples=len(delta), base_us=round(1000 * median(a), 5),
                         trial_us=round(1000 * median(b), 5),
                         median_pct=round(median(delta), 2), faster=sum(t < 0 for t in delta),
                         low_pct=round(min(delta), 2), high_pct=round(max(delta), 2),
                         base_ns=' '.join(str(round(t * 1e6, 3)) for t in a),
                         trial_ns=' '.join(str(round(t * 1e6, 3)) for t in b)))

    for stage, base, trial, ids, pattern in [
        ('scan', 'ref', 'mark', range(1, 5), 'mb-scan{}-{}'),
        ('source', 'mark', 'worker', range(1, 5), 'mb-worker-micro{}-{}'),
        ('source', 'mark', 'combined', range(1, 5), 'mb-combined-micro{}-{}'),
        ('metadata', 'ref', 'mark', [''], 'mb-meta{}-{}'),
        ('profile', 'ref', 'mark', ['gen', 'explicit', 'spaced'], 'perf-{}-{}'),
    ]:
        measurements = {}
        for version in (base, trial):
            records = {}
            for i in ids:
                prefix = pattern.format(i, version)
                assert (root / (prefix + '.ok')).exists()
                for key, value in bench(prefix + '.json').items():
                    records.setdefault(key, []).append(value)
            measurements[version] = records
        assert records.keys() == measurements[base].keys()
        for key in records:
            compare(stage, base, trial, key, measurements[base][key], records[key])
    for stage, name, base, trial in [
        ('binding', 'binding-mark', 'literals', 'id_list'),
        ('matching', 'statuses-returns', 'false', 'true'),
    ]:
        assert (root / ('mb-' + name + '.ok')).exists()
        records = bench('mb-' + name + '.json')
        for key in records:
            if base in key:
                compare(stage, base, trial, key, [records[key]], [records[key.replace(base, trial)]])
    save('micro', data)


def export_fixed():
    rows = []
    for path in sorted((root / 'fixed-stats').glob('*.json')):
        assert path.with_suffix('.ok').stat().st_size
        size, threads, repeat, order, version = path.stem.split('-')
        counters = {}
        with path.with_suffix('.stat').open() as stream:
            for parts in csv.reader(stream, delimiter=';'):
                if len(parts) > 2:
                    counters[parts[2]] = int(parts[0])
        r, = json.loads(path.read_text())['benchmarks']
        assert r['iterations'] == int(repeat) * int(threads) and r['time_unit'] == 'ns'
        rows.append(dict(kib=size, threads=threads, iterations=r['iterations'], order=order, build=version,
                         elapsed_ns=round(r['real_time'], 3),
                         cycles=counters['cycles:u'], instructions=counters['instructions:u']))
    if rows:
        assert len(rows) == 12
        save('fixed', rows)


if __name__ == '__main__':
    export_fixed()
    export_micro()
    export_http()
