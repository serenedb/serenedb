import csv
import json
from pathlib import Path
from statistics import median

import results
from summarize import bench


root = Path(__file__).parent
out = root / 'report'
out.mkdir(exist_ok=True)
candidates = ['actions', 'grouped', 'slots', 'near', 'chunk', 'seek', 'step', 'gallop', 'lean', 'cursor', 'fields']


def save(name, rows):
    with (out / (name + '.csv')).open('w', newline='') as stream:
        writer = csv.DictWriter(stream, fieldnames=list(rows[0]), lineterminator='\n')
        writer.writeheader()
        writer.writerows(rows)


def export_http():
    pairs = []
    series = [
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
    ]
    captures = [('wideprofile', '0-31'), ('markprofile', '8-23'), ('focus', '8-23')]
    if (root / 'boundsfocus.md').exists():
        series.append(('boundsfocus', ['worker', 'bounds'], ['cycle', 'present', 'missing', 'partial']))
    if (results.out / 'cursorscan-pairs.csv').exists():
        series.append(('cursorscan', ['worker', 'cursor'], ['tiny64k', 'tiny8m']))
    if (results.out / 'fieldsshort-pairs.csv').exists():
        series.append(('fieldsshort', ['worker','cursor','fields'], ['cycle','replace','missing']))
    if (results.out / 'fieldshttp-pairs.csv').exists():
        series.append(('fieldshttp', ['mark','worker','cursor','fields'],
                       ['cycle', 'groupgen', 'replace', 'mix500', 'feeder', 'spaced', 'g500',
                        'random500', '2.7m', '19m', '96m', 'e256', 'tiny64k', 'tiny8m', 'rotated']))
    if (results.out / 'reservation-pairs.csv').exists():
        series.append(('reservation', ['worker', 'gallop', 'lean'],
                       ['2.7m','8m','19m','32m','64m','96m','feeder','g500','spaced','mix500']))
    for tag in candidates:
        for suffix, shapes in [
            ('vsworker', results.large + results.small + results.pending +
             ['mix16k', 'groupgen', 'conflict', 'single', 'cycle']),
            ('controls', ['s19m', 'feeder', 'spaced', 'g500'] + (['mix500'] if tag in ('chunk','seek','step','gallop','cursor') else [])),
            ('interleaved', ['random500','uniform']),
            ('no_compaction', ['8m','19m','96m']),
            ('groups', results.pending + ['groupgen', 'conflict', 'cycle', 'mix16k']),
        ]:
            if (root / (tag + suffix + '.md')).exists() or (
                    suffix == 'no_compaction' and (results.out / (tag + suffix + '-pairs.csv')).exists()):
                series.append((tag + suffix, ['worker', tag], shapes))
        if (results.out / (tag+'direct-pairs.csv')).exists():
            series.append((tag+'direct', ['gallop', tag],
                           ['96m','32m','8m','19m','random500','mix500','e256']))
        if (results.out / (tag+'tuned-pairs.csv')).exists():
            shapes = results.pending + ['groupgen','conflict','cycle','mix16k','feeder','spaced',
                                        'g500','mix500','random500','19m','e256','96m']
            if tag == 'cursor':
                shapes = ['cycle','groupgen','feeder','g500','mix500','19m','96m','e256']
            series.append((tag+'tuned', ['mark', tag], shapes))
        for suffix in ['vsworkerprofile', 'longprofile', 'interleavedprofile', 'generatedprofile']:
            folder = tag + suffix
            if (results.out / (folder + '.csv')).exists():
                captures.append((folder, '8-23'))
        repeat = ['g500','feeder','missing']
        if tag == 'cursor':
            repeat += ['spaced','random500']
        for suffix, shapes in [('random', ['random500']), ('repeat1', repeat), ('repeat2', repeat)]:
            if (results.out / (tag+suffix+'-pairs.csv')).exists():
                if tag == 'fields':
                    names = ['feeder','rotated','cycle','missing'] + (['single'] if suffix == 'repeat1' else [])
                    series.append((tag+suffix, ['worker','cursor',tag], names))
                else:
                    series.append((tag+suffix, ['worker', tag], shapes))
    for folder, versions, names in series:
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
        if folder == 'fieldshttp':
            for block in range(6):
                save(f'{folder}-{block}', [r for r in observations if r['block'] == block])
        elif folder in ('galloptuned', 'reservation'):
            for block in (0, 2, 4):
                save(f'{folder}-{block}', [r for r in observations if block <= r['block'] < block+2])
        else:
            save(folder, observations)
    save('http', pairs)
    profiles = []
    for folder, affinity in captures:
        results.profiles(folder)
        with (results.out / (folder + '.csv')).open() as stream:
            for row in csv.DictReader(stream):
                profiles.append(dict(series=folder, cpus=affinity, **row))
    save('profiles', profiles)
    symbols = []
    for folder, _ in captures:
        if not folder.endswith(('longprofile', 'interleavedprofile', 'generatedprofile')):
            continue
        for path in sorted((root / 'harness' / folder).glob('*.json')):
            r = json.loads(path.read_text())
            for line in path.with_suffix('.report').read_text().splitlines():
                fields = line.split(maxsplit=7)
                if len(fields) != 8 or fields[4] != 'sdb_worker' or fields[6] != '[.]':
                    continue
                name = fields[-1].replace('(anonymous namespace)::', '').split()[0].split('(')[0]
                if name in ['irs::PieceTermReader::Lookup', 'irs::PieceTermReader::LookupBatch',
                            'irs::LowerBoundFrom', 'irs::PieceTermIterator<false>::seek_ge',
                            'irs::PieceTermReader::LowerBound', 'irs::BooleanFilter::PrepareSegment',
                            'sdb::search::KeyProbe::FirstMatchSorted', 'sdb::connector::EsBatch::Parse',
                            'sdb::connector::EsWriteGroups::Next'] or name.startswith('__memcmp_'):
                    symbols.append(dict(series=folder, size=r['size'], build=r['build'], block=r['block'],
                                        symbol=name, inclusive_pct=fields[0].rstrip('%'),
                                        self_pct=fields[2].rstrip('%')))
    if symbols:
        save('symbols', symbols)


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

    stages = [
        ('scan', 'ref', 'mark', range(1, 5), 'mb-scan{}-{}'),
        ('source', 'mark', 'worker', range(1, 5), 'mb-worker-micro{}-{}'),
        ('source', 'mark', 'combined', range(1, 5), 'mb-combined-micro{}-{}'),
        ('metadata', 'ref', 'mark', [''], 'mb-meta{}-{}'),
        ('profile', 'ref', 'mark', ['gen', 'explicit', 'spaced'], 'perf-{}-{}'),
    ]
    for tag in candidates:
        if (root / f'mb-{tag}-vs-worker-1-worker.ok').exists():
            stages.append((tag, 'worker', tag, range(1, 5), 'mb-'+tag+'-vs-worker-{}-{}'))
    for stage, base, trial, ids, pattern in stages:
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


def export_fixed(directory='fixed-stats'):
    rows = []
    for path in sorted((root / directory).glob('*.json')):
        assert path.with_suffix('.ok').stat().st_size
        *shape, size, threads, repeat, order, version = path.stem.split('-')
        counters = {}
        with path.with_suffix('.stat').open() as stream:
            for parts in csv.reader(stream, delimiter=';'):
                if len(parts) > 2:
                    counters[parts[2]] = int(parts[0])
        r, = json.loads(path.read_text())['benchmarks']
        assert r['iterations'] == int(repeat) * int(threads) and r['time_unit'] == 'ns'
        row = dict(kib=size, threads=threads, iterations=r['iterations'], order=order, build=version,
                   elapsed_ns=round(r['real_time'], 3),
                   cycles=counters['cycles:u'], instructions=counters['instructions:u'])
        if shape:
            row['case'] = r['name']
        rows.append(row)
    if rows:
        assert len(rows) == (12 if directory == 'fixed-stats' else 32)
        save('fixed' if directory == 'fixed-stats' else directory, rows)


def export_scan_samples(tag):
    rows = []
    for path in sorted((root / 'scan-review-data').glob(tag+'-*.report')):
        assert path.with_suffix('.ok').stat().st_size
        _, order, version = path.stem.split('-')
        r, = json.loads(path.with_suffix('.json').read_text())['benchmarks']
        assert r['iterations'] == 128 and r['time_unit'] == 'ns'
        report = path.read_text().splitlines()
        cycles, = [int(line.split()[-1]) for line in report if line.startswith('# Event count')]
        samples = dict(order=order, build=version, case=r['name'], iterations=r['iterations'],
                       elapsed_ns=round(r['real_time'], 3), cycles=cycles)
        for symbol in ('WriteDocRow', 'WriteBulkPair', 'SetString', 'AddBlobToHeap', 'stage1', 'parse_string'):
            hits = [line.split()[1] for line in report if '::' + symbol + '(' in line]
            assert hits
            samples[symbol + '_self_pct'] = round(sum(float(t.rstrip('%')) for t in hits), 2)
        lookups = [line.split()[1] for line in report
                   if 'FlatHashMapPolicy<std::__2::basic_string<char' in line and
                   'unsigned long>>::iterator' in line and '::find_large<' in line]
        samples['field_lookup_shown'] = len(lookups)
        samples['field_lookup_self_pct'] = round(sum(float(t.rstrip('%')) for t in lookups), 2)
        rows.append(samples)
    if rows:
        assert len(rows) == 4
        save(tag+'-samples', rows)


if __name__ == '__main__':
    export_scan_samples('cursor')
    export_scan_samples('fields')
    export_fixed()
    for tag in candidates:
        for suffix in ('-fixed','-review'):
            if (root / (tag + suffix)).is_dir():
                export_fixed(tag + suffix)
    export_micro()
    export_http()
