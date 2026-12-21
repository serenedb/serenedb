import argparse
import concurrent.futures
import json
import os
from pathlib import Path
import signal
import statistics
import subprocess
import sys
import time
import types

sys.path.insert(0, str(Path.cwd() / 'scripts/perf'))
import es_ingest as bench

root = Path(__file__).parent
data = root / 'bench-data'
data.mkdir(exist_ok=True)
sizes = {'2.7m': 64, '19m': 16, '8m': 24}
sizes.update({'explicit': 64, 'feeder': 128})

def prepare():
    for size, requests in sizes.items():
        if (data / f'{size}.stats').exists():
            continue
        rows = 0
        total = 0
        for i in range(requests):
            if size in ('explicit', 'feeder'):
                limit = 500 if size == 'feeder' else 16000
                lines = (data / f'2.7m-{i % 64}').read_bytes().splitlines(keepends=True)
                payload = b''.join(b'{"index":{"_id":"v-%d","_index":"bench"}}\n' % (rows+j)
                                   + doc for j,doc in enumerate(lines[1:2*limit:2]))
                n = limit
                assert payload.count(b'\n') == 2*limit
            else:
                payload, n = bench.make_chunk(rows, bench.parse_size(size))
            bench.CurlPath(types.SimpleNamespace(http_port=0),
                           str(data / f'{size}-{i}'), payload)
            rows += n
            total += len(payload)
        print(size, rows, total, flush=True)
        (data / f'{size}.stats').write_text(f'{rows} {total}')

def busy(pid=-1):
    ps = subprocess.check_output(
        ['ps', '-e', '-o', 'pid=,etimes=,comm='], text=True)
    tasks = []
    for entry in ps.splitlines():
        process, elapsed, command = entry.split(None, 2)
        if int(process) == pid:
            continue
        if command in ('clang++', 'clang', 'cc1plus', 'ninja', 'ctest',
                       'pytest', 'ld.lld', 'rustc', 'serenedb', 'exe') or (
                command == 'serened' and int(elapsed) < 60):
            tasks.append(entry.strip())
    return tasks

def run(tag, build, size, clients):
    prefix = 'profile-' if args.profile else ''
    path = root / f'{prefix}{tag}-{build}-{size}-{clients}'
    def loadcheck(when):
        busy_tasks = busy()
        if busy_tasks and tag != 'trial':
            print(f'BUSY {when}', busy_tasks[:4], flush=True)
            raise SystemExit(75)
        with open(f'{path}.{when}', 'w') as log:
            subprocess.run(['top', '-b', '-n', '2', '-d', '1', '-o', '%CPU'],
                           stdout=log, check=True)
        text = Path(f'{path}.{when}').read_text()
        idle = float(text.split('%Cpu(s):')[-1].split(' id,')[0].split(',')[-1])
        if tag != 'trial' and (idle < 95 or busy()):
            print('DISCARD busy', when, idle, flush=True)
            raise SystemExit(75)
        return idle
    expected, total = map(int,(data / f'{size}.stats').read_text().split())
    initial = loadcheck('before')
    server = bench.Server(str(root / f'{build}-bin' / 'serened'))
    try:
        if tag == 'nocompact':
            with server.connect() as control:
                with control.cursor() as cur:
                    cur.execute('ALTER TABLE es.bench SET (compaction_interval = 0)')
        pid = server.proc.pid
        senders = []
        for i in range(sizes[size]):
            sender = bench.CurlPath.__new__(bench.CurlPath)
            sender.url = f'http://127.0.0.1:{server.http_port}/{bench.INDEX}/_bulk'
            if size in ('explicit', 'feeder'):
                sender.url = f'http://127.0.0.1:{server.http_port}/_bulk'
            sender.file = str(data / f'{size}-{i}')
            senders.append(sender)
        interrupted = []
        with concurrent.futures.ThreadPoolExecutor(clients) as pool:
            if args.profile:
                counters = subprocess.Popen(
                    ['perf', 'record', '-c', '2000003', '-e', 'cycles:u', '--call-graph', 'fp',
                     '--no-buildid', '-p', str(pid), '-o', f'{path}.data'])
            else:
                counters = subprocess.Popen(
                    ['perf', 'stat', '--no-big-num', '-x', ';', '-e', 'cycles:u,instructions:u',
                     '-p', str(pid), '-o', f'{path}.perf'])
            time.sleep(.08)
            interrupted.extend(busy(pid))
            cpu = bench.cpu_ms(pid)
            start = time.perf_counter()
            futures = [pool.submit(bench.wall_ms, sender) for sender in senders]
            remaining = set(futures)
            while remaining:
                finished, remaining = concurrent.futures.wait(remaining, timeout=.4)
                if remaining:
                    interrupted.extend(busy(pid))
            wall = time.perf_counter() - start
            cpu = bench.cpu_ms(pid) - cpu
            counters.send_signal(signal.SIGINT)
            counters.wait(timeout=10)
            times = [f.result() for f in futures]
        rss = bench.peak_rss_mb(pid)
        count = server.count()
        if count != expected:
            raise RuntimeError(f'{count} != {expected}')
    finally:
        server.stop()
    if interrupted and tag != 'trial':
        print('DISCARD overlap', interrupted[:4], flush=True)
        raise SystemExit(75)
    final = loadcheck('after')
    result = dict(tag=tag, build=build, size=size, clients=clients, docs=count,
                  mibs=round(total/2**20/wall, 2), median_ms=round(statistics.median(times), 2),
                  p99_ms=round(bench.percentile(times, .99), 2),
                  wall_s=round(wall, 3), cpu_s=cpu/1000, rss_mb=round(rss, 1),
                  idle_before=initial, idle_after=final)
    for line in ([] if args.profile else Path(f'{path}.perf').read_text().splitlines()):
        if ';' in line:
            value, _, event, *_ = line.split(';')
            if value.isdigit():
                result[event.split(':')[0] + '_per_doc'] = round(int(value) / count, 1)
    print(json.dumps(result), flush=True)
    result['latencies_ms'] = times
    Path(f'{path}.json').write_text(json.dumps(result))

if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('tag')
    parser.add_argument('builds', nargs='*')
    parser.add_argument('--profile', action='store_true')
    parser.add_argument('--cases', default='19m/1,2.7m/1,19m/8,2.7m/8')
    args = parser.parse_args()
    if args.tag == 'prepare':
        prepare()
    else:
        for i,case in enumerate(args.cases.split(',')):
            size, clients = case.split('/')
            for build in args.builds[::1 if i%2 == 0 else -1]:
                prefix = 'profile-' if args.profile else ''
                if not (root / f'{prefix}{args.tag}-{build}-{size}-{clients}.json').exists():
                    run(args.tag, build, size, int(clients))
