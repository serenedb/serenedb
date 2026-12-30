"""gate.py <plan.json> <directory of sides> <output directory> [--data dir] [--only regex] [--minutes n] [--here]: is a pull request dearer than main anywhere.
Every statement of statements.tsv runs on a server of its own per side, the sides in turns: its first, second, third and three more runs (settled), pinned to 1, 4 and 16 cores, many statements beside each other on cores of their own. Then a part of them
from disk, one after the other with an empty page cache. Counts cycles, instructions, page faults and cache misses of the server where the machine lets us (perf_event_open), time always. Compares the answers of the sides too. runs.tsv has every run, verdict.txt what is dearer than main"""
import argparse, collections, ctypes, fcntl, hashlib, json, math, multiprocessing, os, queue, random, re, shutil, signal, socket, statistics, struct, subprocess, sys, tempfile, time

HERE = os.path.dirname(os.path.abspath(__file__))
CLASSES = ('first', 'second', 'third', 'settled')
EVENTS = (('cycles', 0, 0), ('instructions', 0, 1), ('faults', 1, 2), ('misses', 0, 3))


def packet(kind, body):
    return kind + (len(body) + 4).to_bytes(4, 'big') + body


class Connection:
    def __init__(self, port, timeout=150):
        self.socket = socket.create_connection(('127.0.0.1', port), timeout=timeout)
        self.socket.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        self.buffer = b''
        start = (196608).to_bytes(4, 'big') + b'user\0postgres\0database\0postgres\0\0'
        self.socket.sendall((len(start) + 4).to_bytes(4, 'big') + start)
        self.wait()

    def wait(self):
        error, rows = None, []
        while True:
            while len(self.buffer) >= 5:
                size = int.from_bytes(self.buffer[1:5], 'big')
                if len(self.buffer) < 1 + size:
                    break
                kind, body, self.buffer = self.buffer[:1], self.buffer[5:1 + size], self.buffer[1 + size:]
                if kind == b'E':
                    error = body
                elif kind == b'D':
                    rows.append(body)
                elif kind == b'Z':
                    if error:
                        raise RuntimeError(re.sub(rb'\0[A-Z]?', b' ', error).decode(errors='replace')[:200])
                    return rows
            data = self.socket.recv(1 << 20)
            if not data:
                raise OSError('the server closed the connection')
            self.buffer += data

    def query(self, sql):
        begin = time.perf_counter()
        self.socket.sendall(packet(b'Q', sql.encode() + b'\0'))
        rows = self.wait()
        return (time.perf_counter() - begin) * 1e3, rows


class Counters:
    """the counters of all threads of a process, those that come later too"""
    libc = ctypes.CDLL(None, use_errno=True)
    number = {'x86_64': 298, 'aarch64': 241}.get(os.uname().machine, 298)
    missing = set()

    def __init__(self, pid):
        self.files = collections.defaultdict(list)
        for task in os.listdir(f'/proc/{pid}/task'):
            for name, kind, config in EVENTS:
                if name in Counters.missing:
                    continue
                attributes = ctypes.create_string_buffer(struct.pack('IIQQQQQIIQQ', kind, 72, config, 0, 0, 3, 1 | 2 | 1 << 5 | 1 << 6, 0, 0, 0, 0))
                fd = Counters.libc.syscall(Counters.number, attributes, int(task), -1, -1, 8)
                if fd >= 0:
                    self.files[name].append(fd)
                elif ctypes.get_errno() != 3:
                    Counters.missing.add(name)

    def call(self, request):
        for files in self.files.values():
            for fd in files:
                fcntl.ioctl(fd, request, 0)

    def count(self, work):
        self.call(0x2403)
        self.call(0x2400)
        result = work()
        self.call(0x2401)
        found = {}
        for name, files in self.files.items():
            total = 0
            for fd in files:
                value, enabled, running = struct.unpack('QQQ', os.read(fd, 24))
                total += value * enabled / running if running else value
            found[name] = total
        return result, found

    def close(self):
        for files in self.files.values():
            for fd in files:
                os.close(fd)


class Server:
    def __init__(self, binary, data, cores, threads, where, settings=()):
        self.directory = tempfile.mkdtemp(prefix='run.', dir=where)
        shutil.copytree(data, self.directory, dirs_exist_ok=True, copy_function=lambda a, b, **_: os.link(a, b) if f'{os.sep}segments{os.sep}' in a else shutil.copy2(a, b))
        with socket.socket() as probe:
            probe.bind(('127.0.0.1', 0))
            port = probe.getsockname()[1]
        self.log = open(self.directory + '.log', 'w')
        self.process = subprocess.Popen([binary, self.directory, f'--listen=postgres://127.0.0.1:{port}', f'--cpu_threads={threads}'], stdout=self.log, stderr=subprocess.STDOUT, preexec_fn=lambda: cores and os.sched_setaffinity(0, cores))
        self.pid = self.process.pid
        begin = time.time()
        while True:
            try:
                self.connection = Connection(port)
                break
            except OSError:
                if self.process.poll() is not None or time.time() - begin > 120:
                    text = open(self.directory + '.log', errors='replace').read()[-600:]
                    self.stop()
                    raise OSError('the server does not start: ' + text)
                time.sleep(0.01)
        for setting in (f'SET threads = {threads}', *settings):
            self.connection.query(setting)

    def stop(self):
        if self.process.poll() is None:
            self.process.kill()
        self.process.wait()
        self.log.close()
        shutil.rmtree(self.directory, ignore_errors=True)
        try:
            os.remove(self.directory + '.log')
        except OSError:
            pass

    def read(self):
        return int(re.search(r'read_bytes: (\d+)', open(f'/proc/{self.pid}/io').read())[1])


def cores_by_cache():
    """one logical processor list per physical core, those that share a third level cache beside each other"""
    allowed = os.sched_getaffinity(0)
    base = '/sys/devices/system/cpu/cpu{}/'
    found = {}
    for cpu in sorted(allowed):
        try:
            siblings = open(base.format(cpu) + 'topology/thread_siblings_list').read().strip()
        except OSError:
            siblings = str(cpu)
        try:
            cache = open(base.format(cpu) + 'cache/index3/shared_cpu_list').read().strip()
        except OSError:
            cache = '0'
        found.setdefault((cache, siblings), []).append(cpu)
    first = {key: min(cpus) for key, cpus in found.items()}
    caches = {}
    for (cache, _), cpu in first.items():
        caches[cache] = min(caches.get(cache, cpu), cpu)
    return [found[key] for key in sorted(found, key=lambda key: (caches[key[0]], first[key]))]


def places(threads, most):
    """sets of cores for servers that run beside each other, spread over the machine"""
    cores = cores_by_cache()
    sets = [sum(cores[i:i + threads], []) for i in range(0, len(cores) - threads + 1, threads)] or [sum(cores, [])]
    step = max(1, len(sets) // most)
    return sets[::step][:most]


def empty_cache(data):
    for path, _, names in os.walk(data):
        for name in names:
            fd = os.open(os.path.join(path, name), os.O_RDONLY)
            os.fsync(fd)
            os.posix_fadvise(fd, 0, 0, os.POSIX_FADV_DONTNEED)
            os.close(fd)


def measure(job, sides, data, where, cores, out, settings, cold=False, runs=6):
    name, sql, threads, turn = job
    order = list(sides)
    order = order[turn % len(order):] + order[:turn % len(order)]
    for side in order:
        binary, extra = sides[side]
        head = [name, side, str(threads), str(turn)]
        try:
            if cold:
                empty_cache(data)
            server = Server(binary, data, cores, threads, where, (*settings, *extra))
        except (OSError, RuntimeError) as error:
            out.write('\t'.join([*head, 'start', str(error).replace('\n', ' ')[:200]]) + '\n')
            continue
        try:
            counters = Counters(server.pid)
            for run in range(1, runs + 1):
                before = server.read() if cold else 0
                (took, rows), found = counters.count(lambda: server.connection.query(sql))
                read = server.read() - before if cold else 0
                digest = hashlib.md5(b'\n'.join(sorted(rows))).hexdigest()[:10] if run == 1 else ''
                out.write('\t'.join([*head, f'disk{run}' if cold else str(run), *(f'{found[e]:.0f}' if e in found else '' for e, _, _ in EVENTS), f'{took:.3f}', str(read), digest]) + '\n')
            counters.close()
        except (OSError, RuntimeError, socket.timeout) as error:
            dead = server.process.poll()
            out.write('\t'.join([*head, 'died' if dead is not None else 'error', str(error).replace('\n', ' ')[:200]]) + '\n')
        finally:
            server.stop()
    out.flush()


def work(jobs, sides, data, where, cores, path, settings, deadline, left):
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(1))
    with open(path, 'a') as out:
        while True:
            try:
                job = jobs.get(timeout=2)
            except queue.Empty:
                return
            if time.time() > deadline:
                with left.get_lock():
                    left.value += 1
                continue
            measure(job, sides, data, where, cores, out, settings)


def phase(statements, threads, rounds, most, sides, data, where, path, settings, deadline, pin=True):
    jobs, left = multiprocessing.Queue(), multiprocessing.Value('i', 0)
    order = statements[:]
    for turn in range(rounds):
        random.Random(turn).shuffle(order)
        for name, sql in order:
            jobs.put((name, sql, threads, turn))
    sets = places(threads, most) if pin else [[]] * most
    begin = time.time()
    workers = [multiprocessing.Process(target=work, args=(jobs, sides, data, where, set(cores) or None, f'{path}.{threads}.{i}', settings, deadline, left)) for i, cores in enumerate(sets)]
    for worker in workers:
        worker.start()
    whole, said = rounds * len(statements), time.time()
    while any(worker.is_alive() for worker in workers):
        time.sleep(0.5)
        if time.time() - said > 30:
            said = time.time()
            print(f'{threads} threads: {whole - jobs.qsize()} of {whole} after {said - begin:.0f} s', flush=True)
    print(f'{threads} threads: {len(statements)} statements, {rounds} rounds, {len(sets)} servers beside each other, {time.time() - begin:.0f} s' + (f', no time left for {left.value} of {rounds * len(statements)}' if left.value else ''), flush=True)


def make(binary, data, hits, rows):
    """all tables of the statements, made by main"""
    os.makedirs(data)
    server = Server.__new__(Server)
    server.directory, server.log = data, open(data + '.log', 'w')
    with socket.socket() as probe:
        probe.bind(('127.0.0.1', 0))
        port = probe.getsockname()[1]
    server.process = subprocess.Popen([binary, data, f'--listen=postgres://127.0.0.1:{port}'], stdout=server.log, stderr=subprocess.STDOUT)
    while True:
        try:
            connection = Connection(port, 1800)
            break
        except OSError:
            if server.process.poll() is not None:
                sys.exit('main does not start: ' + open(data + '.log').read()[-2000:])
            time.sleep(0.05)
    begin = time.time()
    if hits:
        create = open(HERE + '/create.sql').read().strip().rstrip(';')
        connection.query(create + ' WITH (compaction_interval = 0)')
        files = ', '.join(f"'{name}'" for name in hits)
        connection.query('SET threads = 16')
        connection.query(f'INSERT INTO hits SELECT * REPLACE (make_date(EventDate) AS EventDate, make_timestamp_ms(EventTime * 1000) AS EventTime, make_timestamp_ms(ClientEventTime * 1000) AS ClientEventTime, make_timestamp_ms(LocalEventTime * 1000) AS LocalEventTime) FROM read_parquet([{files}], binary_as_string = True)')
        connection.query('VACUUM (FLUSH_TABLE) hits')
        print(f'hits: {time.time() - begin:.0f} s', flush=True)
    for statement in open(HERE + '/tables.sql').read().split(';\n'):
        statement = statement.strip().rstrip(';')
        if statement and (hits or not re.search(r'\bFROM (hits|few)\b', statement)):
            try:
                connection.query(statement)
            except RuntimeError as error:
                print('a table is missing:', statement[:120].replace('\n', ' '), str(error)[:160], flush=True)
    connection.query('CHECKPOINT') if rows else None
    server.process.send_signal(signal.SIGTERM)
    server.process.wait()
    server.log.close()
    print(f'tables: {time.time() - begin:.0f} s, {sum(os.path.getsize(os.path.join(p, f)) for p, _, fs in os.walk(data) for f in fs) / 1e9:.1f} GB', flush=True)


def ratio(values, base):
    found = [values[turn] / base[turn] for turn in values if base.get(turn)]
    return (statistics.median(found), sum(x > 1 for x in found), len(found)) if found else (1.0, 0, 0)


def verdict(path, out, least=1.0, noise=3.0, shown=60):
    """what is dearer than main: instructions by more than least percent, or cycles (time without counters) by more than noise percent in every round, of five rounds in four"""
    runs, answers, broken = collections.defaultdict(lambda: collections.defaultdict(lambda: collections.defaultdict(list))), collections.defaultdict(dict), []
    for line in open(path):
        x = line.rstrip('\n').split('\t')
        name, side, threads, turn, run = x[:5]
        if run in ('start', 'died', 'error'):
            broken.append((run, side, name, threads, x[5]))
            continue
        kind = run if run.startswith('disk') else CLASSES[min(int(run), 4) - 1]
        for metric, value in zip(('cycles', 'instructions', 'faults', 'misses', 'ms', 'read'), x[5:11]):
            if value:
                runs[name, int(threads), kind][metric][side].append((int(turn), float(value)))
        if len(x) > 11 and x[11]:
            answers[name, side].setdefault(x[11], []).append((threads, turn))
    sides = list(dict.fromkeys(side for metrics in runs.values() for side in metrics['ms']))
    main, text = 'main', []
    say = lambda line='': text.append(line)
    for kind, side, name, threads, error in broken[:40]:
        say(f'{kind.upper()}: {side}, {threads} threads: {name}: {error}')
    names = list(dict.fromkeys(name for name, _, _ in runs))
    for name in names:
        base = set(answers.get((name, main), {}))
        for side in sides:
            mine = set(answers.get((name, side), {}))
            if len(base) == 1 and mine and mine != base:
                say(f'ANSWER: {side} differs from main: {name}: {dict(answers[name, side])} instead of {base}')
    lowest = lambda pairs: {turn: min(v for t, v in pairs if t == turn) for turn, _ in pairs}
    for side in sides:
        if side == main:
            continue
        rows, total, sums = [], collections.Counter(), collections.defaultdict(list)
        for (name, threads, kind), metrics in runs.items():
            pick = {metric: ratio(lowest(found[side]), lowest(found[main])) for metric, found in metrics.items() if side in found and main in found}
            if 'ms' not in pick:
                continue
            total[threads, kind] += 1
            time_like = 'cycles' if 'cycles' in pick and threads == 1 and not kind.startswith('disk') else 'ms'
            sums[threads, kind, name.split('|')[0]].append(math.log(max(pick[time_like][0], 1e-3)))
            more, above, rounds = pick[time_like]
            typical = {metric: {s: statistics.median(v for _, v in found[s]) for s in (main, side) if s in found} for metric, found in metrics.items()}
            instructions = pick.get('instructions', (1.0, 0, 0))[0]
            work_more = typical.get('instructions', {}).get(side, 0) - typical.get('instructions', {}).get(main, 0)
            slower = more > 1 + noise / 100 and above >= rounds - (rounds >= 5) and rounds > 1 and typical['ms'][side] - typical['ms'][main] > 0.02
            if threads == 1 and instructions > 1 + least / 100 and work_more > 5e4 or slower:
                rows.append((not slower, kind, threads, -max(more, instructions), f"{'SLOWER' if slower else 'more work'} {kind:8} {threads:2} thr  {name[:60]:60} {typical['ms'][main]:9.2f} -> {typical['ms'][side]:9.2f} ms ({100 * (more - 1):+6.1f}% {time_like}, in {above} of {rounds})"
                             + (f"  instructions {typical['instructions'][main] / 1e6:9.2f} -> {typical['instructions'][side] / 1e6:9.2f} M ({100 * (instructions - 1):+5.1f}%)" if 'instructions' in typical and side in typical['instructions'] and main in typical['instructions'] else '')
                             + (f"  faults {typical['faults'][side] - typical['faults'][main]:+.0f}" if 'faults' in typical and side in typical['faults'] and main in typical['faults'] else '') + (f"  read {typical['read'][side] / 1e6:.1f} MB instead of {typical['read'][main] / 1e6:.1f}" if kind.startswith('disk') else '')))
        say()
        say(f'== {side} against main: ' + ', '.join(f'{kind} {threads} thr: {count} statements, {sum(r[1] == kind and r[2] == threads and not r[0] for r in rows)} slower, {sum(r[1] == kind and r[2] == threads and r[0] for r in rows)} with more work' for (threads, kind), count in sorted(total.items(), key=lambda x: (x[0][0], str(x[0][1])))))
        for (threads, kind), _ in sorted(total.items(), key=lambda x: (x[0][0], str(x[0][1]))):
            say(f'   geometric mean, {kind}, {threads} thr: ' + ', '.join(f'{group} {100 * (math.exp(statistics.mean(values)) - 1):+.1f}%' for (t, k, group), values in sums.items() if (t, k) == (threads, kind)))
        named = collections.Counter(row[4].split(' thr  ')[1][:60] for row in rows)
        for row in sorted(rows, key=lambda row: (-named[row[4].split(' thr  ')[1][:60]], row[4].split(' thr  ')[1][:60], row[:4])):
            say('   ' + row[4])
    open(out, 'w').write('\n'.join(text) + '\n')
    count = 0
    for line in text:
        count = 0 if not line.startswith('   ') else count + 1
        if count <= shown:
            print(line)
        elif count == shown + 1:
            print('   and more in verdict.txt')
    sys.stdout.flush()


def main():
    arguments = argparse.ArgumentParser()
    arguments.add_argument('plan'), arguments.add_argument('sides'), arguments.add_argument('out')
    arguments.add_argument('--data'), arguments.add_argument('--only', default='.'), arguments.add_argument('--minutes', type=float), arguments.add_argument('--here', action='store_true')
    a = arguments.parse_args()
    plan = json.load(open(a.plan))
    begin = time.time()
    end = begin + 60 * (a.minutes or plan.get('minutes', 38))
    os.makedirs(a.out, exist_ok=True)
    where = os.path.abspath(a.out if a.here else os.path.dirname(os.path.abspath(a.sides)))
    sides = {}
    for side, value in plan['sides'].items():
        _, _, extra = value.partition('?')
        sides[side] = (os.path.abspath(f'{a.sides}/{side}/serened'), tuple(x for x in extra.split(';') if x))
    if 'main' not in sides:
        sys.exit('the plan has no side called main')
    statements = [tuple(line.rstrip('\n').split('\t')[:2]) for line in open(HERE + '/statements.tsv') if line.strip()]
    statements = [x for x in statements if re.search(a.only, x[0]) and re.search(plan.get('only', '.'), x[0])]
    data = a.data
    if not data:
        data, hits = where + '/gate-data', []
        for i in range(plan.get('hits', 4)):
            hits.append(f'{where}/hits_{i}.parquet')
            subprocess.run(['wget', '-q', '-O', hits[-1], f'https://datasets.clickhouse.com/hits_compatible/athena_partitioned/hits_{i}.parquet'], check=True)
        print(f'downloaded: {time.time() - begin:.0f} s', flush=True)
        make(sides['main'][0], data, hits, True)
        for name in hits:
            os.remove(name)
    settings = plan.get('settings', ["SET memory_limit = '9GB'"])
    test = Server(sides['main'][0], data, None, 1, where, settings)
    counters = Counters(test.pid)
    _, found = counters.count(lambda: test.connection.query('SELECT sum(i) FROM range(100000) r(i)'))
    counters.close()
    test.stop()
    print(f"{os.cpu_count()} processors, {len(cores_by_cache())} cores, {len(statements)} statements, sides {' '.join(sides)}; counters: {' '.join(f'{k} {v:.0f}' for k, v in found.items())}" + (f'; not on this machine: {sorted(Counters.missing)}' if Counters.missing else ''), flush=True)
    path = f'{a.out}/runs.tsv'
    cold = [x for x in statements if re.search(plan.get('cold', r'^q43\|'), x[0])]
    shares = plan.get('phases', [{'threads': 1, 'rounds': 5, 'beside': 24, 'until': 0.35}, {'threads': 4, 'rounds': 3, 'beside': 16, 'until': 0.55}, {'threads': 16, 'rounds': 3, 'beside': 5, 'until': 0.7, 'only': r'^(q43|hits|runs|rnd|parts)'}])
    ready = time.time()
    for share in shares:
        phase([x for x in statements if re.search(share.get('only', '.'), x[0])], share['threads'], share['rounds'], share['beside'], sides, data, where, path, settings, ready + share['until'] * (end - ready), plan.get('pin', True))
    turn = 0
    if cold and plan.get('cold_rounds', 3):
        threads = plan.get('cold_threads', 16)
        cores = set(places(threads, 1)[0]) if plan.get('pin', True) else None
        with open(path + '.disk', 'a') as out:
            for turn in range(plan.get('cold_rounds', 3)):
                print(f'from disk: round {turn + 1}, {time.time() - begin:.0f} s since the start', flush=True)
                for name, sql in cold:
                    if time.time() < end:
                        measure((name, sql, threads, turn), sides, data, where, cores, out, settings, cold=True, runs=2)
        print(f'from disk: {len(cold)} statements, {threads} threads, {time.time() - begin:.0f} s since the start', flush=True)
    with open(path, 'a') as whole:
        for part in sorted(os.listdir(a.out)):
            if part.startswith('runs.tsv.'):
                whole.write(open(f'{a.out}/{part}').read())
                os.remove(f'{a.out}/{part}')
    verdict(path, f'{a.out}/verdict.txt', plan.get('least', 1.0), plan.get('noise', 3.0))


if __name__ == '__main__':
    if len(sys.argv) > 2 and sys.argv[1] == 'verdict':
        verdict(sys.argv[2], sys.argv[3] if len(sys.argv) > 3 else os.devnull, *map(float, sys.argv[4:6]), shown=10 ** 6)
    else:
        main()
