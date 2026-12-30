"""gate.py <plan.json> <directory of sides> <output directory> [--data dir] [--only regex] [--minutes n] [--here]: is a pull request dearer than main anywhere.
Every statement of statements.tsv runs on a server of its own per side, the sides in turns: its first, second, third and three more runs (settled), pinned to 1, 4 and 16 cores, many statements beside each other on cores of their own. Then a part of them
from disk, one after the other with an empty page cache. Counts cycles, instructions, page faults and cache misses of the server where the machine lets us (perf_event_open), time always. Compares the answers of the sides too. runs.tsv has every run, verdict.txt what is dearer than main"""
import argparse, collections, ctypes, fcntl, hashlib, json, math, mmap, multiprocessing, os, queue, random, re, shutil, signal, socket, statistics, struct, subprocess, sys, tempfile, time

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
        for _ in range(5):
            if self.start(binary, data, cores, threads, where):
                break
        else:
            raise OSError('five ports in a row belonged to another server')
        for setting in (f'SET threads = {threads}', *settings):
            self.connection.query(setting)

    def start(self, binary, data, cores, threads, where):
        """false when the port, free a moment ago, was taken by the server of another worker: then the connection leads there"""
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
                    if 'already in use' in text:
                        return False
                    raise OSError('the server does not start: ' + text)
                time.sleep(0.01)
        try:
            if any(self.directory.encode() in row for row in self.connection.query("SELECT current_setting('data_directory')")[1]):
                return True
        except OSError:
            pass
        self.stop()
        return False

    def last(self, error):
        """how a statement failed: with an error, or because the server ended (exit code and the end of its log)"""
        try:
            self.process.wait(20 if isinstance(error, OSError) else 0)
        except subprocess.TimeoutExpired:
            return 'error', str(error).replace('\n', ' ').replace('\t', ' ')[:300]
        text = open(self.directory + '.log', errors='replace').read()[-2500:]
        return 'died', f'{error}; exit code {self.process.returncode}; {text}'.replace('\n', ' ').replace('\t', ' ')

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


def resident(data):
    """which pages of the segment files are in memory, a file as one number with a byte per page"""
    libc = Counters.libc
    libc.mmap.restype, libc.mmap.argtypes = ctypes.c_void_p, [ctypes.c_void_p, ctypes.c_size_t, ctypes.c_int, ctypes.c_int, ctypes.c_int, ctypes.c_long]
    libc.munmap.argtypes, libc.mincore.argtypes = [ctypes.c_void_p, ctypes.c_size_t], [ctypes.c_void_p, ctypes.c_size_t, ctypes.c_void_p]
    size, found = mmap.PAGESIZE, {}
    for path, _, names in os.walk(data):
        for name in names:
            file = os.path.join(path, name)
            pages = (os.path.getsize(file) + size - 1) // size
            if not pages or f'{os.sep}segments{os.sep}' not in file:
                continue
            fd = os.open(file, os.O_RDONLY)
            address = libc.mmap(None, pages * size, 1, 1, fd, 0)
            os.close(fd)
            states = ctypes.create_string_buffer(pages)
            if libc.mincore(address, pages * size, states) == 0:
                found[file] = int.from_bytes(states.raw[:pages], 'little') & int.from_bytes(b'\1' * pages, 'little')
            libc.munmap(address, pages * size)
    return found


def came(before, now):
    """pages that are new in memory, and in how many pieces of neighbours they came"""
    pages = pieces = 0
    for file, states in now.items():
        new = states & ~before.get(file, 0)
        pages += new.bit_count()
        pieces += (new & ~(new << 8)).bit_count()
    return pieces, pages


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


def empty_cache(data, write=False):
    for path, _, names in os.walk(data):
        for name in names:
            fd = os.open(os.path.join(path, name), os.O_RDONLY)
            if write:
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
            server = Server(binary, data, cores, threads, where, (*settings, *extra))
        except (OSError, RuntimeError) as error:
            out.write('\t'.join([*head, 'start', str(error).replace('\n', ' ').replace('\t', ' ')[:900]]) + '\n')
            continue
        try:
            counters = Counters(server.pid)
            if cold:
                empty_cache(data)
                with open(os.path.realpath(binary), 'rb') as program:
                    while program.read(1 << 24):
                        pass
                pages = resident(data)
            for run in range(1, runs + 1):
                before = server.read() if cold else 0
                (took, rows), found = counters.count(lambda: server.connection.query(sql))
                read, pieces = server.read() - before if cold else 0, ''
                if cold:
                    now = resident(data)
                    pieces, pages = '\t{}\t{}'.format(*came(pages, now)), now
                digest = hashlib.md5(b'\n'.join(sorted(rows))).hexdigest()[:10] if run == 1 else ''
                out.write('\t'.join([*head, f'disk{run}' if cold else str(run), *(f'{found[e]:.0f}' if e in found else '' for e, _, _ in EVENTS), f'{took:.3f}', str(read), digest]) + pieces + '\n')
            counters.close()
        except (OSError, RuntimeError, socket.timeout) as error:
            out.write('\t'.join([*head, *server.last(error)]) + '\n')
        finally:
            server.stop()
    out.flush()


def work(jobs, sides, data, where, cores, path, settings, deadline, left, runs):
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
            measure(job, sides, data, where, cores, out, settings, runs=runs)


def phase(statements, threads, rounds, most, sides, data, where, path, settings, deadline, pin=True, runs=6):
    jobs, left = multiprocessing.Queue(), multiprocessing.Value('i', 0)
    order = statements[:]
    for turn in range(rounds):
        random.Random(turn).shuffle(order)
        for name, sql in order:
            jobs.put((name, sql, threads, turn))
    sets = places(threads, most) if pin else [[]] * most
    begin = time.time()
    workers = [multiprocessing.Process(target=work, args=(jobs, sides, data, where, set(cores) or None, f'{path}.{threads}.{i}', settings, deadline, left, runs)) for i, cores in enumerate(sets)]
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


def verdict(path, out, least=1.0, noise=3.0, shown=60, strict=None):
    """what is dearer than main: instructions by more than least percent, or cycles (time without counters) by more than noise percent in every round, of five rounds in four"""
    runs, answers, broken = collections.defaultdict(lambda: collections.defaultdict(lambda: collections.defaultdict(list))), collections.defaultdict(dict), []
    for line in open(path):
        x = line.rstrip('\n').split('\t')
        name, side, threads, turn, run = x[:5]
        if run in ('start', 'died', 'error'):
            broken.append((run, side, name, threads, x[5]))
            continue
        kind = run if run.startswith('disk') else CLASSES[min(int(run), 4) - 1]
        for metric, value in zip(('cycles', 'instructions', 'faults', 'misses', 'ms', 'read', 'digest', 'pieces', 'pages'), x[5:14]):
            if value and metric != 'digest':
                runs[name, int(threads), kind][metric][side].append((int(turn), float(value)))
        if len(x) > 11 and x[11]:
            answers[name, side].setdefault(x[11], []).append((threads, turn))
    sides = list(dict.fromkeys(side for metrics in runs.values() for side in metrics['ms']))
    main, text = 'main', []
    say = lambda line='': text.append(line)
    failed = collections.defaultdict(list)
    for kind, side, name, threads, error in broken:
        failed[kind, name, error[:60]].append((side, threads, error))
    for (kind, name, _), found in sorted(failed.items(), key=lambda x: (x[0][0] == 'error', x[0]))[:60]:
        say(f"{kind.upper()}: {name}: {', '.join(f'{side} {count} times' for side, count in collections.Counter(side for side, _, _ in found).items())}: {found[0][2]}")
    names = list(dict.fromkeys(name for name, _, _ in runs))
    listed = [line.rstrip('\n').split('\t') for line in open(HERE + '/statements.tsv') if line.strip()]
    texts, hints = {x[0]: x[1] for x in listed}, {x[0]: x[2] if len(x) > 2 else '' for x in listed}
    free = {name for name, sql in texts.items() if 'LIMIT' in sql.upper() and 'ORDER BY' not in sql.upper()}
    any_row = {name for name, sql in texts.items() if re.search(r'\b(any_value|arbitrary|any|first|last)\s*\(', sql, re.I)}
    for name in names:
        if name in free:
            continue
        given = lambda side: {digest for digest, found in answers.get((name, side), {}).items() if name not in any_row or any(threads == '1' for threads, _ in found)}
        base = given(main)
        for side in sides:
            mine = given(side)
            if len(base) == 1 and mine and mine != base:
                say(f'ANSWER: {side} differs from main: {name}: {dict(answers[name, side])} instead of {base}')
    if not any('instructions' in metrics for metrics in runs.values()):
        import cloud
        for line in cloud.report(path, noise):
            say(line)
        say('everything below has one look per kind of run, so one in eight is there by chance')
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
            if kind != 'settled' and side in metrics.get('instructions', {}) and main in metrics['instructions']:
                least_work = {s: min(v for _, v in metrics['instructions'][s]) for s in (main, side)}
                instructions = least_work[side] / least_work[main]
            work_more = typical.get('instructions', {}).get(side, 0) - typical.get('instructions', {}).get(main, 0)
            if kind != 'settled' and side in metrics.get('instructions', {}) and main in metrics['instructions']:
                work_more = least_work[side] - least_work[main]
            slower = more > 1 + noise / 100 and above >= rounds - (rounds >= 5) and rounds > 1 and typical['ms'][side] - typical['ms'][main] > 0.02
            reads = {metric: typical[metric].get(side, 0) - typical[metric].get(main, 0) for metric in ('read', 'pieces') if metric in typical}
            again = kind.startswith('disk') and (reads.get('pieces', 0) >= 1 if kind != 'disk1' else reads.get('pieces', 0) > max(8, .1 * typical['pieces'][main]) or reads.get('read', 0) > max(262144, .02 * typical['read'][main])) if 'pieces' in typical and main in typical['pieces'] else False
            if again:
                rows.append((True, kind, threads, -reads['pieces'], f"MORE FROM DISK {kind:5} {threads:2} thr  {name[:60]:60} pieces {typical['pieces'][main]:.0f} -> {typical['pieces'][side]:.0f}, read {typical['read'][main] / 1e6:.2f} -> {typical['read'][side] / 1e6:.2f} MB, {typical['ms'][main]:.1f} -> {typical['ms'][side]:.1f} ms"))
            if threads == 1 and instructions > 1 + least / 100 and work_more > 5e4 and not kind.startswith('disk') or slower:
                rows.append((not slower, kind, threads, -max(more, instructions), f"{'SLOWER' if slower else 'more work'} {kind:8} {threads:2} thr  {name[:60]:60} {typical['ms'][main]:9.2f} -> {typical['ms'][side]:9.2f} ms ({100 * (more - 1):+6.1f}% {time_like}, in {above} of {rounds})"
                             + (f"  instructions {typical['instructions'][main] / 1e6:9.2f} -> {typical['instructions'][side] / 1e6:9.2f} M ({100 * (instructions - 1):+5.1f}%)" if 'instructions' in typical and side in typical['instructions'] and main in typical['instructions'] else '')
                             + (f"  faults {typical['faults'][side] - typical['faults'][main]:+.0f}" if 'faults' in typical and side in typical['faults'] and main in typical['faults'] else '') + (f"  read {typical['read'][side] / 1e6:.1f} MB instead of {typical['read'][main] / 1e6:.1f}" if kind.startswith('disk') else '')))
        say()
        say(f'== {side} against main: ' + ', '.join(f'{kind} {threads} thr: {count} statements, {sum(r[1] == kind and r[2] == threads and not r[0] for r in rows)} slower, {sum(r[1] == kind and r[2] == threads and r[0] for r in rows)} with more work' for (threads, kind), count in sorted(total.items(), key=lambda x: (x[0][0], str(x[0][1])))))
        for (threads, kind), _ in sorted(total.items(), key=lambda x: (x[0][0], str(x[0][1]))):
            say(f'   geometric mean, {kind}, {threads} thr: ' + ', '.join(f'{group} {100 * (math.exp(statistics.mean(values)) - 1):+.1f}%' for (t, k, group), values in sums.items() if (t, k) == (threads, kind)))
        if strict and side in strict:
            more, less, wide, plain = [], [], 0, 0
            for (name, threads, kind), metrics in runs.items():
                found = metrics.get('instructions', {})
                if threads != 1 or kind != 'settled' or hints.get(name, '?') != '' or side not in found or main not in found:
                    continue
                plain += 1
                mine, base = ([statistics.median(v for t, v in found[s] if t == turn) for turn in dict.fromkeys(t for t, _ in found[s])] for s in (side, main))
                a, b = statistics.median(v for _, v in found[main]), statistics.median(v for _, v in found[side])
                allowed = max(a * strict[side] / 100, 20000)
                wide += max(base) - min(base) > allowed
                if min(mine) - max(base) > allowed or min(base) - max(mine) > allowed:
                    (more if b > a else less).append((abs(b / a - 1), f"{name[:60]:60} {a / 1e6:9.3f} -> {b / 1e6:9.3f} M ({100 * (b / a - 1):+6.2f}%), main itself varies by {100 * (max(base) / min(base) - 1):.2f}%"))
            say(f'   WITHOUT THE HINT, settled, 1 thr: {plain} statements, {len(more)} above main by more than {strict[side]}% in every round, {len(less)} below (main itself varies by more than that between its servers in {wide} of them)')
            for _, line in sorted(more, reverse=True):
                say('   NOT AS MAIN  ' + line)
            for _, line in sorted(less, reverse=True)[:20]:
                say('   less than main  ' + line)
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
        phase([x for x in statements if re.search(share.get('only', '.'), x[0])], share['threads'], share['rounds'], share['beside'], sides, data, where, path, settings, ready + share['until'] * (end - ready), plan.get('pin', True), share.get('runs', 6))
    turn = 0
    if cold and plan.get('cold_rounds', 3):
        threads = plan.get('cold_threads', 16)
        cores = set(places(threads, 1)[0]) if plan.get('pin', True) else None
        empty_cache(data, True)
        with open(path + '.disk', 'a') as out:
            for turn in range(plan.get('cold_rounds', 3)):
                print(f'from disk: round {turn + 1}, {time.time() - begin:.0f} s since the start', flush=True)
                for name, sql in cold:
                    if time.time() < end:
                        measure((name, sql, threads, turn), sides, data, where, cores, out, settings, cold=True, runs=plan.get('cold_runs', 5))
        print(f'from disk: {len(cold)} statements, {threads} threads, {time.time() - begin:.0f} s since the start', flush=True)
    with open(path, 'a') as whole:
        for part in sorted(os.listdir(a.out)):
            if part.startswith('runs.tsv.'):
                whole.write(open(f'{a.out}/{part}').read())
                os.remove(f'{a.out}/{part}')
    verdict(path, f'{a.out}/verdict.txt', plan.get('least', 1.0), plan.get('noise', 3.0), strict=plan.get('strict'))


if __name__ == '__main__':
    if len(sys.argv) > 2 and sys.argv[1] == 'verdict':
        verdict(sys.argv[2], sys.argv[3] if len(sys.argv) > 3 else os.devnull, *map(float, sys.argv[4:6]), shown=10 ** 6, strict={x.split('=')[0]: float(x.split('=')[1]) for x in sys.argv[6:]})
    else:
        main()
