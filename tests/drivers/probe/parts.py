"""parts.py <data dir> <rounds> <tries>: SELECT * with a LIMIT on hits, the columns divided into parts of different sizes: wall and CPU time
of every run on fresh servers, the sides in turns, then eight sessions at once. Everything is in the page cache."""
import collections
import os
import random
import shutil
import socket
import statistics
import subprocess
import sys
import threading
import time

BASE, ROUNDS, TRIES = os.path.abspath(sys.argv[1]), int(sys.argv[2]), int(sys.argv[3])
OUT, PROGRAMS, CPUS = os.environ["PROBE_OUT"], os.environ["PROBE_SIDES"], os.cpu_count()
QUERIES = {
    1: "SELECT * FROM hits ORDER BY EventTime LIMIT 1",
    10: "SELECT * FROM hits ORDER BY EventTime LIMIT 10",
    50: "SELECT * FROM hits WHERE CounterID = 62 ORDER BY EventTime, WatchID LIMIT 50",
    999: "SELECT * FROM hits WHERE CounterID = 62 ORDER BY EventTime, WatchID LIMIT 1000",
    23: "SELECT * FROM hits WHERE URL LIKE '%google%' ORDER BY EventTime LIMIT 10",
}
SIDES = {"main": ("main", {}), "v128": ("now", {}),
         **{f"r{v}": ("now", {"SDB_PARTVALUES": str(v), "SDB_ROWBASE": "256"}) for v in (2048, 4096, 8192, 16384)},
         "one": ("now", {"SDB_PARTVALUES": "1000000000"})}
THREADS = [int(t) for t in os.environ.get("PARTS_THREADS", "").split(",") if t] or [t for t in (192, 96, 16) if t <= CPUS]
began = time.time()


def say(text):
    print(f"[{(time.time() - began) / 60:5.1f} min] {text}", flush=True)


class Connection:
    def __init__(self, port):
        self.socket = socket.create_connection(("127.0.0.1", port), timeout=600)
        self.socket.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        start = (196608).to_bytes(4, "big") + b"user\0postgres\0database\0postgres\0\0"
        self.socket.sendall((len(start) + 4).to_bytes(4, "big") + start)
        self.file = self.socket.makefile("rb", 1 << 20)
        self.wait()

    def wait(self):
        error = None
        while True:
            head = self.file.read(5)
            if len(head) < 5:
                raise OSError("closed")
            body = self.file.read(int.from_bytes(head[1:], "big") - 4)
            if head[:1] == b"E":
                error = body[:300]
            if head[:1] == b"Z":
                if error:
                    raise RuntimeError(error)
                return

    def run(self, sql):
        text = sql.encode() + b"\0"
        begin = time.perf_counter()
        self.socket.sendall(b"Q" + (len(text) + 4).to_bytes(4, "big") + text)
        self.wait()
        return (time.perf_counter() - begin) * 1e3


class Server:
    def __init__(self, program, env, threads, base=None):
        self.data = base or os.path.abspath("db-parts")
        if not base:
            shutil.rmtree(self.data, ignore_errors=True)
            for folder, _, files in os.walk(BASE):
                target = self.data + folder[len(BASE):]
                os.makedirs(target, mode=0o700, exist_ok=True)
                for name in files:
                    (os.link if "/segments" in folder else shutil.copy2)(f"{folder}/{name}", f"{target}/{name}")
        with socket.socket() as probe:
            probe.bind(("127.0.0.1", 0))
            self.port = probe.getsockname()[1]
        self.log = open("parts-server.log", "w")
        self.process = subprocess.Popen(["taskset", "-c", f"0-{threads - 1}", f"{PROGRAMS}/{program}/serened", self.data,
                                         f"--listen=postgres://127.0.0.1:{self.port}", f"--cpu_threads={threads}"],
                                        stdout=self.log, stderr=subprocess.STDOUT, env={**os.environ, **env})
        while True:
            try:
                self.connection = Connection(self.port)
                break
            except OSError:
                if self.process.poll() is not None:
                    sys.exit("the server ended: " + open("parts-server.log").read()[-2000:])
                time.sleep(0.02)

    def cpu(self):
        return time.clock_gettime((~self.process.pid << 3) | 2) * 1e3

    def stop(self, gently=False):
        self.process.terminate() if gently else self.process.kill()
        self.process.wait()
        self.log.close()
        if self.data != BASE:
            shutil.rmtree(self.data)


def settle():
    server = Server("main", {}, CPUS, BASE)
    server.connection.run("VACUUM")
    quiet, last = 0, server.cpu()
    for _ in range(300):
        time.sleep(1)
        now = server.cpu()
        quiet = quiet + 1 if now - last < 5 else 0
        last = now
        if quiet == 3:
            break
    say(f"merges are done, {last / 1e3:.0f} s of CPU")
    server.stop(gently=True)


def alone():
    raw, tries = open(f"{OUT}/parts.tsv", "a"), open(f"{OUT}/tries.txt", "a")
    for threads in THREADS:
        for query, sql in QUERIES.items():
            wall, cpu = collections.defaultdict(list), collections.defaultdict(list)
            for number in range(ROUNDS):
                shift = number % len(SIDES)
                for side in [*SIDES][shift:] + [*SIDES][:shift]:
                    server = Server(*SIDES[side], threads)
                    time.sleep(0.2)
                    times, used = [], []
                    for _ in range(TRIES):
                        time.sleep(0.03)
                        begin = server.cpu()
                        times.append(server.connection.run(sql))
                        used.append(server.cpu() - begin)
                    server.stop()
                    print(threads, query, number, side, *[f"{x:.3f}" for pair in zip(times, used) for x in pair], sep="\t", file=raw, flush=True)
                    print(number, threads * 1000 + query, side, *[f"{x:.3f}" for x in times], file=tries, flush=True)
                    wall[side].append(times)
                    cpu[side].append(used)
            say(f"{threads} threads, LIMIT {query}: ms of runs 1, 2, 3 and later (medians), CPU ms of later runs")
            for side in SIDES:
                def of(table, runs):
                    return statistics.median(statistics.median(row[i] for i in runs) for row in table[side])
                later = range(3, TRIES)
                base = statistics.median(statistics.median(row[i] for i in later) for row in cpu["main"])
                print(f"    {side:7s} {of(wall, [0]):8.2f} {of(wall, [1]):8.2f} {of(wall, [2]):8.2f} {of(wall, later):8.2f}   "
                      f"CPU {of(cpu, [0]):8.1f} {of(cpu, later):8.1f} ({100 * (of(cpu, later) / base - 1):+.0f}%)", flush=True)


def together(sessions=8, repeat=12, passes=3):
    raw = open(f"{OUT}/sessions.tsv", "a")
    found = collections.defaultdict(list)
    for number in range(ROUNDS):
        for side in list(SIDES) if number % 2 == 0 else list(SIDES)[::-1]:
            server = Server(*SIDES[side], CPUS)
            connections = [Connection(server.port) for _ in range(sessions)]
            for turn in range(passes):
                failed = []

                def work(index):
                    order = [*QUERIES.values()] * repeat
                    random.Random(100 * number + 10 * turn + index).shuffle(order)
                    try:
                        for sql in order:
                            connections[index].run(sql)
                    except Exception as error:
                        failed.append(repr(error)[:300])

                begin, used = time.perf_counter(), server.cpu()
                workers = [threading.Thread(target=work, args=(i,)) for i in range(sessions)]
                for worker in workers:
                    worker.start()
                for worker in workers:
                    worker.join()
                took, used = time.perf_counter() - begin, (server.cpu() - used) / 1e3
                if failed:
                    sys.exit(f"{side}: {failed[0]}")
                found[side, turn].append((took, used))
                print(number, side, turn + 1, f"{took:.4f}", f"{used:.3f}", sep="\t", file=raw, flush=True)
            server.stop()
    say(f"{sessions} sessions at once, each {repeat * len(QUERIES)} statements in an order of its own: seconds and CPU seconds of a pass")
    for turn in range(passes):
        base = statistics.median(x[0] for x in found["main", turn])
        print(f"    pass {turn + 1}: " + "  ".join(f"{side} {statistics.median(x[0] for x in found[side, turn]):.3f} s ({100 * (statistics.median(x[0] for x in found[side, turn]) / base - 1):+.0f}%) "
                                                   f"cpu {statistics.median(x[1] for x in found[side, turn]):.1f}" for side in SIDES), flush=True)


say(f"{CPUS} CPUs, threads {THREADS}, {ROUNDS} rounds of {TRIES} runs")
settle()
together()
alone()
say("done")
