"""why.py <data dir> <CPUs> <rounds> <threads,...> [parts]: why is a GROUP BY faster with fewer threads than CPUs? Runs beside phases.py and queries.sql.
Programs: MAIN (plain), TRACED (trace.py), WHOLE (optional, another branch). WORK: a folder on the data's disk. The table is a hard-link clone per server, without background merges.
Parts (default all but touch):
sweep   per round and side one server; every query 3 runs to warm up, then RUNS measured, with processor time, page faults and sleeps. Sides:
        192, 96, ...  SET threads = n, the pool keeps all CPUs          whole-192, ...  the same with WHOLE
        cores, node   a pool of one CPU per core / of the CPUs of one socket, nothing else to run on
        kept, huge    all CPUs; the allocator keeps memory for an hour / takes huge pages; -<n>: the same with SET threads = n
fresh   as ClickBench measures: a server of its own for each query and side, 8 runs, every one shown; fit8: the allocator also serves a block from a free area 256 times as large
trace   the traced program: where the time of a run goes, medians of 12 runs
counts  perf stat over 10 runs: cycles, instructions, cache misses, in user and kernel mode
names   perf record: the functions that take more with all threads than with half of them
waits   perf record of every switch of a thread: what the threads wait for, all threads and half of them, and with kept
touch   what a fresh page and a wake-up cost with more and more threads (touch.c)"""
import atexit
import collections
import glob
import signal
import os
import re
import shutil
import socket
import statistics as St
import subprocess
import sys
import time

import phases

signal.signal(signal.SIGTERM, lambda *_: sys.exit(143))

data, cpus, rounds, counts = os.path.realpath(sys.argv[1]), int(sys.argv[2]), int(sys.argv[3]), [int(x) for x in sys.argv[4].split(",")]
parts = sys.argv[5].split(",") if len(sys.argv) > 5 else ["sweep", "counts", "names", "trace"]
WORK = os.environ["WORK"]
HALF = int(os.environ.get("CORES", cpus // 2))
PIN = os.environ.get("PIN", "1") == "1"
PROGRAMS = {name: os.path.realpath(path) for name, path in (("main", os.environ.get("MAIN", "builds/main/bin/serened")), ("traced", os.environ.get("TRACED", "builds/traced/bin/serened")), ("whole", os.environ.get("WHOLE", "builds/whole/bin/serened"))) if os.path.exists(path)}
RESULTS = os.environ.get("RESULTS", "results")
HERE = os.path.dirname(os.path.abspath(__file__))
QUERIES = [int(x) for x in os.environ.get("QS", "4,5,9,12,14,18,28,33").split(",")]
SQL = [line for line in open(os.environ.get("QUERIES_FILE", "queries.sql")).read().split("\n") if line.strip()]
TICK = 1000 / os.sysconf("SC_CLK_TCK")
RUNS = int(os.environ.get("RUNS", "8"))


def packet(kind, body):
    return kind + (len(body) + 4).to_bytes(4, "big") + body


class Conn:
    def __init__(self, port):
        self.socket = socket.create_connection(("127.0.0.1", port), timeout=1800)
        self.socket.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        body = (196608).to_bytes(4, "big") + b"user\0postgres\0database\0postgres\0\0"
        self.socket.sendall((len(body) + 4).to_bytes(4, "big") + body)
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
                error = body.replace(b"\0", b" ")[:300]
            if head[:1] == b"Z":
                if error:
                    raise RuntimeError(error)
                return

    def ask(self, sql):
        start = time.perf_counter()
        self.socket.sendall(packet(b"Q", sql.encode() + b"\0"))
        self.wait()
        return (time.perf_counter() - start) * 1e3


class Server:
    number = 0

    def __init__(self, build, threads, pinned=None, env=None):
        Server.number += 1
        self.dir = f"{WORK}/db-{Server.number}"
        for folder, _, files in os.walk(data):
            to = self.dir + folder[len(data):]
            os.makedirs(to, mode=0o700, exist_ok=True)
            for name in files:
                (os.link if "/segments" in folder else shutil.copy2)(f"{folder}/{name}", f"{to}/{name}")
        with socket.socket() as s:
            s.bind(("127.0.0.1", 0))
            port = s.getsockname()[1]
        self.log = f"{WORK}/server-{Server.number}.log"
        pinned = pinned or (f"0-{cpus - 1}" if PIN else None)
        pin = ["taskset", "-c", pinned] if pinned else []
        named = f"{WORK}/{build}/serened"
        if not os.path.exists(named):
            os.makedirs(os.path.dirname(named), exist_ok=True)
            shutil.copy2(PROGRAMS[build], named)
        self.process = subprocess.Popen(pin + [named, self.dir, f"--listen=postgres://127.0.0.1:{port}", f"--cpu_threads={threads}"], stdout=open(self.log, "w"), stderr=subprocess.STDOUT, env={**os.environ, **(env or {})})
        atexit.register(self.process.kill)
        if (env or {}).get("SIX_TRACE"):
            atexit.register(lambda file=env["SIX_TRACE"]: os.path.exists(file) and os.remove(file))
        self.pid = self.process.pid
        while True:
            try:
                self.conn = Conn(port)
                break
            except OSError:
                time.sleep(0.05)
            if self.process.poll() is not None:
                sys.exit("the server ended: " + open(self.log).read()[-1500:])
        self.conn.ask("ALTER TABLE hits SET (compaction_interval = 0)")

    def usage(self):
        field = open(f"/proc/{self.pid}/stat").read().rsplit(")", 1)[1].split()
        ran = waited = slept = 0
        for path in glob.glob(f"/proc/{self.pid}/task/*"):
            try:
                a, b, _ = open(f"{path}/schedstat").read().split()
                slept += int(re.search(r"^voluntary_ctxt_switches:\s*(\d+)", open(f"{path}/status").read(), re.M).group(1))
            except (OSError, ValueError, AttributeError):
                continue
            ran, waited = ran + int(a), waited + int(b)
        return ran / 1e6, int(field[12]) * TICK, int(field[7]), slept, waited / 1e6

    def stop(self):
        self.conn.socket.close()
        self.process.terminate()
        self.process.wait()
        shutil.rmtree(self.dir, ignore_errors=True)


def say(text):
    print(f"=== {time.strftime('%T')} {text}", flush=True)


def listed(path):
    return open(path).read().strip()


def numbers(text):
    return [n for part in text.split(",") for a, _, b in [part.partition("-")] for n in range(int(a), int(b or a) + 1)]


def layouts():
    """the CPUs of one socket, and one CPU of every core, both inside 0..cpus-1; only where that is less than all"""
    found = []
    nodes = glob.glob("/sys/devices/system/node/node[0-9]*")
    if len(nodes) > 1:
        found.append(("node", [n for n in numbers(listed("/sys/devices/system/node/node0/cpulist")) if n < cpus]))
    firsts = sorted({min(numbers(listed(path))) for path in glob.glob("/sys/devices/system/cpu/cpu[0-9]*/topology/thread_siblings_list")} & set(range(cpus)))
    if len(firsts) < cpus:
        found.append(("cores", firsts[:HALF]))
    return found


def sides():
    """name, program, size of the pool, its CPUs, SET threads, environment"""
    kept, huge = {"MALLOC_CONF": "dirty_decay_ms:3600000"}, {"MALLOC_CONF": "thp:always"}
    found = [(str(n), "main", cpus, None, n, {}) for n in counts]
    found += [(name, "main", len(on), ",".join(map(str, on)), len(on), {}) for name, on in layouts()]
    found += [("kept", "main", cpus, None, cpus, kept), ("huge", "main", cpus, None, cpus, huge), (f"kept-{HALF}", "main", cpus, None, HALF, kept), (f"huge-{HALF}", "main", cpus, None, HALF, huge)]
    if "whole" in PROGRAMS:
        found += [(f"whole-{n}", "whole", cpus, None, n, {}) for n in counts]
    return found


def fresh():
    fit = {"MALLOC_CONF": "lg_extent_max_active_fit:8"}
    every = {name: side for name, *side in sides() + [("fit8", "main", cpus, None, cpus, fit)]}
    names = [n for n in os.environ.get("FRESH_SIDES", f"{cpus},{cpus * 3 // 4},{HALF},{cpus // 3},node,cores,kept,fit8,huge,huge-{HALF}").split(",") if n in every]
    found = collections.defaultdict(list)
    table = open(f"{RESULTS}/fresh.tsv", "w")
    for number in range(rounds):
        for query in QUERIES:
            for name in names if number % 2 == 0 else names[::-1]:
                build, pool, on, threads, env = every[name]
                server = Server(build, pool, on, env)
                server.conn.ask(f"SET threads = {threads}")
                took = []
                for k in range(8):
                    before = server.usage()
                    ms = server.conn.ask(SQL[query])
                    took.append((ms, *[b - a for a, b in zip(before, server.usage())]))
                    table.write("\t".join(map(str, [number, name, query, k, *[f"{x:.2f}" for x in took[-1]]])) + "\n")
                found[query, name].append(took)
                server.stop()
            table.flush()
        say(f"fresh: round {number + 1} of {rounds}")
    say(f"fresh: {rounds} servers per query and side, medians of runs 1 to 8; hot = the better of runs 2 and 3, as ClickBench counts")
    for query in QUERIES:
        print(f"Q{query}")
        hot = lambda name: [min(t[1][0], t[2][0]) for t in found[query, name]]
        for name in names:
            each = lambda i, form: " ".join(form % St.median(t[k][i] for t in found[query, name]) for k in range(8))
            a, b = hot(names[0]), hot(name)
            print(f"  {name:8s} hot {St.median(b):6.1f} ms ({(St.median(b) / St.median(a) - 1) * 100:+4.0f}%, faster in {sum(y < x for x, y in zip(a, b))} of {len(a)}) | ms {each(0, '%6.1f')} | K faults " + " ".join("%4.0f" % (St.median(t[k][3] for t in found[query, name]) / 1000) for k in range(8)) + " | kernel ms " + " ".join("%4.0f" % St.median(t[k][2] for t in found[query, name]) for k in range(8)), flush=True)


def sweep():
    found = collections.defaultdict(list)
    every = sides()
    table = open(f"{RESULTS}/sweep.tsv", "w")
    for number in range(rounds):
        for name, build, pool, on, threads, env in every if number % 2 == 0 else every[::-1]:
            server = Server(build, pool, on, env)
            server.conn.ask(f"SET threads = {threads}")
            for query in QUERIES:
                for k in range(3 + RUNS):
                    before = server.usage()
                    ms = server.conn.ask(SQL[query])
                    used = [b - a for a, b in zip(before, server.usage())]
                    table.write("\t".join(map(str, [number, name, query, k, f"{ms:.3f}", *[f"{u:.1f}" for u in used]])) + "\n")
                    if k >= 3:
                        found[query, name].append((ms, *used))
                table.flush()
            server.stop()
        say(f"round {number + 1} of {rounds}")
    say(f"sweep: {rounds} rounds, runs 4 to {3 + RUNS} of each query, medians; against {counts[0]} threads; kernel time is counted in ticks, so a mean")
    for query in QUERIES:
        print(f"Q{query}")
        for name, *_ in every:
            base = St.median(v[0] for v in found[query, ("whole-" if name.startswith("whole") else "") + str(counts[0])])
            v = found[query, name]
            m = [St.median(x[i] for x in v) for i in range(6)]
            low, high = sorted(x[0] for x in v)[len(v) // 4], sorted(x[0] for x in v)[len(v) * 3 // 4]
            print(f"  {name:9s} {m[0]:7.1f} ms ({(m[0] / base - 1) * 100:+4.0f}%, half of them {low:.1f} to {high:.1f}) | processor {m[1]:7.0f} ms, kernel {St.mean(x[2] for x in v):6.0f} | {m[3]:7.0f} faults, {m[4]:6.0f} sleeps, waited {m[5]:6.1f} ms", flush=True)


EVENTS = [["cycles:u", "cycles:k", "instructions:u", "instructions:k", "page-faults"], ["LLC-load-misses:u", "LLC-loads:u", "dTLB-load-misses:u", "L1-dcache-load-misses:u", "context-switches"]]


def counted():
    say("counts: per run, millions; medians don't exist here, it is the sum of 10 runs / 10")
    for n in counts[:4]:
        server = Server("main", cpus)
        server.conn.ask(f"SET threads = {n}")
        for query in QUERIES:
            for _ in range(3):
                server.conn.ask(SQL[query])
            values = {}
            for group in EVENTS:
                run = subprocess.Popen(["perf", "stat", "-x", ",", "-e", ",".join(group), "-p", str(server.pid), "sleep", "1000"], stderr=subprocess.PIPE, text=True)
                time.sleep(0.4)
                for _ in range(10):
                    server.conn.ask(SQL[query])
                subprocess.run(["pkill", "-INT", "-P", str(run.pid)])
                run.send_signal(2)
                for l in run.communicate()[1].split("\n"):
                    cell = l.split(",")
                    if len(cell) > 3 and cell[0].replace(".", "").isdigit():
                        values[cell[2]] = float(cell[0]) / 10
            print(f"  Q{query:<3d}{n:4d} threads: " + ", ".join(f"{k} {v / 1e6:.2f}M" if v > 1e5 else f"{k} {v:.0f}" for k, v in values.items()), flush=True)
        server.stop()


def names():
    for query in [q for q in (33, 14, 5, 9) if q in QUERIES]:
        shares = {}
        for n in (cpus, HALF):
            server = Server("main", cpus)
            server.conn.ask(f"SET threads = {n}")
            for _ in range(3):
                server.conn.ask(SQL[query])
            file = f"{WORK}/perf.data"
            run = subprocess.Popen(["perf", "record", "-q", "-F", "999", "-p", str(server.pid), "-o", file, "--", "sleep", "1000"], stderr=subprocess.DEVNULL)
            time.sleep(0.5)
            count = 25
            for _ in range(count):
                server.conn.ask(SQL[query])
            subprocess.run(["pkill", "-INT", "-P", str(run.pid)])
            run.send_signal(2)
            run.wait()
            text = subprocess.run(["perf", "report", "-i", file, "--stdio", "--no-children", "--sort", "sym", "-F", "period,sym", "--percent-limit", "0.3"], capture_output=True, text=True).stdout
            shares[n] = {m.group(2).strip(): int(m.group(1)) / count / 1e6 for m in re.finditer(r"^\s*(\d+)\s+(\[[k.]\]\s.*)$", text, re.M)}
            os.remove(file)
            server.stop()
        a, b = shares[cpus], shares[HALF]
        say(f"names: Q{query}, millions of cycles per run, {cpus} threads and {HALF}, the largest differences")
        for name in sorted(set(a) | set(b), key=lambda x: -abs(a.get(x, 0) - b.get(x, 0)))[:22]:
            print(f"  {a.get(name, 0):8.1f} {b.get(name, 0):8.1f} {a.get(name, 0) - b.get(name, 0):+8.1f}  {name[:130]}")
        print(f"  {sum(a.values()):8.1f} {sum(b.values()):8.1f} together", flush=True)


INNER = re.compile(r"^(\[unknown\]|__schedule|schedule|futex|__futex|do_futex|__x64_sys|x64_sys|do_syscall|entry_SYSCALL|__lll|__GI_|_?_?pthread|___pthread|absl::|syscall|0x|__perf|perf_|prepare_task|__traceiter|__sched|cond_resched|__cond|preempt|io_schedule|down_|rwsem|wait_|exit_to_user|syscall_exit|irqentry|asm_|sysvec|malloc_mutex|je_malloc_mutex|sdb_je_malloc_mutex|nanosleep|clock_nanosleep|hrtimer|do_nanosleep|epoll|ep_|do_epoll)")


def waits():
    for query in [q for q in (33, 14, 5, 9, 18) if q in QUERIES]:
        for name, n, env in ((str(cpus), cpus, {}), (str(HALF), HALF, {}), ("kept", cpus, {"MALLOC_CONF": "dirty_decay_ms:3600000"})):
            server = Server("main", cpus, None, env)
            server.conn.ask(f"SET threads = {n}")
            for _ in range(4):
                server.conn.ask(SQL[query])
            file = f"{WORK}/perf.data"
            run = subprocess.Popen(["perf", "record", "-q", "-e", "context-switches", "-c", "1", "--call-graph", "fp", "-p", str(server.pid), "-o", file, "--", "sleep", "1000"], stderr=subprocess.DEVNULL)
            time.sleep(0.6)
            before, took = server.usage(), []
            for _ in range(12):
                took.append(server.conn.ask(SQL[query]))
            slept = server.usage()[3] - before[3]
            subprocess.run(["pkill", "-INT", "-P", str(run.pid)])
            run.send_signal(2)
            run.wait()
            text = subprocess.run(["perf", "script", "-i", file, "-F", "comm,tid,ip,sym"], capture_output=True, text=True).stdout
            chains = collections.Counter()
            for sample in text.split("\n\n"):
                frames = [l.strip().split(" ", 1)[1].split("+0x")[0] for l in sample.split("\n")[1:] if " " in l.strip()]
                kept = [re.sub(r"\(.*", "", f)[:70] for f in frames if not INNER.match(f)]
                chains[" < ".join(kept[:5]) or " < ".join(f[:40] for f in frames[:4])] += 1
            os.remove(file)
            server.stop()
            say(f"waits: Q{query}, {name}: {St.median(took):.1f} ms, {slept / 12:.0f} sleeps a run; the places, per run")
            for chain, count in chains.most_common(9):
                print(f"  {count / 12:7.1f}  {chain[:330]}", flush=True)


MODES = ["main", "16", "64", "first", "count"]


def trace():
    """both ways of one program in turns: main's and SIX_SHELLS=1, three servers each, 14 settled runs of every query on each"""
    found = collections.defaultdict(list)
    for number in range(rounds):
        for n in counts:
            for side in MODES if number % 2 == 0 else MODES[::-1]:
                file = f"/dev/shm/six-plan-trace-{os.getpid()}"
                server = Server("traced", cpus, None, {"SIX_TRACE": file, **({"SIX_PARTS": side} if side != "main" else {})})
                server.conn.ask(f"SET threads = {n}")
                asked = 0
                for query in QUERIES:
                    for _ in range(18):
                        server.conn.ask(SQL[query])
                        asked += 1
                server.stop()
                runs = list(phases.runs(file))[-asked:]
                os.remove(file)
                for i, query in enumerate(QUERIES):
                    found[query, n, side] += [p for p in map(phases.phases, runs[i * 18 + 4:i * 18 + 18]) if p]
    say(f"trace: medians of {rounds} servers x 14 settled runs, ms")
    for query in QUERIES:
        print(f"Q{query}\n  threads      {phases.head()}")
        for n in counts:
            for side in MODES:
                if len(found[query, n, side]) > 5:
                    print(f"  {n:7d} {side:5s} {phases.line(phases.middle(found[query, n, side]))}", flush=True)


def touch():
    say("fresh pages and wake-ups, all CPUs")
    most = sorted({1, 4, 16, 32, HALF, cpus * 3 // 4, cpus} | set(counts))
    on = [("all", f"0-{cpus - 1}" if PIN else None, most)] + [(name, ",".join(map(str, on)), [n for n in most if n < len(on)] + [len(on)]) for name, on in layouts()]
    for name, pinned, threads in on:
        print(name, flush=True)
        subprocess.run((["taskset", "-c", pinned] if pinned else []) + [f"{HERE}/touch", "800", "9", *map(str, threads)], check=False)


for part, run in (("touch", touch), ("fresh", fresh), ("sweep", sweep), ("trace", trace), ("counts", counted), ("names", names), ("waits", waits)):
    if part in parts:
        run()
say("done")
