import json
import os
import re
import shutil
import subprocess
import time
from pathlib import Path

from . import counters

NUMBER = re.compile(r"^\s*(\d+(?:\.\d+)?)\s*$")
HOTS = int(os.environ.get("SDB_CYCLE_HOTS", "6"))


def disk_reads(pid):
    try:
        own = int(re.search(r"^read_bytes: (\d+)", Path(f"/proc/{pid}/io").read_text(), re.MULTILINE).group(1))
    except OSError:
        own = 0
    stats = [p.read_text().split() for p in Path("/sys/block").glob("nvme*/stat")]
    return own, sum(int(s[0]) for s in stats), 512 * sum(int(s[2]) for s in stats)


class Cycles:
    def __init__(self, entry, env, queries, data_dir, out, log):
        self.entry = Path(entry)
        self.env = {**os.environ, **{k: str(v) for k, v in env.items()}}
        self.queries = queries[:int(os.environ.get("SDB_CYCLE_QUERIES", "1000"))]
        queries = self.queries
        self.data_dir = Path(data_dir)
        self.out = Path(out)
        self.log = log
        self.found = {"queries": [q for q, _ in queries], "counters": "", "loads": []}

    def call(self, *argv, **more):
        return subprocess.run([str(a) for a in argv], cwd=self.entry, env=self.env, capture_output=True, text=True, **more)

    def up(self):
        return self.call("./check").returncode == 0

    def stop(self):
        self.call("./stop")
        while self.up():
            time.sleep(0.2)

    def start(self):
        self.call("./start")
        for _ in range(120):
            if self.up():
                return
            time.sleep(1)
        raise RuntimeError("the server did not start")

    def drop(self):
        subprocess.run(["sync"], check=True)
        subprocess.run(["sudo", "-n", "tee", "/proc/sys/vm/drop_caches"], input="3", capture_output=True, text=True)

    def segments(self):
        return sum(1 for _ in self.data_dir.glob("**/segments/**/*.col"))

    def size(self):
        res = subprocess.run(["du", "-sb", "--exclude=wal", str(self.data_dir)], capture_output=True, text=True)
        return int(res.stdout.split()[0]) if res.stdout.split() else None

    def one(self, sql):
        pid = self.call("pgrep", "-n", "-x", "serened").stdout.strip()
        pid = int(pid) if pid else 0
        counted, why = counters.open_counters(pid) if pid else (None, "no pid")
        self.found["counters"] = self.found["counters"] or why
        times, cpu, instructions, cycles, disk = [], [], [], [], []
        for _ in range(1 + HOTS):
            if counted:
                counted.refresh()
                counted.start()
            read = disk_reads(pid)
            before = counters.cpu_time(pid)
            try:
                res = self.call("./query", input=sql + "\n", timeout=900)
            except subprocess.TimeoutExpired:
                res = None
            after = counters.cpu_time(pid)
            disk.append([b - a for a, b in zip(read, disk_reads(pid))])
            total = counted.stop() if counted else {}
            number = None
            if res is not None and res.returncode == 0:
                number = next((m.group(1) for line in reversed(res.stderr.replace("\r", "\n").split("\n"))
                               if (m := NUMBER.match(line))), None)
            times.append(float(number) if number else None)
            cpu.append((after - before) / 1e9 if before and after else None)
            instructions.append(total.get("instructions"))
            cycles.append(total.get("cycles"))
        if counted:
            counted.close()
        return {"t": times, "cpu": cpu, "ins": instructions, "cyc": cycles, "disk": disk}

    def plans(self):
        self.stop()
        self.start()
        found = {}
        port, host = self.env.get("PGPORT", "5497"), self.env.get("PGHOST", "127.0.0.1")
        for q, sql in self.queries:
            res = subprocess.run(["psql", "-h", host, "-p", port, "-U", "postgres", "-d", "postgres", "-At", "-c", f"EXPLAIN {sql}"],
                                 capture_output=True, text=True, stdin=subprocess.DEVNULL, timeout=120)
            found[q] = res.stdout if res.returncode == 0 else f"error: {res.stderr[-300:]}"
        return found

    def measure(self, info, cycles, plans=True):
        info.update(size=self.size(), cycles=[], segments=[])
        self.found["loads"].append(info)
        for cycle in range(cycles):
            info["segments"].append(self.segments())
            began = time.time()
            rows = []
            for _, sql in self.queries:
                self.stop()
                self.drop()
                self.start()
                rows.append(self.one(sql))
            info["cycles"].append(rows)
            self.log(f"cycle {cycle + 1} of {cycles}: {time.time() - began:.0f} s, hot sum "
                     f"{sum(min((t for t in r['t'][1:] if t is not None), default=0) for r in rows):.2f} s")
            self.write()
        if plans:
            info["plans"] = self.plans()
        self.stop()
        self.write()

    def write(self):
        self.out.parent.mkdir(parents=True, exist_ok=True)
        self.out.write_text(json.dumps(self.found))

    def load(self, settle):
        self.stop()
        shutil.rmtree(self.data_dir, ignore_errors=True)
        self.drop()
        self.start()
        began = time.time()
        res = self.call("./load")
        if res.returncode != 0:
            raise RuntimeError(f"the load failed: {res.stderr[-2000:]}")
        subprocess.run(["sync"], check=True)
        info = {"settled": settle, "load_time": time.time() - began}
        if settle:
            began = time.time()
            res = self.call("./settle")
            if res.returncode != 0:
                raise RuntimeError(f"the settling failed: {res.stderr[-2000:]}")
            subprocess.run(["sync"], check=True)
            info["settle_time"] = time.time() - began
        self.log(f"load {len(self.found['loads']) + 1}: {info}")
        return info


def analytics_queries(path):
    found, name = [], ""
    for line in Path(path).read_text().split("\n"):
        m = re.match(r"^\s*--\s*(Q\d+)", line)
        if m:
            name = m.group(1)
        elif line.strip() and not line.strip().startswith("--") and name:
            found.append((name, line))
            name = ""
    return found
