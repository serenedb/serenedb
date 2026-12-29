import contextlib
import functools
import os
import platform
import re
import socket
import subprocess
import time
from pathlib import Path

DROP_CACHES = Path("/proc/sys/vm/drop_caches")
COMPACT_MEMORY = Path("/proc/sys/vm/compact_memory")
PROC = Path("/proc")
CPUS = Path("/sys/devices/system/cpu")
IDLE_LATENCY_US = 1
TUNE_LABEL = "serenedb.tune"
MAPPING = re.compile(r"^[0-9a-f]+-[0-9a-f]+ ")
TUNE_SCRIPT = """\
cpu=${SDB_TUNE_CPUS:-/sys/devices/system/cpu}
state=${SDB_TUNE_STATE:-/host/serenedb-bench-cpu.state}
latency=${SDB_TUNE_LATENCY:-/dev/cpu_dma_latency}
paranoid=${SDB_TUNE_PARANOID:-/proc/sys/kernel/perf_event_paranoid}
restore() {
  [ -f "$state" ] || return 0
  while read -r file value; do echo "$value" > "$file"; done < "$state"
  rm -f "$state"
}
change() {
  [ -e "$1" ] || return 1
  echo "$1 $(cat "$1")" >> "$state"
  echo "$2" > "$1"
}
restore
trap 'restore; exit 0' TERM INT
: > "$state"
for f in "$cpu"/cpufreq/policy*/scaling_governor; do change "$f" performance; done
boost=on
if change "$cpu/cpufreq/boost" 0 || change "$cpu/intel_pstate/no_turbo" 1; then
  boost=off
else
  for p in "$cpu"/cpufreq/policy*; do
    nominal=$(cat "$cpu/cpu${p##*policy}/acpi_cppc/nominal_freq" 2>/dev/null) || continue
    change "$p/scaling_max_freq" "$((nominal * 1000))" && boost=off
  done
fi
[ "$(cat "$paranoid" 2>/dev/null)" -gt 2 ] 2>/dev/null && change "$paranoid" 2
[ -w "$latency" ] || { restore; echo "no $latency"; exit 1; }
exec 3>"$latency"
printf '%x' {latency} >&3
echo "tuned boost=$boost"
while :; do sleep 3600 & wait $!; done
"""


def _read(path, default=""):
    try:
        return Path(path).read_text().strip()
    except OSError:
        return default


def _cpu_ticks():
    fields = [int(x) for x in _read("/proc/stat", "cpu 0").splitlines()[0].split()[1:]]
    idle = fields[3] + (fields[4] if len(fields) > 4 else 0)
    return sum(fields), idle


def evict(paths):
    for path in paths:
        fd = os.open(path, os.O_RDONLY)
        try:
            os.posix_fadvise(fd, 0, 0, os.POSIX_FADV_DONTNEED)
        finally:
            os.close(fd)


def drop_page_cache(compact=False):
    os.sync()
    try:
        DROP_CACHES.write_text("3\n")
        if compact:
            COMPACT_MEMORY.write_text("1\n")
        return ""
    except OSError:
        pass
    owner = os.environ.get("SDB_DOCKER_OWNER")
    script = f"sync && echo 3 > {DROP_CACHES}" + (f" && echo 1 > {COMPACT_MEMORY}" if compact else "")
    cmd = ["docker", "run", "--rm", "--privileged", *(["--label", f"serenedb.owner={owner}"] if owner else []),
           "alpine:3.22", "sh", "-c", script]
    try:
        res = subprocess.run(cmd, capture_output=True, text=True, timeout=600)
    except (OSError, subprocess.TimeoutExpired) as e:
        return str(e)
    return "" if res.returncode == 0 else res.stderr.strip()[-200:] or f"exit {res.returncode}"


def _copied_code(pid, proc):
    rss = huge = 0
    code = False
    for line in _read((proc or PROC) / str(pid) / "smaps").splitlines():
        fields = line.split()
        if MAPPING.match(line):
            code = len(fields) == 5 and "x" in fields[1]
        elif code and fields[:1] == ["Rss:"]:
            rss += int(fields[1])
        elif code and fields[:1] == ["AnonHugePages:"]:
            huge += int(fields[1])
    return rss, huge


def _copies_code(pid, proc):
    flags = [arg for arg in _read((proc or PROC) / str(pid) / "cmdline").split("\0")
             if arg.startswith("--remap_executable")]
    return flags[-1:] == ["--remap_executable=true"]


def code_huge_pages(pid, proc=None, poll=0.2, polls=50):
    copied = _copied_code(pid, proc)
    for _ in range(polls if _copies_code(pid, proc) else 0):
        time.sleep(poll)
        before, copied = copied, _copied_code(pid, proc)
        if copied == before != (0, 0):
            break
    rss, huge = copied
    return round(100 * huge / rss) if rss else None


@functools.cache
def no_aslr():
    cmd = ("setarch", platform.machine(), "-R")
    try:
        ok = subprocess.run([*cmd, "true"], capture_output=True, timeout=60).returncode == 0
    except (OSError, subprocess.TimeoutExpired):
        ok = False
    return cmd if ok else ()


def cpu_list(text):
    cpus = set()
    for part in text.split(","):
        if part.strip():
            lo, _, hi = part.strip().partition("-")
            cpus.update(range(int(lo), int(hi or lo) + 1))
    return cpus


def cpu_text(cpus):
    spans = []
    for cpu in sorted(cpus):
        if spans and cpu == spans[-1][1] + 1:
            spans[-1][1] = cpu
        else:
            spans.append([cpu, cpu])
    return ",".join(str(a) if a == b else f"{a}-{b}" for a, b in spans)


def cpu_plan(allowed=None, root=CPUS):
    allowed = sorted(os.sched_getaffinity(0) if allowed is None else allowed)
    if len(allowed) < 4:
        return (), ()

    def group(cpu, path, default):
        return frozenset(cpu_list(_read(root / f"cpu{cpu}" / path)) & set(allowed)) or default

    caches = {group(cpu, "cache/index3/shared_cpu_list", frozenset(allowed)) for cpu in allowed}
    home = next(g for g in caches if allowed[0] in g)
    client = group(max(home), "topology/thread_siblings_list", frozenset({max(home)}))
    apart = [g for g in caches if not g & home]
    server = max(apart, key=lambda g: (len(g), -min(g))) if apart else frozenset(allowed) - client
    return tuple(sorted(client)), tuple(sorted(server))


@contextlib.contextmanager
def affinity(cpus):
    if not cpus:
        yield
        return
    before = os.sched_getaffinity(0)
    os.sched_setaffinity(0, cpus)
    try:
        yield
    finally:
        os.sched_setaffinity(0, before)


class Tuning:
    def __init__(self, latency_us=IDLE_LATENCY_US):
        self.latency_us = latency_us
        self.name = ""
        self.boost = ""

    def start(self, wait_s=60.0):
        owner = os.environ.get("SDB_DOCKER_OWNER")
        name = f"sdb-bench-tune-{os.getpid()}"
        script = TUNE_SCRIPT.replace("{latency}", str(self.latency_us))
        self._docker("rm", "-f", name)
        cmd = ["docker", "run", "-d", "--privileged", "--name", name, "--label", TUNE_LABEL,
               *(["--label", f"serenedb.owner={owner}"] if owner else []), "-v", "/var/tmp:/host",
               "alpine:3.22", "sh", "-c", script]
        try:
            res = subprocess.run(cmd, capture_output=True, text=True, timeout=600)
        except (OSError, subprocess.TimeoutExpired) as e:
            return str(e)
        if res.returncode != 0:
            return res.stderr.strip()[-200:] or f"exit {res.returncode}"
        self.name = name
        deadline = time.monotonic() + wait_s
        while True:
            logs = self._docker("logs", name)
            if "tuned" in logs.stdout:
                self.boost = "off" if "boost=off" in logs.stdout else "on"
                return ""
            if self._docker("inspect", "-f", "{{.State.Running}}", name).stdout.strip() != "true" or \
                    time.monotonic() > deadline:
                self.stop()
                return (logs.stdout + logs.stderr).strip()[-200:] or "the tuning container did not start"
            time.sleep(0.2)

    def stop(self):
        if self.name:
            self._docker("stop", "-t", "30", self.name)
            self._docker("rm", "-f", self.name)
            self.name = ""

    @staticmethod
    def _docker(*args):
        try:
            return subprocess.run(["docker", *args], capture_output=True, text=True, timeout=120)
        except (OSError, subprocess.TimeoutExpired) as e:
            return subprocess.CompletedProcess(args, 1, "", str(e))


def drop_caches(paths, everything):
    why = ""
    if everything:
        why = drop_page_cache()
        if not why:
            return ""
        why = f"the page cache was not dropped ({why}): only the inputs were evicted"
    evict(paths)
    return why


def busy_cpus(seconds=1.0):
    if not os.path.exists("/proc/stat"):
        return 0.0
    total0, idle0 = _cpu_ticks()
    time.sleep(seconds)
    total1, idle1 = _cpu_ticks()
    total = total1 - total0
    return (total - (idle1 - idle0)) / total * (os.cpu_count() or 1) if total else 0.0


def machine():
    model = ""
    for line in _read("/proc/cpuinfo").splitlines():
        if line.startswith(("model name", "Model")):
            model = line.split(":", 1)[1].strip()
            break
    mem = 0
    for line in _read("/proc/meminfo").splitlines():
        if line.startswith("MemTotal:"):
            mem = int(line.split()[1]) >> 20
    boost = _read("/sys/devices/system/cpu/cpufreq/boost") or (
        "off" if _read("/sys/devices/system/cpu/intel_pstate/no_turbo") == "1" else "")
    return {
        "host": os.environ.get("RUNNER_NAME") or socket.gethostname(),
        "cpu": model or platform.processor(),
        "cpus": os.cpu_count(),
        "mem_gb": mem,
        "kernel": platform.release(),
        "governor": _read("/sys/devices/system/cpu/cpu0/cpufreq/scaling_governor"),
        "epp": _read("/sys/devices/system/cpu/cpu0/cpufreq/energy_performance_preference"),
        "boost": {"0": "off", "1": "on"}.get(boost, boost),
        "thp": _read("/sys/kernel/mm/transparent_hugepage/enabled"),
        "aslr": "off" if _read(PROC / "sys/kernel/randomize_va_space") == "0" or no_aslr() else "on",
    }


def wait_quiet(limit_s, threshold, log):
    started = time.monotonic()
    busy = busy_cpus()
    while busy > threshold and time.monotonic() - started < limit_s:
        log(f"the box is busy ({busy:.1f} CPUs in use by others); waiting for it to calm down")
        time.sleep(10)
        busy = busy_cpus()
    return {"busy_cpus": round(busy, 2), "waited_s": round(time.monotonic() - started, 1),
            "quiet": busy <= threshold}
