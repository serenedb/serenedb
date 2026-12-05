import os
import platform
import socket
import time
from pathlib import Path


def _read(path, default=""):
    try:
        return Path(path).read_text().strip()
    except OSError:
        return default


def _cpu_ticks():
    fields = [int(x) for x in _read("/proc/stat", "cpu 0").splitlines()[0].split()[1:]]
    idle = fields[3] + (fields[4] if len(fields) > 4 else 0)
    return sum(fields), idle


def available_memory():
    for line in _read("/proc/meminfo").splitlines():
        if line.startswith("MemAvailable:"):
            return int(line.split()[1]) << 10
    return 0


def cache(paths):
    buf = bytearray(16 << 20)
    for path in paths:
        with open(path, "rb", buffering=0) as fh:
            while fh.readinto(buf):
                pass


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
        "boost": {"0": "off", "1": "on"}.get(boost, boost),
        "thp": _read("/sys/kernel/mm/transparent_hugepage/enabled"),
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
