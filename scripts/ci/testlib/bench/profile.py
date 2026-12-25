import glob
import os
import re
import shutil
import signal
import subprocess
import time
from collections import Counter
from pathlib import Path

FREQUENCY = 999
REPORT_LIMIT = "0.5"
_DIFF_LINE = re.compile(r"^\s*(?:([\d.]+)%)?\s+([+-][\d.]+)%\s+(\S+)\s+\[[.k]\]\s+(.*\S)\s*$")
_perf = None


def perf_binary():
    global _perf
    if _perf is not None:
        return _perf or None
    candidates = [os.environ.get("SDB_PERF", ""), shutil.which("perf") or ""]
    candidates += sorted(glob.glob("/usr/lib/linux-tools*/*/perf") + glob.glob("/usr/lib/linux-tools-*/perf"),
                         reverse=True)
    _perf = ""
    for c in filter(None, candidates):
        try:
            if subprocess.run([c, "--version"], capture_output=True, timeout=30).returncode == 0:
                _perf = c
                break
        except (OSError, subprocess.TimeoutExpired):
            continue
    return _perf or None


def record(pid, data, seconds, repeat):
    perf = perf_binary()
    if not perf:
        return "no perf binary: install linux-perf (linux-tools before Ubuntu 26.04) or set SDB_PERF"
    data.parent.mkdir(parents=True, exist_ok=True)
    log = data.with_suffix(".record.log")
    with open(log, "w") as fh:
        proc = subprocess.Popen([perf, "record", "-F", str(FREQUENCY), "-g", "--call-graph=fp",
                                 "-p", str(pid), "-o", str(data)], stdout=fh, stderr=subprocess.STDOUT)
    time.sleep(0.5)
    if proc.poll() is not None:
        return f"perf record exited with {proc.returncode}: {log.read_text()[-500:].strip()}"
    runs = 0
    deadline = time.monotonic() + seconds
    try:
        while runs == 0 or time.monotonic() < deadline:
            repeat()
            runs += 1
    finally:
        proc.send_signal(signal.SIGINT)
        try:
            proc.wait(timeout=120)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()
    if not data.is_file():
        return f"perf record wrote nothing: {log.read_text()[-500:].strip()}"
    return ""


def _trimmed(text):
    return "".join(line.rstrip() + "\n" for line in text.splitlines() if not line.startswith("# ....."))


def report(data, out):
    perf = perf_binary()
    res = subprocess.run([perf, "report", "-i", str(data), "--stdio", "--no-children", "-g", "none",
                          "--fields", "overhead,dso,sym", "--percent-limit", REPORT_LIMIT],
                         capture_output=True, text=True, timeout=1800)
    out.write_text(_trimmed(res.stdout if res.returncode == 0 else res.stderr))


def diff(base, head, out):
    perf = perf_binary()
    res = subprocess.run([perf, "diff", "--sort", "dso,symbol", str(base), str(head)],
                         capture_output=True, text=True, timeout=1800)
    out.write_text(_trimmed(res.stdout if res.returncode == 0 else res.stderr))
    return top_growth(res.stdout) if res.returncode == 0 else ""


def short_symbol(name):
    depth = 0
    kept = []
    for ch in name:
        if ch in "(<":
            depth += 1
        elif ch in ")>":
            depth = max(0, depth - 1)
        elif depth == 0:
            kept.append(ch)
    words = "".join(kept).replace(" const", "").split()
    return words[-1] if words else name


def top_growth(text):
    best = None
    for line in text.splitlines():
        m = _DIFF_LINE.match(line)
        if m and (best is None or float(m.group(2)) > best[0]):
            best = (float(m.group(2)), m.group(4))
    if not best or best[0] <= 0:
        return ""
    return f"{short_symbol(best[1])} +{best[0]:.1f}pp"


def fold(data, out):
    perf = perf_binary()
    proc = subprocess.Popen([perf, "script", "-i", str(data), "-F", "comm,ip,sym", "--no-inline"],
                            stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True, errors="replace")
    stacks = Counter()
    comm = None
    frames = []
    for line in proc.stdout:
        line = line.rstrip("\n")
        if not line.strip():
            if comm is not None:
                stacks[";".join([comm, *reversed(frames)])] += 1
            comm, frames = None, []
        elif not line[0].isspace():
            comm = line.split()[0]
        else:
            parts = line.split(None, 1)
            frames.append(parts[1].split("+0x")[0] if len(parts) > 1 else "[unknown]")
    if comm is not None:
        stacks[";".join([comm, *reversed(frames)])] += 1
    proc.wait()
    with open(out, "w") as fh:
        for stack, count in stacks.most_common():
            fh.write(f"{stack} {count}\n")


def profile_case(directory, sides, pids, repeat, seconds):
    directory = Path(directory)
    notes = []
    for side in sides:
        data = directory / f"{side}.perf.data"
        error = record(pids[side], data, seconds, lambda s=side: repeat(s))
        if error:
            notes.append(f"{side}: {error}")
            continue
        report(data, directory / f"{side}.txt")
        fold(data, directory / f"{side}.folded")
    top = ""
    if len(sides) == 2 and not notes:
        top = diff(directory / f"{sides[0]}.perf.data", directory / f"{sides[1]}.perf.data",
                   directory / "diff.txt")
    return top, "; ".join(notes)
