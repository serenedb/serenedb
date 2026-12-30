#!/usr/bin/env python3
"""sampler.py <pid> <out>: until it is ended, looks at all threads of a process every few milliseconds: how many run, sleep or wait, and where in the kernel they wait.
One line per look: nanoseconds since 1970, "state=count" ..., "place in the kernel=count" ..., and each thread that runs or waits for the disk or for memory (state R or D) with its user and system time in 10 ms.
System calls are shown only where the machine lets a process look at its neighbour's (ptrace_scope 0)."""
import collections, os, signal, sys, time
pid, out = sys.argv[1], open(sys.argv[2], 'w', buffering=1 << 16)
signal.signal(signal.SIGTERM, lambda *_: sys.exit())
base = f'/proc/{pid}/task'
CALLS = {'202': 'futex', '9': 'mmap', '11': 'munmap', '28': 'madvise', '10': 'mprotect', '25': 'mremap'}
files, names = {}, {}
def opened(path):
    try: return os.open(path, os.O_RDONLY)
    except OSError: return None
def look_for_threads():
    try: tids = os.listdir(base)
    except OSError: return False
    for tid in tids:
        if tid not in files:
            stat = opened(f'{base}/{tid}/stat')
            if stat is not None: files[tid] = (stat, opened(f'{base}/{tid}/wchan'), opened(f'{base}/{tid}/syscall'))
    return True
def read(fd):
    if fd is None: return ''
    try: return os.pread(fd, 400, 0).decode(errors='replace')
    except OSError: return ''
n = 0
while True:
    if n % 40 == 0 and not look_for_threads(): break
    n += 1; states, places, busy, gone, now = collections.Counter(), collections.Counter(), [], [], time.time_ns()
    for tid, (stat, where, call) in files.items():
        text = read(stat)
        if not text: gone.append(tid); continue
        s = text.rsplit(') ', 1)[1].split(' ', 14); state = s[0]; states[state] += 1
        if state == 'S': places[read(where) or '-'] += 1; continue
        c = read(call).split(); name = CALLS.get(c[0], c[0]) if c else ''
        if name in ('munmap', 'madvise', 'mmap', 'mprotect') and len(c) > 3: name += f'({int(c[2], 16) >> 10}K,{int(c[3], 16)})'
        busy.append(f'{tid}:{state}:{read(where) if state == "D" else ""}:{name}:{s[11]}+{s[12]}')
    for tid in gone:
        for f in files.pop(tid): f is not None and os.close(f)
    if not files: break
    print(now, ','.join(f'{k}={v}' for k, v in states.items()), ','.join(f'{k}={v}' for k, v in places.most_common(6)), ' '.join(busy), sep='\t', file=out)
    time.sleep(0.001)
