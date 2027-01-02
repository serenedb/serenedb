"""phases.py: reads the timeline of a traced program (trace.py). runs(file) gives one list of events per statement, phases(run) where its time went:
the start of the threads, the first phase (scan and own tables), its end, the merge of the partitions, the rest"""
import collections
import statistics
import struct

EVENT = struct.Struct("<QQQqIIII16s")
Task = collections.namedtuple("Task", "begin end cpu system faults slept name tid arg")


def events(path):
    raw = open(path, "rb").read()
    found = []
    for x in EVENT.iter_unpack(raw[:len(raw) // EVENT.size * EVENT.size]):
        if x[0] == 0 and x[8][0] == 0:
            break
        found.append((*x[:8], x[8].split(b"\0")[0].decode(errors="replace")))
    return sorted(e for e in found if e[0] > 1)


def runs(path):
    """the events from each question to its answer"""
    every = events(path)
    asked = [i for i, e in enumerate(every) if e[8] == "asked"]
    for a, b in zip(asked, asked[1:] + [len(every)]):
        part = every[a:b]
        ready = [i for i, e in enumerate(part) if e[8] == "ready"]
        if ready:
            yield part[:ready[0] + 1]


def tasks(run):
    opened, found = {}, []
    for wall, cpu, system, arg, tid, kind, faults, slept, name in run:
        if kind == 0:
            opened[tid, name] = (wall, cpu, system, faults, slept, arg)
        elif kind == 1 and (tid, name) in opened:
            a = opened.pop((tid, name))
            found.append(Task(a[0], wall, cpu - a[1], system - a[2], faults - a[3], slept - a[4], name, tid, a[5]))
        elif kind == 2:
            found.append(Task(wall, wall, 0, 0, 0, 0, name, tid, arg))
    return sorted(found)


def phases(run):
    """a dict in ms, faults and rows; None where the statement has no GROUP BY that ends in a merge"""
    every = tasks(run)
    zero, ready = run[0][0], run[-1][0]
    pipeline = [t for t in every if t.name == "PipelineTask"]
    ends = [t for t in every if t.name == "finalize"]
    if not pipeline or not ends:
        return None
    first = [t for t in pipeline if t.begin < ends[0].begin]
    second = [t for t in pipeline if t.begin >= ends[0].begin]
    ms = lambda ns: ns / 1e6
    inside = lambda name, group: [t for t in every if t.name == name and any(t.tid == g.tid and g.begin <= t.begin <= g.end for g in group)]
    named = collections.defaultdict(list)
    for t in every:
        named[t.name].append(t)
    begins = sorted(t.begin for t in first)
    stops = sorted(t.end for t in first)
    result = {
        "total": ms(ready - zero),
        "before": ms(begins[0] - zero),
        "started": ms(begins[-1] - begins[0]),
        "half_started": ms(begins[len(begins) // 2] - begins[0]),
        "first": ms(stops[-1] - begins[0]),
        "half_done": ms(stops[len(stops) // 2] - begins[0]),
        "earliest_done": ms(stops[0] - begins[0]),
        "tasks": len(first),
        "tables": len(named["table"]),
        "first_wall": ms(sum(t.end - t.begin for t in first)),
        "first_cpu": ms(sum(t.cpu for t in first)),
        "first_system": ms(sum(t.system for t in first)),
        "first_faults": sum(t.faults for t in first),
        "first_slept": sum(t.slept for t in first),
        "table_cpu": ms(sum(t.cpu for t in named["table"])),
        "table_wall": ms(sum(t.end - t.begin for t in named["table"])),
        "table_faults": sum(t.faults for t in named["table"]),
        "combine_wall": ms(sum(t.end - t.begin for t in named["combine"])),
        "combine_cpu": ms(sum(t.cpu for t in named["combine"])),
        "combine_longest": ms(max((t.end - t.begin for t in named["combine"]), default=0)),
        "finalize": ms(sum(t.end - t.begin for t in ends)),
        "second": ms(max((t.end for t in second), default=ends[-1].end) - ends[0].begin),
        "second_tasks": len(second),
        "second_cpu": ms(sum(t.cpu for t in second)),
        "second_system": ms(sum(t.system for t in second)),
        "second_faults": sum(t.faults for t in second),
        "merges": len(named["merge"]),
        "merge_cpu": ms(sum(t.cpu for t in named["merge"])),
        "merge_longest": ms(max((t.end - t.begin for t in named["merge"]), default=0)),
        "last": ms(ready - max([t.end for t in pipeline] + [t.end for t in ends])),
        "stored": sum(t.arg for t in named["stored"]),
        "partitions": max((t.arg for t in named["partitions"]), default=0),
        "workers": max((t.arg for t in named["workers"]), default=0),
    }
    return result


def middle(found):
    """the medians of several runs"""
    return {key: statistics.median(f[key] for f in found) for key in found[0]}


HEAD = ("total before started first half_done second last | tasks tables first_cpu first_system first_faults first_slept table_wall combine_wall combine_longest | "
        "finalize merges merge_cpu merge_longest second_cpu second_system second_faults | stored partitions").split()


def line(values):
    cells = []
    for key in HEAD:
        if key == "|":
            cells.append("|")
            continue
        value = values[key]
        text = f"{value / 1e6:.2f}M" if key == "stored" else f"{value:.0f}" if value >= 100 or float(value).is_integer() else f"{value:.1f}" if value >= 10 else f"{value:.2f}"
        cells.append(f"{text:>{max(len(key), 6)}}")
    return " ".join(cells)


def head():
    return " ".join("|" if key == "|" else f"{key:>{max(len(key), 6)}}" for key in HEAD)
