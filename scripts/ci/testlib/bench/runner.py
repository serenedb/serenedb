import copy
import difflib
import json
import random
import re
import shutil
import statistics
import time
from collections import Counter
from dataclasses import dataclass, field

from . import api, box, counters, pgwire, profile, stats

SECONDARY = ("cpu", "instructions", "cycles")
PROFILE_LIMIT = 10
HUGE_PAGES_GAP = 10
SAMPLE_SECONDS = 0.05
MAX_REPS = 50
VOTED = stats.WORSE | stats.BETTER | {"noisy"}
_NUMBER = re.compile(r"\d+(?:\.\d+)?")


@dataclass
class Options:
    pairs: int = 5
    max_pairs: int = 30
    budget: float = 900.0
    profile: str = ""
    profile_seconds: float = 10.0
    sequential: bool = False
    quiet_s: float = 0.0
    quiet_cpus: float = 1.0
    drop_caches: bool = False
    keep: bool = False
    loads: int = 3
    cpus: tuple = ()
    client_cpus: tuple = ()
    tune: bool = False
    seed: int = 7


@dataclass
class Report:
    rows: list
    meta: dict
    broken: list = field(default_factory=list)


class Fatal(Exception):
    pass


def kind_of(metric):
    if metric == "size":
        return "size"
    if metric.startswith("recall"):
        return "quality"
    return "time"


def normalized_plan(text):
    return _NUMBER.sub("N", text or "")


def safe_name(name):
    return re.sub(r"[^A-Za-z0-9_.=-]+", "_", name)


class Run:
    def __init__(self, env, bench, sides, selected, opts, out):
        self.env = env
        self.bench = bench
        self.sides = list(sides)
        self.selected = selected
        self.opts = opts
        self.out = out
        self.work = env.work
        self.inst = {}
        self.counters = {}
        self.loads = [{}]
        self.load_rounds = [{}]
        self.errors = {s.name: {} for s in sides}
        self.digests = {s.name: {} for s in sides}
        self.plans = {s.name: {} for s in sides}
        self.setup = {}
        self.notes = []
        self.busy = []
        self.pair_wait = self.opts.quiet_s if getattr(bench, "wait_before_pairs", False) else 0
        self.profiled = {}
        self.tuned = False
        self.boost = ""
        self.huge_pages = {}
        self.reps = {}
        self.side_cases = {s.name: {c.id: c for c in bench.cases(s) if selected(c.id)} for s in sides}
        self.same_layout = getattr(bench, "same_layout", False)
        if self.same_layout:
            for cases in self.side_cases.values():
                for case in list(cases.values()):
                    single = copy.copy(case)
                    single.id += "_single"
                    single.setup = ("SET threads = 1", *case.setup)
                    case.setup = ("RESET threads", *case.setup)
                    cases[single.id] = single
        head = self.side_cases[self.sides[-1].name]
        self.order = list(head) + [i for s in self.sides[:-1] for i in self.side_cases[s.name] if i not in head]
        self.sample_log = open(out / "samples.jsonl", "w")

    @property
    def names(self):
        return [s.name for s in self.sides]

    @property
    def samples(self):
        return self.loads[-1]

    @property
    def rounds(self):
        return self.load_rounds[-1]

    def log(self, msg):
        self.env.log(f"{self.bench.name}: {msg}")

    def record(self, case_id, metric, side, rnd, value):
        self.samples.setdefault((case_id, metric), {}).setdefault(side, {})[rnd] = value
        self.sample_log.write(json.dumps({"case": case_id, "metric": metric, "side": side, "load": len(self.loads),
                                          "round": rnd, "value": value}) + "\n")

    def cold(self):
        why = box.drop_caches(self.bench.inputs(self.env), self.opts.drop_caches)
        if why and why not in self.notes:
            self.notes.append(why)

    def open(self, side):
        self.quiet()
        self.cold()
        started = time.monotonic()
        try:
            with box.affinity(self.opts.cpus):
                if self.same_layout and self.inst:
                    name, original = next(iter(self.inst.items()))
                    if original.conn or original.server.alive() or original.lock or self.env.reuse:
                        raise RuntimeError("expected a detached instance with a fresh data directory")
                    inst = copy.copy(original)
                    inst.server = self.bench.server(self.env, side)
                    inst.server.datadir = inst.server.home / "snapshot"
                    shutil.copytree(original.server.datadir, inst.server.datadir)
                    self.log(f"{side.name} copied the stopped {name} database for load {len(self.loads)}")
                else:
                    inst = self.bench.open(self.env, side)
                if self.same_layout:
                    inst.setup = {}
        except api.Unsupported:
            raise
        except Exception as e:
            raise Fatal(f"{side.name}: cannot load the data: {e}") from e
        self.inst[side.name] = inst
        self.setup[side.name] = inst.setup
        for case_id, metrics in inst.setup.items():
            for metric, value in metrics.items():
                if metric != "reused":
                    self.record(case_id, metric, side.name, 0, value)
        if hasattr(inst, "pause"):
            self.stopped(side.name, inst.pause())
        self.log(f"{side.name} ready in {time.monotonic() - started:.0f}s")

    def resume(self, names):
        if self.opts.drop_caches and any(hasattr(self.inst[name], "resume") for name in names):
            why = box.drop_page_cache(compact=True)
            note = f"memory was not compacted before the servers started ({why})"
            if why and note not in self.notes:
                self.notes.append(note)
        for name in names:
            inst = self.inst[name]
            if hasattr(inst, "resume"):
                with box.affinity(self.opts.cpus):
                    inst.resume()
                share = box.code_huge_pages(inst.pid)
                if share is not None:
                    self.huge_pages.setdefault(name, []).append(share)
            c, why = counters.open_counters(inst.pid)
            self.counters[name] = c
            if why and why not in self.notes:
                self.notes.append(why)

    def open_all(self):
        for side in list(self.sides):
            try:
                self.open(side)
            except api.Unsupported as e:
                if side is self.sides[-1]:
                    raise Fatal(f"{side.name}: {e}") from e
                self.notes.append(f"{side.name} skipped: {e}")
                self.sides.remove(side)
        self.resume(self.names)

    def stopped(self, name, stop):
        if stop and stop[0] == "stuck":
            self.notes.append(f"{name}: serened did not stop on SIGTERM")
        elif stop and stop[1] not in (0, None):
            self.notes.append(f"{name}: serened exited with {stop[1]} on shutdown")

    def close(self, name):
        c = self.counters.pop(name, None)
        if c:
            c.close()
        inst = self.inst.pop(name, None)
        if inst is None:
            return
        try:
            stop = inst.close()
        except Exception as e:
            stop = ("error", str(e))
        self.stopped(name, stop)
        if not self.opts.keep and not self.env.reuse:
            shutil.rmtree(self.env.work / name, ignore_errors=True)

    def once(self, name, case, reps=1):
        inst = self.inst[name]
        c = self.counters.get(name)
        try:
            inst.prepare(case)
            if c:
                c.start()
            cpu0 = counters.cpu_time(inst.pid)
            t0 = time.perf_counter_ns()
            for _ in range(reps):
                outcome = inst.run(case)
            t1 = time.perf_counter_ns()
            cpu1 = counters.cpu_time(inst.pid)
            counts = c.stop() if c else {}
        except pgwire.QueryError:
            if c:
                c.stop()
            raise
        except (OSError, RuntimeError) as e:
            if c:
                c.stop()
            if not inst.alive():
                raise Fatal(f"{name}: serened died during {case.id}: {e}; its log: {inst.log()}") from e
            inst.reset()
            raise pgwire.QueryError({"M": f"{type(e).__name__}: {e}"}) from e
        values = {"time": (t1 - t0) / 1e9 / reps}
        if cpu0 is not None and cpu1 is not None:
            values["cpu"] = (cpu1 - cpu0) / 1e9 / reps
        values.update({k: v / reps for k, v in counts.items()})
        values.update(outcome.metrics)
        return outcome, values

    def has(self, name, case_id):
        return case_id in self.side_cases[name]

    def warmup(self, names):
        for case_id in self.order:
            for name in names:
                if not self.has(name, case_id):
                    continue
                try:
                    outcome, values = self.once(name, self.side_cases[name][case_id])
                    self.digests[name][case_id] = outcome.digest
                    reps = min(MAX_REPS, max(1, int(SAMPLE_SECONDS / max(values["time"], 1e-6))))
                    self.reps[case_id] = min(self.reps.get(case_id, MAX_REPS), reps)
                except pgwire.QueryError as e:
                    self.errors[name][case_id] = str(e)
        for case_id in self.order:
            for name in names:
                inst = self.inst[name]
                if not hasattr(inst, "explain") or not self.has(name, case_id) or case_id in self.errors[name]:
                    continue
                try:
                    self.plans[name][case_id] = inst.explain(self.side_cases[name][case_id])
                except pgwire.QueryError as e:
                    self.plans[name][case_id] = f"EXPLAIN failed: {e}"

    def measurable(self, names):
        return [i for i in self.order if all(self.has(n, i) and i not in self.errors[n] for n in names)]

    def background(self):
        return api.background(getattr(inst, "pid", None) for inst in self.inst.values())[:2]

    def wait_before_pair(self):
        begin = time.monotonic()
        limit = begin + self.pair_wait
        busy = box.busy_cpus(0.5)
        if busy <= self.opts.quiet_cpus:
            return
        self.log(f"pausing before the pair with {busy:.1f} other CPUs busy")
        while busy > self.opts.quiet_cpus and time.monotonic() < limit:
            busy = box.busy_cpus(0.5)
        elapsed = time.monotonic() - begin
        self.pair_wait = max(0, self.pair_wait - elapsed)
        self.log(f"resuming after {elapsed:.1f}s with {busy:.1f} other CPUs busy")

    def round(self, rnd, case_ids, names):
        order = list(case_ids)
        random.Random(self.opts.seed * 1000003 + rnd).shuffle(order)
        check = True
        for i, case_id in enumerate(order):
            if self.pair_wait and check:
                self.wait_before_pair()
            begin, before = self.background()
            for name in (names if (rnd + i) % 2 == 0 else names[::-1]):
                if case_id in self.errors[name]:
                    continue
                try:
                    _, values = self.once(name, self.side_cases[name][case_id], self.reps.get(case_id, 1))
                except pgwire.QueryError as e:
                    self.errors[name][case_id] = str(e)
                    continue
                for metric, value in values.items():
                    self.record(case_id, metric, name, rnd, value)
            end, after = self.background()
            check = after - before > self.opts.quiet_cpus * (end - begin)
            self.log(f"ambient {len(self.loads)} {rnd} {case_id} {end - begin:.6f} {after - before:.6f}")
        self.rounds[rnd] = len(order)
        self.busy.append(box.busy_cpus(0.5))

    def comparison(self, case_id, metric, load=-1):
        if len(self.sides) < 2:
            return None
        values = self.loads[load].get((case_id, metric), {})
        base, head = values.get(self.names[0], {}), values.get(self.names[1], {})
        rounds = sorted(base.keys() & head.keys())
        return stats.compare([base[r] for r in rounds], [head[r] for r in rounds], kind_of(metric))

    def votes(self, case_id, metric):
        first = self.comparison(case_id, metric, 0)
        if not first or first.verdict not in VOTED:
            return [first] if first else []
        return [first, *(c for c in (self.comparison(case_id, metric, k) for k in range(1, len(self.loads))) if c)]

    def verdict(self, case_id, metric):
        votes = self.votes(case_id, metric)
        if len(votes) < 2:
            return votes[0].verdict if votes else ""
        word, n = Counter(c.verdict for c in votes).most_common(1)[0]
        return word if 2 * n > max(self.opts.loads, len(votes)) else "unclear"

    def quiet(self):
        if getattr(self.bench, "wait_before_pairs", False):
            self.busy.append(box.busy_cpus(0.5))
            return
        state = box.wait_quiet(self.opts.quiet_s, self.opts.quiet_cpus, self.log)
        self.busy.append(state["busy_cpus"])
        if self.opts.quiet_s and not state["quiet"]:
            self.opts.quiet_s = 0.0
            self.log(f"the box stayed busy for {state['waited_s']:.0f}s: the rest of the run does not wait for it")

    def interleaved(self):
        self.open_all()
        self.quiet()
        self.log(f"warming up {len(self.order)} case(s)")
        self.warmup(self.names)
        self.measure(self.measurable(self.names))
        if len(self.sides) == 2:
            self.reload()
        if self.opts.profile:
            self.profiles(self.measurable(self.names), self.names)

    def measure(self, ids, label=""):
        for rnd in range(1, self.opts.pairs + 1):
            self.log(f"{label}round {rnd}/{self.opts.pairs} of {len(ids)} case(s)")
            self.round(rnd, ids, self.names)
        if len(self.sides) == 2:
            self.confirm(ids, label)

    def confirm(self, ids, label=""):
        deadline = time.monotonic() + self.opts.budget
        rnd = self.opts.pairs
        while rnd < self.opts.max_pairs and time.monotonic() < deadline:
            todo = [i for i in self.measurable(self.names)
                    if i in ids and stats.needs_confirmation(self.comparison(i, "time"))]
            if not todo:
                break
            rnd += 1
            self.log(f"{label}confirming {len(todo)} case(s), round {rnd}/{self.opts.max_pairs}")
            self.round(rnd, todo, self.names)

    def pending(self):
        left = self.opts.loads - len(self.loads)
        keys = []
        for key in self.loads[0]:
            votes = self.votes(*key) if key[1] not in SECONDARY else []
            if not votes or votes[0].verdict not in VOTED:
                continue
            top = Counter(c.verdict for c in votes).most_common(1)[0][1]
            if 2 * top <= self.opts.loads < 2 * (top + left):
                keys.append(key)
        return keys

    def reload(self):
        phases = {p for s in self.setup.values() for p in s}
        for load in range(2, self.opts.loads + 1):
            keys = self.pending()
            if not keys:
                return
            if self.env.reuse:
                self.notes.append("no verdict was checked on a fresh load: the run reuses loaded data")
                return
            for name in list(self.inst):
                self.close(name)
            self.loads.append({})
            self.load_rounds.append({})
            if self.opts.keep:
                self.env = copy.copy(self.env)
                self.env.work = self.work / f"load{load}"
            self.log(f"loading both sides again to check {len(keys)} verdict(s)")
            for side in self.sides[::-1] if load % 2 == 0 else self.sides:
                try:
                    self.open(side)
                except api.Unsupported as e:
                    raise Fatal(f"{side.name}: {e}") from e
            self.resume(self.names[::-1] if load % 2 == 0 else self.names)
            self.quiet()
            ids = [i for i in dict.fromkeys(case_id for case_id, _ in keys if case_id not in phases)
                   if i in self.measurable(self.names)]
            for case_id in ids:
                for name in self.names:
                    try:
                        self.once(name, self.side_cases[name][case_id])
                    except pgwire.QueryError as e:
                        self.errors[name][case_id] = str(e)
            self.measure([i for i in ids if i in self.measurable(self.names)], f"load {load}: ")

    def sequential(self):
        for side in list(self.sides):
            try:
                self.open(side)
            except api.Unsupported as e:
                if side is self.sides[-1]:
                    raise Fatal(f"{side.name}: {e}") from e
                self.notes.append(f"{side.name} skipped: {e}")
                self.sides.remove(side)
                continue
            self.resume([side.name])
            self.quiet()
            self.warmup([side.name])
            ids = self.measurable([side.name])
            for rnd in range(1, self.opts.pairs + 1):
                self.log(f"{side.name}: round {rnd}/{self.opts.pairs}")
                self.round(rnd, ids, [side.name])
            if self.opts.profile == "cases":
                self.profiles(ids, [side.name])
            self.close(side.name)
        if self.opts.profile == "cases" and len(self.sides) == 2:
            for case_id, (folder, _, note) in list(self.profiled.items()):
                path = self.out.parent / folder
                base, head = path / f"{self.names[0]}.perf.data", path / f"{self.names[1]}.perf.data"
                if base.is_file() and head.is_file():
                    self.profiled[case_id] = (folder, profile.diff(base, head, path / "diff.txt"), note)

    def profiles(self, ids, names):
        if self.opts.profile == "slower":
            ids = [i for i in ids if self.verdict(i, "time") == "slower"][:PROFILE_LIMIT]
        for name in names if ids else ():
            if hasattr(self.inst[name], "profiling"):
                self.log(f"{name}: restarting serened without the huge-page copy of its code, so perf can name it")
                with box.affinity(self.opts.cpus):
                    self.inst[name].profiling()
        for case_id in ids:
            self.log(f"profiling {case_id} on {', '.join(names)}")
            folder = self.out / "profiles" / safe_name(case_id)

            def repeat(name, case_id=case_id):
                inst = self.inst[name]
                case = self.side_cases[name][case_id]
                inst.prepare(case)
                inst.run(case)

            for name in names:
                repeat(name)
            top, note = profile.profile_case(folder, names, {n: self.inst[n].pid for n in names}, repeat,
                                             self.opts.profile_seconds)
            known = self.profiled.get(case_id, ("", "", ""))
            self.profiled[case_id] = (str(folder.relative_to(self.out.parent)), top or known[1],
                                      "; ".join(filter(None, (known[2], note))))

    def uneven_huge_pages(self):
        if len(self.sides) < 2:
            return
        base, head = (self.huge_pages.get(name, []) for name in self.names)
        for load, (b, h) in enumerate(zip(base, head), 1):
            if abs(b - h) > HUGE_PAGES_GAP:
                self.notes.append(f"load {load}: {self.names[0]} had {b}% of its code on huge pages and "
                                  f"{self.names[1]} {h}%, which can change times without changing instructions")

    def execute(self):
        tuning = box.Tuning() if self.opts.tune else None
        try:
            why = tuning.start() if tuning else ""
            self.tuned = bool(tuning) and not why
            self.boost = tuning.boost if self.tuned else ""
            if why:
                self.notes.append(f"the CPUs were not tuned: {why}")
            with box.affinity(self.opts.client_cpus):
                if self.opts.sequential and len(self.sides) == 2:
                    self.sequential()
                else:
                    self.interleaved()
            self.uneven_huge_pages()
        finally:
            for name in list(self.inst):
                self.close(name)
            if tuning:
                tuning.stop()
            self.sample_log.close()
        return self.rows()

    def rows(self):
        two = len(self.sides) == 2
        base, head = (self.names[0], self.names[1]) if two else (None, self.names[-1])
        rows = []
        for phase in dict.fromkeys(p for s in self.setup.values() for p in s):
            for metric in sorted({m for s in self.setup.values() for m in s.get(phase, {}) if m != "reused"}):
                rows.append({**self.row(phase, metric, base, head, phase), "setup": True})
        for case_id in self.order:
            case = (self.side_cases[head].get(case_id) or
                    next(self.side_cases[n][case_id] for n in self.names if self.has(n, case_id)))
            row = self.row(case_id, "time", base, head, case.title)
            row.update(self.flags(case_id, base, head))
            for metric in SECONDARY:
                c = self.comparison(case_id, metric, 0)
                row[metric] = c.ratio if c else None
                if metric == "instructions" and row["verdict"] == "noisy":
                    row["steady"] = bool(c and c.verdict == "same")
            rows.append(row)
            for metric in sorted({m for (i, m) in self.loads[0] if i == case_id and kind_of(m) == "quality"}):
                extra = self.row(case_id, metric, base, head, case.title)
                extra.update({k: v for k, v in row.items() if k in ("status", "results", "plan")})
                rows.append(extra)
        return rows

    def row(self, case_id, metric, base, head, title):
        values = self.loads[0].get((case_id, metric), {})
        row = {"bench": self.bench.name, "scale": self.env.scale, "case": case_id, "title": title,
               "metric": metric, "kind": kind_of(metric), "base": None, "head": None, "ratio": None,
               "lo": None, "hi": None, "p": None, "n": 0, "verdict": "", "first": "", "loads": 1, "votes": [],
               "ratios": [], "steady": False, "status": "", "results": "", "plan": "", "error": "", "profile": "",
               "top": "", "cpu": None, "instructions": None, "cycles": None, "reps": self.reps.get(case_id, 1),
               "reused": bool(any(self.setup.get(n, {}).get(case_id, {}).get("reused") for n in self.names))}
        h = list(values.get(head, {}).values())
        if h:
            row["head"] = statistics.median(h)
            row["n"] = len(h)
        if base:
            b = list(values.get(base, {}).values())
            if b:
                row["base"] = statistics.median(b)
            votes = self.votes(case_id, metric)
            if votes:
                c = votes[0]
                row.update(base=c.base, head=c.head, ratio=c.ratio, lo=c.lo, hi=c.hi,
                           p=None if c.p != c.p else c.p, n=c.n, verdict=self.verdict(case_id, metric),
                           first=c.verdict, loads=len(votes))
            if len(votes) > 1:
                row.update(votes=[v.verdict for v in votes], ratios=[v.ratio for v in votes])
        return row

    def flags(self, case_id, base, head):
        flags = {}
        sides = [n for n in (base, head) if n]
        missing = [n for n in sides if not self.has(n, case_id)]
        failed = {n: self.errors[n][case_id] for n in sides if case_id in self.errors[n]}
        if missing:
            flags["status"] = "gone" if head in missing else "new"
        elif head in failed and base not in failed:
            flags["status"] = "error"
            flags["error"] = failed[head]
        elif base in failed and head not in failed:
            flags["status"] = "fixed"
            flags["error"] = failed[base]
        elif failed:
            flags["status"] = "broken"
            flags["error"] = failed[head]
        if base and not missing and not failed:
            b, h = self.digests[base].get(case_id), self.digests[head].get(case_id)
            if b is not None and h is not None:
                flags["results"] = "same" if b == h else "differ"
            bp, hp = self.plans[base].get(case_id), self.plans[head].get(case_id)
            if bp is not None and hp is not None:
                changed = normalized_plan(bp) != normalized_plan(hp)
                flags["plan"] = "changed" if changed else "same"
                if changed:
                    self.write_plans(case_id, bp, hp)
            if self.side_cases[base][case_id].title != self.side_cases[head][case_id].title:
                flags["status"] = "redefined"
        if case_id in self.profiled:
            flags["profile"], flags["top"], note = self.profiled[case_id]
            if note:
                flags["error"] = note
        return flags

    def write_plans(self, case_id, base_plan, head_plan):
        folder = self.out / "plans"
        folder.mkdir(exist_ok=True)
        name = safe_name(case_id)
        (folder / f"{name}.base.txt").write_text(base_plan + "\n")
        (folder / f"{name}.head.txt").write_text(head_plan + "\n")
        (folder / f"{name}.diff").write_text("".join(difflib.unified_diff(
            base_plan.splitlines(True), head_plan.splitlines(True), "base", "head")))


def run_benchmark(env, bench, sides, selected, opts, out, info):
    out.mkdir(parents=True, exist_ok=True)
    started = time.monotonic()
    run = None
    fatal = ""
    rows = []
    try:
        run = Run(env, bench, sides, selected, opts, out)
        prepared = time.monotonic()
        bench.prepare(env)
        info["prepare_s"] = round(time.monotonic() - prepared, 1)
        rows = run.execute()
    except Fatal as e:
        fatal = str(e)
    except Exception as e:
        fatal = f"{type(e).__name__}: {e}"
        if run:
            run.sample_log.close()
    meta = {**info, "bench": bench.name, "scale": env.scale, "sides": run.names if run else [],
            "seconds": round(time.monotonic() - started, 1), "notes": run.notes if run else [],
            "rounds": run.load_rounds[0] if run else {}, "loads": len(run.loads) if run else 0,
            "reload_rounds": run.load_rounds[1:] if run else [], "fatal": fatal,
            "cpus": box.cpu_text(opts.cpus), "client_cpus": box.cpu_text(opts.client_cpus),
            "tuned": bool(run and run.tuned), "boost": run.boost if run else "",
            "huge_pages": run.huge_pages if run else {},
            "busy_cpus_max": round(max(run.busy, default=0.0), 2) if run else 0.0}
    (out / "cases.jsonl").write_text("".join(json.dumps(r) + "\n" for r in rows))
    (out / "info.json").write_text(json.dumps(meta, indent=1))
    broken = [f"{r['case']}: {r['error']}" for r in rows if r["status"] == "error"]
    if fatal:
        broken.insert(0, fatal)
    return Report(rows, meta, broken)
