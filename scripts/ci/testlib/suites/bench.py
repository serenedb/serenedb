import fnmatch
import importlib.util
import inspect
import json
import math
import os
import re
import shutil
import subprocess
import time
from pathlib import Path

from ..bench import api, box, published, render, runner
from ..bench.scale import scale_factor
from ..config import Build, _cmake_cache
from ..scheduler import FAILED, PASSED, Outcome, Unit
from . import plan, skipped

DEFAULT_COST = 1800.0
DEFAULT_DATA = Path("/mnt/data/bench")
_VERSION = re.compile(r"\(([0-9a-f]{7,40})(-dirty)?\)")


def bench_dir(root):
    return Path(root) / "tests" / "bench"


def discover(root):
    found = []
    for path in sorted(bench_dir(root).glob("*/bench.py")):
        spec = importlib.util.spec_from_file_location(f"sdb_bench_{path.parent.name.replace('-', '_')}", path)
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        classes = [c for _, c in inspect.getmembers(module, inspect.isclass)
                   if issubclass(c, api.Benchmark) and c.__module__ == module.__name__ and c.name]
        if len(classes) != 1:
            raise SystemExit(f"{path} must define exactly one benchmark class with a name")
        found.append(classes[0](path.parent, root))
    return found


def data_root(args):
    if args.bench_data:
        return Path(args.bench_data).expanduser().resolve()
    if os.environ.get("SDB_BENCH_DATA"):
        return Path(os.environ["SDB_BENCH_DATA"])
    if DEFAULT_DATA.parent.is_dir() and os.access(DEFAULT_DATA.parent, os.W_OK):
        return DEFAULT_DATA
    return Path.home() / ".cache" / "serenedb-bench"


def requested_scale(args, bench, default):
    scale = default
    for item in args.bench_scale:
        name, _, value = item.rpartition("=")
        if not name:
            scale = value
        elif name == bench.name:
            return value
    return scale


def scale_for(args, bench):
    return _checked(bench, requested_scale(args, bench, bench.default_scale))


def _checked(bench, scale):
    if scale == "large":
        scale = bench.large_scale or bench.default_scale
    if bench.factor_scale and scale not in bench.scales:
        scale = next((name for name, sf in bench.scales.items() if sf == scale_factor(scale)), scale)
    if not bench.has_scale(scale):
        accepted = ", ".join(bench.scales) + (" or a scale factor" if bench.factor_scale else "")
        raise SystemExit(f"{bench.name} has no scale {scale!r}: {accepted}")
    return scale


def check_build(build, what):
    cache = _cmake_cache(build.dir)
    if build.sanitize or build.build_type not in api.OPTIMIZED:
        raise SystemExit(f"{what} {build.dir} is a {build.build_type or 'unknown'} build"
                         f"{' with ' + build.sanitize if build.sanitize else ''}: benchmarks need an "
                         "optimized one, such as the perf preset (cmake --preset perf)")
    return "asserts on (SDB_DEV)" if cache.get("SDB_DEV", "").upper() in ("ON", "TRUE", "1") else ""


def describe(build, label):
    info = {"label": label, "dir": str(build.dir), "compiler": "", "warning": ""}
    serened = build.bin("serened")
    try:
        version = subprocess.run([str(serened), "--version"], capture_output=True, text=True, timeout=60).stdout
        m = _VERSION.search(version)
        if m and not label:
            info["label"] = m.group(1)[:9] + (m.group(2) or "")
    except (OSError, subprocess.TimeoutExpired):
        pass
    if shutil.which("readelf"):
        res = subprocess.run(["readelf", "-p", ".comment", str(serened)], capture_output=True, text=True)
        names = sorted({line.split("]", 1)[1].strip() for line in res.stdout.splitlines() if "]" in line})
        info["compiler"] = "; ".join(n for n in names if "clang" in n or "GCC" in n)
    info["label"] = info["label"] or str(build.dir)
    return info


def default_base_rev(root):
    res = subprocess.run(["git", "-C", str(root), "merge-base", "origin/main", "HEAD"], capture_output=True,
                         text=True)
    return res.stdout.strip() if res.returncode == 0 else ""


class Setup:
    def __init__(self, ctx, args):
        self.ctx = ctx
        self.args = args
        root = ctx.root
        self.head = api.Side("head", ctx.build, root, None, args.bench_head_arg + args.bench_arg)
        self.info = {"head": describe(ctx.build, os.environ.get("SDB_SHA", "")[:9]),
                     "box": box.machine(), "quiet_cpus": max(1.0, 0.03 * (os.cpu_count() or 1))}
        self.info["head"]["warning"] = check_build(ctx.build, "the build")
        self.info["head"]["args"] = list(self.head.args)
        self.sides = [self.head]
        if args.bench_baseline:
            path = Path(args.bench_baseline)
            build = Build.load(root, (path if path.is_absolute() else root / path).resolve())
            rev = args.bench_base_rev or default_base_rev(root)
            self.base = api.Side("base", build, root, rev or None, args.bench_base_arg + args.bench_arg)
            self.info["base"] = describe(build, os.environ.get("SDB_BENCH_BASE_SHA", "")[:9])
            self.info["base"]["warning"] = check_build(build, "the baseline")
            self.info["base"]["rev"] = rev
            self.info["base"]["args"] = list(self.base.args)
            self.sides = [self.base, self.head]
        self.data = data_root(args)
        quiet = args.bench_quiet if args.bench_quiet is not None else (600.0 if os.environ.get("CI") else 0.0)
        drop = args.bench_drop_caches if args.bench_drop_caches is not None else bool(os.environ.get("CI"))
        tune = args.bench_tune if args.bench_tune is not None else bool(os.environ.get("CI"))
        client, cpus = box.cpu_plan() if args.bench_pin else ((), ())
        self.info["box"]["serened_cpus"] = box.cpu_text(cpus)
        self.opts = runner.Options(pairs=args.bench_pairs, max_pairs=max(args.bench_pairs, args.bench_max_pairs),
                                   budget=args.bench_budget, profile=args.bench_profile or "",
                                   profile_seconds=args.bench_profile_seconds,
                                   sequential=args.bench_sequential, quiet_s=quiet,
                                   quiet_cpus=self.info["quiet_cpus"], drop_caches=drop, keep=args.keep,
                                   loads=max(1, args.bench_loads), cpus=cpus, client_cpus=client, tune=tune)
        self.info["repro"] = repro(ctx, args)


def repro(ctx, args):
    argv = ["scripts/ci/test.py", "--build-dir", "<head build>", "--suite", "bench"]
    if args.bench_baseline:
        argv += ["--bench-baseline", "<base build>"]
    for item in args.bench_scale:
        argv += ["--bench-scale", item]
    argv += ["--test", "'bench:<benchmark>:<case>'", "--bench-pairs", "15", "--bench-profile"]
    return " ".join(argv)


def selector(bench, patterns):
    uid = f"bench:{bench.name}"
    own = [p for p in patterns or () if bench.in_all or p == uid or p.startswith(f"{uid}:")]
    if not patterns or any(fnmatch.fnmatchcase(uid, p) for p in own):
        return lambda case_id: True
    return lambda case_id: any(fnmatch.fnmatchcase(f"{uid}:{case_id}", p) for p in own)


def wanted(bench, patterns):
    uid = f"bench:{bench.name}"
    listed = not patterns or any(not p.startswith("bench:") or fnmatch.fnmatchcase(bench.name, p.split(":")[1])
                                 for p in patterns)
    return listed and (bench.in_all or any(p == uid or p.startswith(f"{uid}:") for p in patterns or ()))


def unmatched(found, patterns):
    return sorted(p for p in patterns or () if p.startswith("bench:") and not any(wanted(b, [p]) for b in found))


def bench_units(ctx, args, skips):
    found = discover(ctx.root)
    missing = unmatched(found, args.test)
    if missing:
        raise SystemExit(f"{', '.join(missing)} selects no benchmark of tests/bench, where those outside the default "
                         "set, such as tpch and ssb, run only when named")
    if args.bench_published:
        return published_units(ctx, args, skips, found)
    alone = [b.name for b in found if wanted(b, args.test) and not b.versus_base]
    if alone:
        raise SystemExit(f"{', '.join(alone)} runs only its published driver, without a merge base: add "
                         "--bench-published")
    setup = Setup(ctx, args)
    units = []
    for bench in found:
        if not wanted(bench, args.test):
            continue
        uid = f"bench:{bench.name}"
        skip = skipped(skips, uid)
        if skip:
            ctx.skips.append((uid, skip))
            continue
        scale = scale_for(args, bench)
        try:
            ids = [c.id for c in bench.cases(setup.head)]
        except (OSError, ValueError, KeyError) as e:
            raise SystemExit(f"{bench.dir}: {e}")
        cost, timeout = plan(ctx, uid, bench.scale_cost(scale) or DEFAULT_COST)
        units.append(Unit(uid, "bench", _run(ctx, setup, bench, scale, uid), cpus=ctx.jobs, mem_gb=ctx.mem_gb,
                          cost=cost, timeout=timeout, members=tuple(f"{uid}:{i}" for i in ids), label=False))
    ctx.bench = setup
    return units


def published_units(ctx, args, skips, found):
    units = []
    for bench in found:
        if not wanted(bench, args.test):
            continue
        uid = f"bench:{bench.name}"
        if not bench.published:
            raise SystemExit(f"{bench.name} has no published driver: run it without --bench-published")
        skip = skipped(skips, uid)
        if skip:
            ctx.skips.append((uid, skip))
            continue
        scale = ""
        if bench.published_datasets:
            asked = requested_scale(args, bench, bench.default_scale)
            scale = published.dataset(bench, asked)
            if not scale:
                raise SystemExit(f"a scale of {bench.name} is {published.datasets_text(bench)}, not {asked}")
        elif bench.factor_scale:
            scale = f"{bench.scale_params(scale_for(args, bench)):g}"
        units.append(Unit(uid, "bench", _published(ctx, args, bench, scale), cpus=ctx.jobs, mem_gb=ctx.mem_gb,
                          cost=DEFAULT_COST, timeout=math.inf, members=(uid,), label=False))
    return units


def _published(ctx, args, bench, scale):
    def run(r):
        out = ctx.out_dir / "bench" / bench.name
        out.mkdir(parents=True, exist_ok=True)
        p = published.Run(r, build=ctx.build, bench=bench.name, scale=scale, entry=args.bench_entry,
                          ref=args.bench_ref, work=data_root(args) / bench.name / "published", log=_log)
        try:
            result = bench.published(p)
        except (OSError, RuntimeError, ValueError) as e:
            return Outcome(FAILED, str(e)[:2000], signature=f"bench: {bench.name} published driver")
        finally:
            if r.log.exists():
                shutil.copyfile(r.log, out / "driver.log")
        if args.bench_machine:
            result["machine"] = args.bench_machine
        (out / "result.json").write_text(json.dumps(result, indent=4) + "\n")
        sources = bench.query_sources(p.checkout, args.bench_entry) if p.checkout else {}
        if sources:
            (out / "source.json").write_text(json.dumps({"repo": f"serenedb/{p.repo}", "commit": p.commit,
                                                         "queries": sources}, indent=1) + "\n")
        return Outcome(PASSED, str(out / "result.json"))

    return run


def _log(msg):
    print(f"[{time.strftime('%H:%M:%S')}] {msg}", flush=True)


def _disk_check(setup, bench, scale, work):
    need = bench.scale_disk(scale)
    if not need:
        return ""
    data_gb, side_gb = need
    sides = 1 if setup.opts.sequential else len(setup.sides)
    checks = [(setup.data, data_gb), (work, side_gb * sides)]
    if setup.data.exists() and work.exists() and os.stat(setup.data).st_dev == os.stat(work).st_dev:
        checks = [(work, data_gb + side_gb * sides)]
    for path, gb in checks:
        probe = path
        while not probe.exists():
            probe = probe.parent
        free = shutil.disk_usage(probe).free / (1 << 30)
        if free < gb:
            return (f"{bench.name} at {scale} needs about {gb:.0f} GB free in {path}, which has {free:.0f} GB; "
                    f"free space{', or run the sides one after the other with --bench-sequential' if sides > 1 else ''}")
    return ""


def _run(ctx, setup, bench, scale, uid):
    def run(r):
        args = setup.args
        work = Path(args.bench_work).resolve() / bench.name if args.bench_work else r.dir
        problem = _disk_check(setup, bench, scale, work)
        if problem:
            return Outcome(FAILED, problem, signature="bench: disk")
        prep = setup.sides[0]
        env = api.Env(ctx=ctx, run=r, bench=bench, scale=scale, data_root=setup.data, work=work, prep=prep,
                      log=_log, reuse=args.bench_reuse)
        out = ctx.out_dir / "bench" / bench.name
        report = runner.run_benchmark(env, bench, setup.sides, selector(bench, args.test), setup.opts, out,
                                      {"data": str(setup.data / bench.name)})
        return outcome(bench.name, report)

    return run


def outcome(name, report):
    counts = {}
    for row in report.rows:
        f = render.flag(row)
        counts[f] = counts.get(f, 0) + 1
    detail = ", ".join(f"{n} {f}" for f, n in sorted(counts.items()))
    if report.broken:
        return Outcome(FAILED, "; ".join(report.broken)[:2000], signature=f"bench: {report.broken[0][:120]}")
    failing = sorted((r for r in report.rows if render.failing(r)),
                     key=lambda r: (render.flag(r) in ("unclear", "noisy"), render.severity(r)))
    if failing:
        flags = sorted({render.flag(r) for r in failing})
        return Outcome(FAILED, f"{', '.join(render.brief(r) for r in failing)[:2000]} ({detail})",
                       signature=f"bench: {name} {', '.join(flags)}")
    return Outcome(PASSED, detail)


def finish(ctx):
    setup = getattr(ctx, "bench", None)
    out = ctx.out_dir / "bench"
    if not setup or not out.is_dir():
        return
    text = render.write(out, setup.info)
    print(text)
    print(f"\nevery case: {out / 'diff.md'} (and diff.csv); samples, plans and profiles under {out}/<benchmark>/",
          flush=True)
