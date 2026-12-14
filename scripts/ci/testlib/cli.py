import argparse
import fnmatch
import hashlib
import json
import math
import os
import platform
import re
import shutil
import socket
import subprocess
import sys
import time
from collections import defaultdict
from pathlib import Path

from . import attribution, report, selection, store
from .config import CONFIGS, Build, cpu_count, memory_gb
from .scheduler import INTERRUPTED_EXIT, Context, Scheduler, Unit, install_signal_handlers
from .suites import load_skips
from .suites import bench, drivers, fuzz, gtest, pg_regress, sqllogic
from .timing import Timing

ROOT = Path(__file__).resolve().parents[3]
_GENERATED = re.compile(r"^(.*?)(?:\.\d+)?\.gen\.test(?:_slow)?$")
_GTEST_CASE = re.compile(r"^\s*(?:TYPED_)?TEST(?:_F|_P)?\s*\(\s*(\w+)\s*,\s*(\w+)\s*\)", re.M)
SCRIPT_TESTS = ("sqllogic:", "recovery:", "postgres:", "duck:")
DRIVER_DIRS = {"network": ("network:hba",), "spec": ("drivers:*",), "run.sh": ("drivers:*",),
               "stress": ("stress:*",), "sqlsmith": ("sqlsmith",)}
CPP_SOURCES = (".cpp", ".cc", ".h", ".hpp")
SUITES = ("sqllogic", "recovery", "internet", "cancellation", "gtest", "iresearch", "iresearch-load",
          "drivers", "re2", "croaring", "sqlsmith", "stress", "postgres", "duck", "pg-regress", "bench")
DEFAULT_SUITES = tuple(s for s in SUITES if s not in ("postgres", "duck", "pg-regress", "bench"))
REFERENCE_SUITES = ("postgres", "duck")


def parse_args(argv):
    ap = argparse.ArgumentParser(prog="scripts/ci/test.py",
                                 description="Runs SereneDB's test suites as one queue of units.")
    ap.add_argument("--build-dir", type=Path,
                    help="the build to test (not needed for the postgres suite or with --server)")
    ap.add_argument("--config", choices=sorted(CONFIGS),
                    help="config name for timings and results (default: from the build)")
    ap.add_argument("--suite", action="append", choices=SUITES,
                    help="suite to run (repeatable; default: every suite the build supports but "
                         "postgres, which runs the PostgreSQL-compatible tests against PostgreSQL, duck, "
                         "which runs the DuckDB-compatible tests on DuckDB's library, and pg-regress, "
                         "PostgreSQL's own regression tests)")
    ap.add_argument("--server", metavar="HOST:PORT",
                    help="run the sqllogic or postgres units against this running server instead "
                         "of starting servers")
    ap.add_argument("--server-ssl-port", type=int, default=None,
                    help="the --server's port for encrypted connections")
    ap.add_argument("--override", action="store_true",
                    help="rewrite the sqllogic test files with the results the server gives, on "
                         "one wire engine, and record the generated tests' values")
    ap.add_argument("--test", action="append", default=[],
                    help="only units whose id matches this glob (repeatable)")
    ap.add_argument("--exclude", action="append", default=[],
                    help="drop units whose id matches this glob (repeatable)")
    ap.add_argument("--fast", action="store_true", help="skip .test_slow files")
    ap.add_argument("--corpus", action="store_true",
                    help="also run the sqlite corpus (tests/sqllogic/any/pg/sqlite), "
                         "checking the submodule out when it is not")
    ap.add_argument("--pg-regress", action="store_true",
                    help="also run PostgreSQL's regression tests (tests/pg_regress): against serened, and "
                         "against PostgreSQL when the run has the postgres suite; --suite postgres "
                         "--pg-regress runs only the latter")
    ap.add_argument("--biglake", action="store_true",
                    help="run the iceberg tests against Google BigLake (needs BIGLAKE_* env)")
    ap.add_argument("--long-tests", action="store_true",
                    help="also run the gtests too long for a PR run (SDB_LONG_TESTS)")
    ap.add_argument("--fuzz-seconds", type=float, default=300.0,
                    help="time budget of each sqlsmith and cancellation unit")
    ap.add_argument("--stress-profile", default="smoke", help="tests/drivers/stress profile")
    ap.add_argument("--jobs", type=int, default=0, help="CPU slots (default: all CPUs)")
    ap.add_argument("--mem", type=float, default=0, help="memory budget in GB (default: 75%% of RAM)")
    ap.add_argument("--servers", type=int, default=0, help="shared serened count for sqllogic")
    ap.add_argument("--shard", default="1/1", help="run shard I of N (1-based), like 2/5")
    ap.add_argument("--out", type=Path, default=None, help="output directory (default: out/test)")
    ap.add_argument("--timing", default="", help="timing snapshot (JSON) for ordering and timeouts")
    ap.add_argument("--budget", type=float, default=0,
                    help="seconds the run may take: no unit starts later, the units still running "
                         "then are stopped with their stacks, and the ones not started fail")
    ap.add_argument("--relabel", type=float, default=600.0,
                    help="seconds to spend rerunning failed units to label them flaky")
    ap.add_argument("--changed", default="",
                    help="base ref: units whose test files changed since its merge-base")
    ap.add_argument("--repeat", type=int, default=0,
                    help="run the --changed units this many more times; a failure is flaky")
    ap.add_argument("--repeat-budget", type=float, default=900.0,
                    help="seconds the --repeat rounds may take")
    ap.add_argument("--only-changed", action="store_true",
                    help="run only the --changed units")
    ap.add_argument("--postgres", choices=("all", "changed"),
                    help="also run the postgres suite: all of it, or only its --changed tests")
    ap.add_argument("--duck", choices=("all", "changed"),
                    help="also run the duck suite: all of it, or only its --changed tests")
    ap.add_argument("--expect-fail", action="store_true",
                    help="every unit must fail (a fix's tests against the build without it)")
    ap.add_argument("--attribute", action="store_true",
                    help="coverage builds: every unit gets its own server and profile, and the "
                         "functions it runs are recorded for test selection")
    ap.add_argument("--selection-report", type=Path, default=None,
                    help="write which units the store's selection map picks for the --changed "
                         "diff (report only: the run still runs every unit)")
    ap.add_argument("--selection-spans", type=Path, default=None,
                    help="the changed files' function spans, from a coverage report "
                         "(scripts/coverage/diff.py writes spans.json)")
    ap.add_argument("--list", action="store_true",
                    help="print the units and exit, and the digest of the plan to stderr")
    ap.add_argument("--plan", default="",
                    help="the digest --list printed for this run: a shard that plans other units "
                         "fails instead of running them")
    ap.add_argument("--keep", action="store_true", help="keep the directories of passed units")
    ap.add_argument("--verbose", action="store_true", help="log every unit")
    bench_args = ap.add_argument_group("benchmarks (--suite bench, tests/bench/README.md)")
    bench_args.add_argument("--bench-baseline", metavar="BUILD",
                            help="the build to compare with: a build directory or a CI bundle; without it the "
                                 "benchmarks measure --build-dir alone")
    bench_args.add_argument("--bench-base-rev", default="",
                            help="commit whose tests/bench files the baseline runs (default: the merge base "
                                 "with origin/main)")
    bench_args.add_argument("--bench-scale", action="append", default=[], metavar="SCALE|NAME=SCALE",
                            help="dataset size of every benchmark or of one (repeatable; default: each "
                                 "benchmark's ci scale)")
    bench_args.add_argument("--bench-pairs", type=int, default=5,
                            help="rounds every case runs on each side before the changes are confirmed")
    bench_args.add_argument("--bench-max-pairs", type=int, default=30,
                            help="rounds a case that looks changed runs at most")
    bench_args.add_argument("--bench-budget", type=float, default=900.0,
                            help="seconds each benchmark may spend confirming changes")
    bench_args.add_argument("--bench-loads", type=int, default=3,
                            help="loads of both sides that vote on a slower or faster verdict: it stands when most "
                                 "of them repeat it, and each fresh load measures only the cases still open "
                                 "(1 keeps the first load's)")
    bench_args.add_argument("--bench-pin", action=argparse.BooleanOptionalAction, default=True,
                            help="run serened and the benchmark tools on the CPUs of one L3 cache and the client "
                                 "on a core of its own, the same CPUs for both sides")
    bench_args.add_argument("--bench-tune", action=argparse.BooleanOptionalAction, default=None,
                            help="switch the machine to the performance governor without boost, keep its CPUs "
                                 "out of idle states deeper than C1 and lower kernel.perf_event_paranoid to 2, so "
                                 "perf can count and profile the servers, while a benchmark runs, through a "
                                 "privileged container, and restore them afterwards (default: in CI; it changes "
                                 "the whole machine)")
    bench_args.add_argument("--bench-profile", nargs="?", const="cases", choices=("cases", "slower"),
                            help="record perf profiles: of every case the run measures (pick them with "
                                 "--test), or only of the slower ones")
    bench_args.add_argument("--bench-profile-seconds", type=float, default=10.0,
                            help="seconds each side repeats a case under perf record")
    bench_args.add_argument("--bench-sequential", action="store_true",
                            help="load and measure the sides one after the other, when the disk holds one "
                                 "copy of the data only")
    bench_args.add_argument("--bench-reuse", action="store_true",
                            help="keep each side's loaded data and reuse it while its binary, scale and "
                                 "SQL stay the same")
    bench_args.add_argument("--bench-data", default="",
                            help="dataset cache (default: $SDB_BENCH_DATA, /mnt/data/bench when writable, "
                                 "else ~/.cache/serenedb-bench)")
    bench_args.add_argument("--bench-work", default="",
                            help="where the servers keep their data (default: the unit's directory)")
    bench_args.add_argument("--bench-quiet", type=float, default=None,
                            help="seconds to wait for other load on the box to stop; once a wait runs out, the "
                                 "rest of the run does not wait (default: 600 in CI, 0 elsewhere)")
    bench_args.add_argument("--bench-drop-caches", action=argparse.BooleanOptionalAction, default=None,
                            help="drop the machine's page cache before each side's setup, and again with memory "
                                 "compacted before the servers restart, so the copies of their code get huge "
                                 "pages, through a privileged container when not root (default: in CI; elsewhere "
                                 "only the benchmark's inputs are evicted, sparing the other users of the machine)")
    bench_args.add_argument("--bench-arg", action="append", default=[], metavar="FLAG",
                            help="serened flag for both sides (repeatable)")
    bench_args.add_argument("--bench-base-arg", action="append", default=[], metavar="FLAG",
                            help="serened flag for the baseline only (repeatable)")
    bench_args.add_argument("--bench-head-arg", action="append", default=[], metavar="FLAG",
                            help="serened flag for --build-dir only (repeatable)")
    return ap.parse_args(argv)


def build_units(ctx, args, suites, skips):
    units = []
    if "sqllogic" in suites or "internet" in suites:
        units += [u for u in sqllogic.sqllogic_units(ctx, args, skips) if u.suite in suites]
    if ("recovery" in suites or "internet" in suites) and ctx.build.fault_injection:
        units += [u for u in sqllogic.recovery_units(ctx, args, skips) if u.suite in suites]
    if "cancellation" in suites:
        units += fuzz.cancellation_units(ctx, args, skips)
    if "postgres" in suites:
        units += sqllogic.postgres_units(ctx, args, skips)
    if "postgres" in suites and args.pg_regress:
        units += pg_regress.postgres_units(ctx, args, skips)
    if "duck" in suites:
        units += sqllogic.duck_units(ctx, args, skips)
    if "pg-regress" in suites:
        units += pg_regress.pg_regress_units(ctx, args, skips)
    if "gtest" in suites:
        units += gtest.gtest_units(ctx, args, skips)
    if "iresearch" in suites:
        units += gtest.iresearch_units(ctx, args, skips)
    if "drivers" in suites:
        units += drivers.driver_units(ctx, args, skips)
    if "re2" in suites:
        units += gtest.re2_units(ctx, args, skips)
    if "croaring" in suites:
        units += gtest.croaring_units(ctx, args, skips)
    if "sqlsmith" in suites:
        units += fuzz.sqlsmith_units(ctx, args, skips)
    if "stress" in suites:
        units += fuzz.stress_units(ctx, args, skips)
        units += fuzz.stress_harness_units(ctx, args, skips)
    if "iresearch-load" in suites:
        units += fuzz.iresearch_load_units(ctx, args, skips)
    if "bench" in suites:
        units += bench.bench_units(ctx, args, skips)
    if args.test:
        units = [u for u in units if any(fnmatch.fnmatchcase(u.id, p) for p in args.test)
                 or any(fnmatch.fnmatchcase(m, p) for m in u.members for p in args.test)]
        ctx.skips = [s for s in ctx.skips if any(fnmatch.fnmatchcase(s[0], p) for p in args.test)]
    if args.exclude:
        units = [u for u in units if not any(fnmatch.fnmatchcase(u.id, p) for p in args.exclude)]
        ctx.skips = [s for s in ctx.skips if not any(fnmatch.fnmatchcase(s[0], p) for p in args.exclude)]
    return units


def _git(repo, *args, check=True):
    return subprocess.run(["git", "-C", str(repo), *args], capture_output=True, text=True,
                          check=check)


def changed_files(base):
    merge_base = _git(ROOT, "merge-base", base, "HEAD").stdout.strip()
    names = _git(ROOT, "diff", "--name-only", "--diff-filter=AMR", merge_base,
                 "HEAD").stdout.splitlines()
    raw = _git(ROOT, "diff", "--raw", "--no-abbrev", merge_base, "HEAD", "--", "third_party")
    for line in raw.stdout.splitlines():
        meta, _, path = line.partition("\t")
        fields = meta.split()
        if len(fields) < 4 or fields[0] != ":160000" or fields[1] != "160000":
            continue
        old, new = fields[2], fields[3]
        sub = ROOT / path
        if _git(sub, "cat-file", "-e", f"{old}^{{commit}}", check=False).returncode != 0:
            _git(sub, "fetch", "-q", "--no-tags", "--depth=1", "origin", old, check=False)
        diff = _git(sub, "diff", "--name-only", "--diff-filter=AMR", old, new, check=False)
        if diff.returncode != 0:
            print(f"cannot diff {path} {old[:12]}..{new[:12]}; its changed tests are not picked",
                  file=sys.stderr)
            continue
        names += [f"{path}/{n}" for n in diff.stdout.splitlines()]
    return names


class ChangedTests:
    def __init__(self, names, compiled):
        self.ids = defaultdict(set)
        self.globs = defaultdict(set)
        self.scripts = {}
        self.generated = {}
        self.gtest_cases = defaultdict(set)
        for name in names:
            self._add(name, compiled)

    def _add(self, name, compiled):
        parts = name.split("/")
        if name.startswith("tests/sqllogic/generators/") and name.endswith((".py", ".recorded")):
            rel = name[len("tests/sqllogic/generators/"):].rsplit(".", 1)[0]
            self.generated[os.path.realpath(ROOT / "tests" / "sqllogic" / rel)] = name
        elif name.startswith("tests/sqllogic/"):
            self.scripts[os.path.realpath(ROOT / name)] = name
        elif name.startswith("tests/drivers/"):
            uids = DRIVER_DIRS.get(parts[2])
            if uids is None:
                stem = parts[3].rsplit(".", 1)[0] if len(parts) == 4 else ""
                uids = (f"drivers:{parts[2]}",
                        f"drivers:{parts[2]}:{stem if stem.startswith('test_') else '*'}")
            for uid in uids:
                (self.globs if "*" in uid else self.ids)[uid].add(name)
        if compiled and name.startswith("third_party/croaring/tests/") and name.endswith((".c", ".cpp")):
            self.ids[f"croaring:{parts[-1].rsplit('.', 1)[0]}"].add(name)
            return
        if not compiled or not name.endswith(CPP_SOURCES):
            return
        if name.startswith(("tests/", "third_party/re2/re2/testing/")):
            for case in _GTEST_CASE.findall((ROOT / name).read_text(errors="replace")):
                self.gtest_cases[case].add(name)

    def sources(self, uid):
        found = set(self.ids.get(uid.partition("#")[0], ()))
        for glob, names in self.globs.items():
            if fnmatch.fnmatchcase(uid, glob):
                found |= names
        kind, _, rest = uid.partition(":")
        if kind == "gtest":
            heads, _, tail = rest.partition(":")[2].partition(".")
            test = tail.split("/", 1)[0]
            for suite in heads.split("/"):
                found |= self.gtest_cases.get((suite, test), set())
        elif uid.startswith(SCRIPT_TESTS):
            base = ROOT / "tests" / "sqllogic"
            rel = uid.split(":", 2)[-1].split("#", 1)[0]
            source = _GENERATED.match(rel)
            for path in (self.scripts.get(os.path.realpath(base / rel)),
                         source and self.generated.get(os.path.realpath(base / source.group(1)))):
                if path:
                    found.add(path)
        return found


def generated_sources(units):
    base = ROOT / "tests" / "sqllogic"
    return {os.path.realpath(base / source.group(1)) for u in units if u.suite in ("sqllogic", "postgres")
            and (source := _GENERATED.match(u.id.split(":", 2)[-1].split("#", 1)[0]))}


def changed_units(units, changed):
    picked = []
    tests = set()
    claimed = set()
    for u in units:
        members = set()
        for uid in (*u.members, u.id):
            sources = changed.sources(uid)
            if sources:
                members.add(uid)
                claimed |= sources
        if members:
            picked.append(u)
            tests |= members - {u.id} or {u.id}
    return picked, tests, claimed


def write_selection(args, units, changed, claimed, out):
    work = out / "selection"
    work.mkdir(parents=True, exist_ok=True)
    local = work / "map.parquet"
    if not store.reachable() or not store.get(f"selection/dev-{platform.machine()}.parquet", local):
        result = {"mode": "no map"}
    else:
        result = selection.report(units, args.changed, changed_files(args.changed), changed, claimed,
                                  local, json.loads(args.selection_spans.read_text()), work,
                                  pr=os.environ.get("SDB_PR", ""))
    args.selection_report.write_text(json.dumps(result, indent=1))


def changed_only(args):
    return {s for s in REFERENCE_SUITES if getattr(args, s) == "changed"}


def keep_changed(units, changed, suites):
    picked = {u.id for u in changed}
    return [u for u in units if u.suite not in suites or u.id in picked
            or u.id.startswith(pg_regress.POSTGRES_UNITS)]


def changed_skips(skips, changed, only_changed, suites):
    pseudo = [Unit(uid, uid.split(":")[0], None) for uid, _ in skips]
    picked = changed_units(pseudo, changed)[0] if changed else []
    kept = {u.id for u in (picked if only_changed else keep_changed(pseudo, picked, suites))}
    return [s for s in skips if s[0] in kept]


def shard(units, index, count, startup=lambda fixture: 0.0):
    if count == 1:
        return units
    loads = [0.0] * count
    started = [set() for _ in range(count)]
    picked = []
    for u in sorted(units, key=lambda u: (-u.cost * u.cpus, u.id)):
        fixtures = {*u.fixtures, *u.shared}
        k = min(range(count),
                key=lambda i: (loads[i] + sum(startup(f) for f in fixtures - started[i]), i))
        loads[k] += u.cost * u.cpus
        started[k] |= fixtures
        if k == index:
            picked.append(u)
    return picked


def _alive(pid):
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    return True


def dead_local_owners(owners, host, alive=_alive):
    prefix = f"local-{host}-"
    dead = set()
    for owner in owners:
        pid = owner.removeprefix(prefix)
        if pid != owner and pid.isdigit() and not alive(int(pid)):
            dead.add(owner)
    return sorted(dead)


def reap_dead_local_owners():
    if not shutil.which("docker"):
        return
    owners = []
    for listing in (["ps", "-a"], ["network", "ls"], ["volume", "ls"]):
        out = subprocess.run(["docker", *listing, "--filter", "label=serenedb.owner",
                              "--format", '{{.Label "serenedb.owner"}}'],
                             capture_output=True, text=True, check=False)
        if out.returncode == 0:
            owners += out.stdout.split()
    for owner in dead_local_owners(owners, socket.gethostname()):
        subprocess.run([str(ROOT / "scripts" / "ci" / "reap_owned_docker.sh"), owner], check=False)


def run_suites(args):
    suites = args.suite or list(DEFAULT_SUITES)
    for suite in REFERENCE_SUITES:
        if getattr(args, suite) and suite not in suites:
            suites = [*suites, suite]
    if args.pg_regress and "pg-regress" not in suites and suites != ["postgres"]:
        suites = [*suites, "pg-regress"]
    return suites


def main(argv):
    args = parse_args(argv)
    budget_end = time.monotonic() + args.budget if args.budget else math.inf
    suites = run_suites(args)
    if args.server and {"sqllogic", "postgres"} <= set(suites):
        raise SystemExit("--server serves either the sqllogic or the postgres suite, not both")
    if args.override and len({"sqllogic", *REFERENCE_SUITES} & set(suites)) > 1:
        raise SystemExit("--override records one of the sqllogic, postgres and duck suites")
    if args.server and "recovery" in suites:
        raise SystemExit("recovery units restart their own servers: run them without --server")
    if args.server and "pg-regress" in suites:
        raise SystemExit("pg-regress units start a server per file: run them without --server, or "
                         "tests/pg_regress/regress.py against your server")
    if "bench" not in suites and any(getattr(args, a) for a in ("bench_baseline", "bench_profile", "bench_reuse")):
        raise SystemExit("the --bench-* options apply to --suite bench")
    needs_build = [s for s in suites if s not in REFERENCE_SUITES and not (s == "sqllogic" and args.server)]
    if args.build_dir:
        build_dir = args.build_dir if args.build_dir.is_absolute() else ROOT / args.build_dir
        build = Build.load(ROOT, build_dir.resolve())
    elif needs_build:
        raise SystemExit(f"--build-dir is needed for {', '.join(needs_build)}")
    else:
        build = Build.absent(ROOT)
    config = CONFIGS[args.config or (build.config_name() if build.dir else "perf")]
    if os.environ.get("SLT_TEST_DIR_SHARED"):
        os.umask(0)
    index, count = (int(x) for x in args.shard.split("/"))
    out = args.out or ROOT / "out" / "test"
    out = out if out.is_absolute() else ROOT / out
    if out.exists() and not args.list:
        shutil.rmtree(out)
    out.mkdir(parents=True, exist_ok=True)
    (out / "profiles").mkdir(exist_ok=True)
    jobs = args.jobs or cpu_count()
    base_env = dict(os.environ)
    base_env["RESOURCES"] = str(ROOT / "resources")
    base_env["TEST_RESOURCES"] = str(ROOT / "tests" / "resources")
    if args.long_tests:
        base_env["SDB_LONG_TESTS"] = "1"
    base_env["WORKSPACE"] = str(ROOT)
    base_env["SDB_SLOWDOWN"] = f"{config.slowdown:g}"
    if build.dir:
        base_env["BUILD_DIR"] = os.path.relpath(build.dir, ROOT)
        base_env["SERENED"] = str(build.bin("serened"))
        base_env["SDB_DRV_SERENED_BIN"] = str(build.bin("serened"))
        base_env["SDB_DRV_SERENEDB_BIN"] = str(build.bin("serenedb"))
        base_env["SDB_FAULT_INJECTION"] = "1" if build.fault_injection else "0"
    base_env.setdefault("SDB_DOCKER_OWNER", f"local-{socket.gethostname()}-{os.getpid()}")
    os.environ["SDB_DOCKER_OWNER"] = base_env["SDB_DOCKER_OWNER"]
    if args.attribute and not build.coverage:
        raise SystemExit("--attribute needs a coverage build (SDB_COVERAGE=On)")
    if not args.list:
        reap_dead_local_owners()
    base_env.update(build.coverage_env(out / "profiles"))
    os.environ.update(build.coverage_env(out / "profiles"))
    ctx = Context(root=ROOT, build=build, config=config, out_dir=out,
                  timing=Timing.load(args.timing), jobs=jobs,
                  mem_gb=args.mem or memory_gb() * 0.75, verbose=args.verbose or args.keep,
                  base_env=base_env, attribute=args.attribute, budget_end=budget_end)
    skips = load_skips(ROOT, config.name)
    units = build_units(ctx, args, suites, skips)
    if (args.expect_fail or changed_only(args)) and not args.changed:
        raise SystemExit("--expect-fail, --postgres changed and --duck changed need --changed")
    diff = ChangedTests(changed_files(args.changed), not args.expect_fail) if args.changed else None
    changed, changed_tests, claimed = changed_units(units, diff) if diff else ([], set(), set())
    if args.expect_fail and not changed:
        raise SystemExit("the diff changes no test that can fail on the merge base: the bugfix check "
                         "runs the changed sqllogic, recovery and driver tests, while gtest, re2 "
                         "and CRoaring tests are compiled into its binaries")
    if args.only_changed:
        units = changed
    elif changed_only(args):
        units = keep_changed(units, changed, changed_only(args))
    if args.only_changed or changed_only(args):
        ctx.skips = changed_skips(ctx.skips, diff, args.only_changed, changed_only(args))
    if args.selection_report:
        if not args.changed or not args.selection_spans:
            raise SystemExit("--selection-report needs --changed and --selection-spans")
        write_selection(args, units, changed, claimed, out)
    plan = hashlib.sha256("".join(sorted(f"{u.id}\t{u.cost!r}\n" for u in units)).encode()).hexdigest()
    if args.plan and args.plan != plan:
        raise SystemExit(f"this shard planned other units than the build job (plan {plan[:12]}, "
                         f"not {args.plan[:12]}): the shards would run some units twice and others "
                         "never")
    units = shard(units, index - 1, count, ctx.fixture_startup)
    changed_ids = {u.id for u in changed}
    changed = [u for u in units if u.id in changed_ids]
    if args.list:
        for u in sorted(units, key=lambda u: (-u.cost, u.id)):
            print(f"{u.cost:8.1f}s {u.timeout:7.0f}s {u.cpus} {u.id}")
        print(f"{len(units)} units, {sum(u.cost for u in units):.0f}s expected", file=sys.stderr)
        print(f"plan {plan}", file=sys.stderr)
        return 0
    factories = {}
    factories.update(sqllogic.fixture_factories(ctx, args))
    factories.update(drivers.fixture_factories(ctx, args))
    factories.update(fuzz.fixture_factories(ctx, args))
    sched = Scheduler(ctx, units, factories)
    install_signal_handlers(sched)
    started = time.time()
    print(f"{config.name}: {len(units)} units on {jobs} CPUs (shard {index}/{count}), "
          f"output in {out}", flush=True)
    try:
        sched.run_pass(sched.units)
        if not args.expect_fail and not args.override:
            sched.relabel(args.relabel)
            if args.repeat and changed:
                sched.repeat(changed, args.repeat, args.repeat_budget)
    finally:
        sched.stop_fixtures()
    if "bench" in suites:
        bench.finish(ctx)
    if args.override:
        sqllogic.generated_tests(ctx, "record", only=generated_sources(units),
                                 engine="postgres" if "postgres" in suites else "serenedb")
    if args.expect_fail:
        sched.invert(changed_tests)
    results = sched.results
    meta = {
        "config": config.name, "arch": platform.machine(), "shard": args.shard,
        "started": started, "duration": time.time() - started,
        "sha": os.environ.get("SDB_SHA", ""), "pr": os.environ.get("SDB_PR", ""),
        "branch": os.environ.get("SDB_BRANCH", ""), "run": os.environ.get("SDB_RUN_ID", ""),
        "attribute": args.attribute, "plan": plan,
        "check": os.environ.get("SDB_CHECK", ""), "interrupted": sched.interrupted,
    }
    shard_skips = ctx.skips if index == 1 else []
    report.write(out, meta, results, shard_skips)
    pg_regress.summarize(ctx)
    if args.attribute and (attribution.directory(ctx) / "index.jsonl").is_file():
        store.attribution_parquet(attribution.directory(ctx), out / "attribution.parquet")
    print(report.summary(meta, results, shard_skips))
    if sched.interrupted:
        return INTERRUPTED_EXIT
    return 1 if report.failed(results) else 0
