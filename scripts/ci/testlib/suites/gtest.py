import fnmatch
import heapq
import math
import re
import subprocess
import tempfile

import services

from ..scheduler import CRASHED, FAILED, PASSED, SKIPPED, STUCK, Outcome, Unit
from . import BELOW_RESOLUTION, plan, skipped

_RESULT = re.compile(r"^\[\s*(OK|FAILED|SKIPPED)\s*\] (\S+?)(?:, where .*)? \((\d+) ms\)\s*$")
_RUN = re.compile(r"^\[ RUN\s*\] (\S+)\s*$")
BATCH_SECONDS = 20.0
BATCH_MAX = 400


def list_tests(command, extra_args, env):
    res = subprocess.run([*command, "--gtest_list_tests", *extra_args], capture_output=True,
                         text=True, timeout=300, env=env)
    if res.returncode != 0:
        raise SystemExit(f"{' '.join(command)} --gtest_list_tests exited with {res.returncode}: "
                         f"{res.stderr.strip()[-2000:]}")
    tests = []
    suite = None
    for line in res.stdout.splitlines():
        if not line.strip() or line.startswith("Running main()"):
            continue
        if not line.startswith(" "):
            suite = line.split("#")[0].strip()
            if not suite.endswith("."):
                suite = None
            continue
        if suite:
            name = suite + line.split("#")[0].strip()
            if "DISABLED_" not in name:
                tests.append(name)
    return tests


def parse_log(text):
    started = []
    results = {}
    for line in text.splitlines():
        m = _RUN.match(line)
        if m:
            started.append(m.group(1))
            continue
        m = _RESULT.match(line)
        if m:
            status = {"OK": PASSED, "FAILED": FAILED, "SKIPPED": SKIPPED}[m.group(1)]
            results[m.group(2)] = (status, max(int(m.group(3)) / 1000.0, BELOW_RESOLUTION))
    unfinished = [t for t in started if t not in results]
    return results, unfinished


def _halt_on_reports(r):
    return {key: f"{r.env[key]}:halt_on_error=1" for key in ("TSAN_OPTIONS", "UBSAN_OPTIONS")
            if r.env.get(key)}


def _failure_text(text, test):
    lines = text.splitlines()
    out = []
    capture = False
    for line in lines:
        if line.startswith("[ RUN      ] " + test):
            capture = True
            continue
        if capture:
            if line.startswith("[  FAILED  ] " + test) or line.startswith("[       OK ]"):
                break
            if line.strip():
                out.append(line.strip())
    return " | ".join(out[:3])[:300]


def parallelism(name):
    if name.startswith("Seeds/PgCopyInStreamRound."):
        return 4
    if name.startswith("Croaring_threads_unit."):
        return 2
    return 1


def batches(tests, target):
    short = []
    for case in tests:
        if case[1] >= target or parallelism(case[0]) > 1:
            yield [case]
        else:
            short.append(case)
    if not short:
        return
    count = max(math.ceil(sum(cost for _, cost, _ in short) / target),
                math.ceil(len(short) / BATCH_MAX))
    queue = [(0.0, i, []) for i in range(count)]
    for case in sorted(short, key=lambda x: -x[1]):
        cost, i, batch = heapq.heappop(queue)
        batch.append(case)
        cost += case[1]
        if len(batch) == BATCH_MAX or cost >= target:
            yield batch
            if not queue:
                queue.append((0.0, i, []))
        else:
            heapq.heappush(queue, (cost, i, batch))
    for _, _, batch in queue:
        if batch:
            yield batch


class GtestBinary:
    def __init__(self, ctx, label, command, extra_args=(), env=None, fixtures=()):
        self.ctx = ctx
        self.label = label
        self.command = [str(ctx.build.bin("serenedb")), command]
        self.extra_args = list(extra_args)
        self.env = dict(env or {})
        self.fixtures = fixtures

    def units(self, skips, args=None):
        env = dict(self.ctx.base_env)
        env.update(self.env)
        with tempfile.TemporaryDirectory() as tmp:
            tests = list_tests(self.command, [*self.extra_args, *self.list_args(tmp)], env)
        include = args.test if args else ()
        exclude = args.exclude if args else ()
        planned = []
        for t in tests:
            uid = f"gtest:{self.label}:{t}"
            if include and not any(fnmatch.fnmatchcase(uid, p) or ":batch:" in p for p in include):
                continue
            if exclude and any(fnmatch.fnmatchcase(uid, p) for p in exclude):
                continue
            skip = skipped(skips, uid)
            if skip:
                self.ctx.skips.append((uid, skip))
                continue
            cost, timeout = plan(self.ctx, uid, 0.4)
            planned.append((t, cost, timeout))
        units = []
        for batch in batches(planned, BATCH_SECONDS * self.ctx.config.slowdown):
            members = tuple(t for t, _, _ in batch)
            uid = f"gtest:{self.label}:batch:{members[0]}+{len(members) - 1}"
            batch_cost = sum(cost for _, cost, _ in batch)
            timeout = max(self.ctx.timeout_floor, 5 * batch_cost + 30 * self.ctx.config.slowdown,
                          batch_cost + max(t for _, _, t in batch))
            units.append(Unit(uid, "gtest", self._run(members), cpus=parallelism(members[0]), mem_gb=1.0,
                              fixtures=self.fixtures, cost=batch_cost, timeout=timeout,
                              members=tuple(f"gtest:{self.label}:{m}" for m in members)))
        return units

    def list_args(self, tmp):
        return []

    def run_args(self, r):
        return []

    def _run(self, members):
        def run(r):
            remaining = list(members)
            outcome_members = {}
            failures = []
            crash = None
            exit_failure = None
            round_no = 0
            while remaining:
                round_no += 1
                log = r.dir / f"log.{round_no}.txt"
                argv = [*self.command, "--gtest_filter=" + ":".join(remaining),
                        *self.extra_args, *self.run_args(r)]
                res = r.exec(argv, env={**self.env, **_halt_on_reports(r)}, log=log)
                text = log.read_text(errors="replace") if log.exists() else ""
                results, unfinished = parse_log(text)
                for t, (status, seconds) in results.items():
                    detail = _failure_text(text, t) if status == FAILED else ""
                    outcome_members[f"gtest:{self.label}:{t}"] = (status, seconds, detail)
                    if status == FAILED:
                        failures.append(t)
                if res.stuck:
                    stuck = unfinished[-1] if unfinished else "?"
                    ran = max(0.0, res.duration - sum(seconds for _, seconds in results.values()))
                    outcome_members[f"gtest:{self.label}:{stuck}"] = (STUCK, ran,
                                                                     "no result; stacks saved")
                    for t in remaining:
                        key = f"gtest:{self.label}:{t}"
                        outcome_members.setdefault(key, (SKIPPED, 0.0, "not run: batch timed out"))
                    return Outcome(STUCK, f"{stuck} did not finish; stacks saved",
                                   signature="stuck", members=outcome_members)
                out = r.outcome(res, log=log)
                done = set(results)
                if out.status == PASSED or (out.status == FAILED and not unfinished
                                            and not out.signature):
                    if out.status == FAILED and results and all(
                            status != FAILED for status, _ in results.values()):
                        exit_failure = f"exited {res.returncode} with every test passing"
                    remaining = [t for t in remaining if t not in done]
                    if not remaining:
                        break
                    if not results:
                        crash = crash or f"exit {res.returncode} before running any test"
                        for t in remaining:
                            outcome_members[f"gtest:{self.label}:{t}"] = (FAILED, 0.0, crash)
                        break
                    continue
                victim = unfinished[-1] if unfinished else None
                crash = out.signature or out.detail
                if victim:
                    outcome_members[f"gtest:{self.label}:{victim}"] = (CRASHED, 0.0, crash)
                    done.add(victim)
                remaining = [t for t in remaining if t not in done]
                if not victim:
                    for t in remaining:
                        outcome_members[f"gtest:{self.label}:{t}"] = (CRASHED, 0.0, crash)
                    break
                for p in list(r.san_dir.iterdir()):
                    p.rename(r.dir / f"{p.name}.round{round_no}")
            bad = [k for k, v in outcome_members.items() if v[0] in (FAILED, CRASHED, STUCK)]
            if crash:
                return Outcome(CRASHED, crash, signature=crash, members=outcome_members)
            if bad:
                return Outcome(FAILED, f"{len(bad)} test(s) failed: {', '.join(bad[:3])}",
                               members=outcome_members)
            if exit_failure:
                return Outcome(FAILED, exit_failure, members=outcome_members)
            return Outcome(PASSED, members=outcome_members)

        return run


def required_binary(ctx):
    path = ctx.build.bin("serenedb")
    if not path.is_file():
        raise SystemExit(f"{path} is missing: build the serenedb target")
    return path


def gtest_units(ctx, args, skips):
    if not ctx.build.gtests:
        return []
    required_binary(ctx)
    return TestEnvBinary(ctx, "serenedb-tests", "test", env={"LANG": "en_US"}).units(skips, args)


def re2_units(ctx, args, skips):
    if not ctx.build.gtests:
        return []
    required_binary(ctx)
    return GtestBinary(ctx, "re2-tests", "re2-test").units(skips, args)


def croaring_units(ctx, args, skips):
    if not ctx.build.croaring_tests:
        return []
    tests = ctx.build.bin("croaring-tests")
    if not tests.is_dir():
        raise SystemExit(f"{tests} is missing, though the build has ENABLE_ROARING_TESTS on: build "
                         "the croaring-tests target")
    units = []
    for binary in sorted(tests.iterdir()):
        uid = f"croaring:{binary.name}"
        skip = skipped(skips, uid)
        if skip:
            ctx.skips.append((uid, skip))
            continue
        cost, timeout = plan(ctx, uid, 5.0)
        units.append(Unit(uid, "croaring", _croaring_run(ctx, binary), fixtures=("svc:resources/croaring",),
                          cost=cost, timeout=timeout))
    return units


def _croaring_run(ctx, binary):
    def run(r):
        return r.outcome(r.exec([str(binary)], cwd=ctx.root / "third_party" / "croaring"))

    return run


def iresearch_units(ctx, args, skips):
    if not ctx.build.gtests:
        return []
    required_binary(ctx)
    return TestEnvBinary(ctx, "iresearch-tests", "iresearch-test", env={"MALLOC_ARENA_MAX": "1"}).units(skips, args)


class TestEnvBinary(GtestBinary):
    def __init__(self, ctx, label, command, env):
        resources = ctx.root / services.TEST_RESOURCES / "iresearch"
        super().__init__(ctx, label, command, [f"--ires_resource_dir={resources}"], env=env,
                         fixtures=("svc:resources/iresearch",))

    def list_args(self, tmp):
        return [f"--ires_output_path={tmp}"]

    def run_args(self, r):
        return [f"--ires_output_path={r.tmp}"]
