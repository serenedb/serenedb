import base64
import collections
import hashlib
import hmac
import io
import json
import random
import re
import shutil
import subprocess
import sys
import urllib.error
from datetime import datetime, timezone
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[3]
AWS = ROOT / "scripts" / "ci" / "aws"
sys.path[:0] = [str(AWS)]

import runners  # noqa: E402

CONFIG = runners.load_config()
MANAGED = {"build"}
BUILD, TEST = {"linux-amd64", "build"}, {"linux-amd64", "test-s3"}
ARM, ARM_TEST = {"linux-arm64", "build"}, {"linux-arm64", "test"}
BOX_BENCH = {"linux-amd64", "build", "lan"}
T0 = 1_800_000_000.0


def box(name, *labels, online=True, busy=False):
    custom = {name, *labels}
    return {"id": abs(hash(name)) % 10**6, "name": f"{name}-1", "online": online, "busy": busy, "custom": frozenset(custom),
            "labels": frozenset(custom | {"self-hosted", "linux", "arm64" if "linux-arm64" in custom else "x64"})}


def boxes(**state):
    found = [box("bulavka", "linux-arm64", "lan"), box("stiralka", "linux-amd64"),
             box("ranetka", "linux-amd64", "lan"), box("sushilka", "linux-amd64", "lan"), box("parilka", "linux-amd64", "lan", online=False)]
    for name, change in state.items():
        next(b for b in found if b["name"] == f"{name}-1").update(change)
    return {b["name"]: b for b in found}


BUSY = {"busy": True}


class FakeCloud:
    def __init__(self, waiting=(), machines=None, vms=(), spot=10**6, on_demand=10**6, no_capacity=False):
        self.waiting = [{"labels": frozenset(labels), "since": since} for labels, since in waiting]
        self.machines, self.alive = dict(machines or boxes()), list(vms)
        self.room, self.no_capacity = {"spot": spot, "on-demand": on_demand}, no_capacity
        self.started, self.terminated, self.forgotten, self.relabelled, self.retired = [], [], [], {}, []
        self.settled, self.looks = False, 0

    def calls_left(self):
        return 5000

    def jobs(self, everywhere):
        return list(self.waiting)

    def runners(self):
        return dict(self.machines)

    def vms(self):
        self.looks += 1
        return list(self.alive)

    def start(self, kind, count, market):
        vcpu = 16 if kind == "test" else 32
        count = min(count, 0 if self.no_capacity and market == "spot" else self.room[market] // vcpu)
        self.room[market] -= count * vcpu
        self.started += [(kind, market)] * count
        return count, not self.no_capacity

    def terminate(self, ids):
        self.terminated += ids

    def retire(self, vm, runner):
        assert runner["name"] == vm["runner"]
        self.retired.append(vm["id"])

    def label(self, machine, labels):
        self.relabelled[machine["name"]] = labels - machine["custom"] or machine["custom"] - labels

    def forget(self, offline, alive, now):
        self.forgotten = [r["name"] for r in offline if r["name"] not in alive]


def vm(kind, name="i-1", since=T0, on_demand=False):
    return runners.Cloud.vm(name, kind, on_demand, since)


def runner_of(machine, online=False, busy=False):
    return {machine["runner"]: {"id": 1, "name": machine["runner"], "online": online, "busy": busy, "custom": frozenset(),
                                "labels": frozenset()}}


def test_jobs_nobody_took_get_a_vm_each_and_the_next_look_starts_no_more():
    cloud = FakeCloud([(TEST, T0)] * 4)
    assert runners.serve(CONFIG, cloud, T0 + 1) == 0
    assert cloud.started == [("test", "spot")] * 4
    machines = [vm("test", f"i-{n}") for n in range(4)]
    again = FakeCloud([(TEST, T0)] * 4, boxes() | {k: v for m in machines for k, v in runner_of(m).items()}, machines)
    assert runners.serve(CONFIG, again, T0 + 5) == 0 and again.started == []


@pytest.mark.parametrize("age, state, waiting, retired", [
    (181, {"online": True}, 0, ["i-0", "i-1"]), (181, {"online": True}, 1, ["i-0"]), (181, {"online": True}, 2, []),
    (180, {"online": True}, 0, []), (3600, {"online": True, "busy": True}, 0, []), (181, {}, 0, [])])
def test_a_vm_no_job_needs_is_retired_after_three_minutes(age, state, waiting, retired):
    machines = [vm("test", f"i-{n}", since=T0 - age) for n in range(2)]
    cloud = FakeCloud([(TEST, T0)] * waiting, boxes() | {k: v for m in machines for k, v in runner_of(m, **state).items()}, machines)
    assert runners.serve(CONFIG, cloud, T0) == 0
    assert cloud.retired == retired and cloud.started == [] and cloud.terminated == []


def test_it_keeps_looking_while_a_vm_waits_for_a_job():
    machine = vm("test", since=T0)
    cloud = FakeCloud([], boxes() | runner_of(machine, online=True), [machine])
    runners.serve(CONFIG, cloud, T0 + 60)
    assert not cloud.settled and cloud.retired == []
    runners.serve(CONFIG, cloud, T0 + 200)
    assert cloud.settled and cloud.retired == ["i-1"]


def test_a_job_whose_vm_took_another_job_gets_a_new_one():
    machines = [vm("test", f"i-{n}") for n in range(3)]
    states = [runner_of(machines[0], online=True, busy=True), runner_of(machines[1]), runner_of(machines[2])]
    cloud = FakeCloud([(TEST, T0)] * 3, boxes() | {k: v for state in states for k, v in state.items()}, machines)
    assert runners.serve(CONFIG, cloud, T0 + 60) == 0
    assert cloud.started == [("test", "spot")]


def test_a_job_that_gets_its_vm_during_the_look_gets_no_second_one():
    machine = vm("test")
    cloud = FakeCloud([(TEST, T0)], boxes() | runner_of(machine, online=True), [machine])

    def then_taken(read):
        def look(*args):
            found = read(*args)
            cloud.waiting, cloud.machines = [], boxes() | runner_of(machine, online=True, busy=True)
            return found
        return look
    cloud.jobs, cloud.runners = then_taken(cloud.jobs), then_taken(cloud.runners)
    assert runners.serve(CONFIG, cloud, T0 + 60) == 0 and cloud.started == []


@pytest.mark.parametrize("labels, kind", [(BUILD, "build-x64"), (ARM, "build-arm64"), (TEST, "test"), (ARM_TEST, "build-arm64")])
def test_a_job_goes_to_spot_first_even_when_every_box_is_idle(labels, kind):
    cloud = FakeCloud([(labels, T0)])
    assert runners.serve(CONFIG, cloud, T0) == 0
    assert cloud.started == [(kind, "spot")] and cloud.relabelled == {}


def test_a_build_gets_a_box_once_spot_is_full_and_an_on_demand_vm_last():
    cloud = FakeCloud([(BUILD, T0 + n) for n in range(11)], spot=64)
    assert runners.serve(CONFIG, cloud, T0 + 60) == 1
    assert cloud.started == [("build-x64", "spot")] * 2 + [("build-x64", "on-demand")] * 5
    assert cloud.relabelled == {"stiralka-1": MANAGED, "ranetka-1": MANAGED, "sushilka-1": MANAGED}


def test_an_arm_build_gets_bulavka_and_never_an_amd64_box():
    cloud = FakeCloud([(ARM, T0)] * 2, spot=0)
    assert runners.serve(CONFIG, cloud, T0 + 60) == 0
    assert cloud.started == [("build-arm64", "on-demand")] and cloud.relabelled == {"bulavka-1": MANAGED}


@pytest.mark.parametrize("labels, kind", [(TEST, "test"), (ARM_TEST, "build-arm64")])
def test_a_test_job_never_gets_a_box(labels, kind):
    cloud = FakeCloud([(labels, T0)] * 6, spot=0)
    assert runners.serve(CONFIG, cloud, T0 + 60) == 1
    assert cloud.started == [(kind, "on-demand")] * 5 and cloud.relabelled == {}


def test_a_box_loses_the_labels_of_test_jobs():
    tests = {"test", "test-s3"}
    cloud = FakeCloud([], {name: machine | {"custom": machine["custom"] | tests} for name, machine in boxes().items()})
    runners.serve(CONFIG, cloud, T0)
    assert cloud.relabelled == {name: tests for name in boxes()}


def test_running_on_demand_vms_count_against_the_limit_but_benchmark_ones_do_not():
    machines = [vm("test", f"i-{n}", on_demand=True) for n in range(4)] + [vm("bench-c6a.metal", "i-9", on_demand=True)]
    busy = {k: v for m in machines for k, v in runner_of(m, online=True, busy=True).items()}
    cloud = FakeCloud([(TEST, T0)] * 3, boxes() | busy, machines, spot=0)
    assert runners.serve(CONFIG, cloud, T0 + 60) == 2
    assert cloud.started == [("test", "on-demand")]


def test_a_lent_box_gives_the_labels_back_once_it_is_busy_or_spot_has_room():
    lent = {"custom": boxes()["ranetka-1"]["custom"] | MANAGED}
    working = FakeCloud([], boxes(ranetka=lent | BUSY))
    assert runners.serve(CONFIG, working, T0) == 0 and working.relabelled == {"ranetka-1": MANAGED}
    room = FakeCloud([(BUILD, T0)], boxes(ranetka=lent, stiralka=BUSY))
    assert runners.serve(CONFIG, room, T0 + 60) == 0
    assert room.relabelled == {"ranetka-1": MANAGED} and room.started == [("build-x64", "spot")]
    full = FakeCloud([(BUILD, T0)], boxes(ranetka=lent, stiralka=BUSY), spot=0)
    assert runners.serve(CONFIG, full, T0 + 60) == 0 and full.relabelled == {} and full.started == []


def test_an_offline_box_loses_the_label_too():
    cloud = FakeCloud([], boxes(parilka={"custom": frozenset({"parilka", "linux-amd64", "lan"} | MANAGED)}))
    runners.serve(CONFIG, cloud, T0)
    assert cloud.relabelled == {"parilka-1": MANAGED}


def test_with_nothing_waiting_it_asks_no_more_than_it_must():
    cloud = FakeCloud([(BUILD, T0)], boxes(stiralka=BUSY), spot=0)
    runners.serve(CONFIG, cloud, T0)
    assert cloud.relabelled == {"ranetka-1": MANAGED} and not cloud.settled
    cloud.waiting = []
    for _ in range(3):
        assert runners.serve(CONFIG, cloud, T0 + 60) == 0
    assert cloud.settled and cloud.looks == 2
    runners.serve(CONFIG, cloud, T0 + 300, everywhere=True)
    assert cloud.looks == 3


def test_a_box_that_left_ci_is_no_trouble():
    machines = boxes()
    del machines["parilka-1"], machines["stiralka-1"]
    cloud = FakeCloud([(BUILD, T0)], machines)
    assert runners.serve(CONFIG, cloud, T0) == 0 and cloud.started == [("build-x64", "spot")]


def test_a_box_benchmark_gets_a_box_and_one_of_an_older_branch_borrows_it():
    cloud = FakeCloud([(BOX_BENCH, T0)])
    assert runners.serve(CONFIG, cloud, T0 + 2) == 0
    assert cloud.relabelled == {"ranetka-1": MANAGED} and cloud.started == []
    direct = FakeCloud([({"linux-amd64", "lan"}, T0), ({"linux-arm64", "lan"}, T0)])
    assert runners.serve(CONFIG, direct, T0 + 2) == 0 and direct.relabelled == {}
    full = FakeCloud([(BOX_BENCH, T0)], boxes(ranetka=BUSY, sushilka=BUSY))
    assert runners.serve(CONFIG, full, T0 + 2) == 1


def test_a_benchmark_vm_is_on_demand_only_when_aws_has_no_spot_and_two_of_a_type_run_at_once():
    job = ({"bench", "c6a.4xlarge"}, T0)
    cloud = FakeCloud([job] * 3)
    assert runners.serve(CONFIG, cloud, T0) == 1 and cloud.started == [("bench-c6a.4xlarge", "spot")] * 2
    over_quota = FakeCloud([job], spot=0)
    assert runners.serve(CONFIG, over_quota, T0) == 1 and over_quota.started == []
    none = FakeCloud([job], no_capacity=True)
    assert runners.serve(CONFIG, none, T0) == 0 and none.started == [("bench-c6a.4xlarge", "on-demand")]
    running = vm("bench-c6a.4xlarge")
    second = FakeCloud([job] * 2, boxes() | runner_of(running, online=True, busy=True), [running])
    assert runners.serve(CONFIG, second, T0) == 1 and len(second.started) == 1


@pytest.mark.parametrize("machine", ["c6a.metal", "c7a.metal-48xl", "c8g.metal-48xl"])
def test_a_bare_metal_benchmark_vm_leaves_spot_to_the_other_jobs(machine):
    cloud = FakeCloud([({"bench", machine}, T0)] * 3 + [(TEST, T0)])
    assert runners.serve(CONFIG, cloud, T0) == 1
    assert sorted(cloud.started) == [(f"bench-{machine}", "on-demand")] * 2 + [("test", "spot")]


@pytest.mark.parametrize("kind, boot", [("test", runners.BOOT), ("bench-c6a.4xlarge", runners.BENCH_BOOT)])
def test_a_vm_that_never_comes_up_is_replaced(kind, boot):
    machine = vm(kind)
    job = [(CONFIG["vms"][kind]["labels"] - {"self-hosted", "linux", "x64"}, T0)]
    booting = FakeCloud(job, boxes() | runner_of(machine), [machine])
    assert runners.serve(CONFIG, booting, T0 + boot) == 0 and booting.started == booting.terminated == []
    broken = FakeCloud(job, boxes() | runner_of(machine), [machine])
    assert runners.serve(CONFIG, broken, T0 + boot + 1) == 0
    assert broken.terminated == ["i-1"] and broken.started == [(kind, "spot")] and broken.forgotten == [machine["runner"]]


def test_a_vm_older_than_any_job_is_terminated():
    machine = vm("test")
    cloud = FakeCloud([], boxes() | runner_of(machine, online=True, busy=True), [machine])
    runners.serve(CONFIG, cloud, T0 + runners.LONGEST_JOB + 1)
    assert cloud.terminated == ["i-1"]


def test_a_machine_is_coming_for_every_waiting_job_whichever_job_a_machine_takes():
    for seed in range(40):
        rng, now = random.Random(seed), T0
        machines, alive, jobs, ends, done, made = boxes(), {}, [], {}, 0, 0
        arrivals = sorted((T0 + rng.uniform(0, 1200), rng.choice([BUILD, TEST, TEST, TEST, ARM])) for _ in range(60))
        while arrivals or jobs or ends:
            while arrivals and arrivals[0][0] <= now:
                since, labels = arrivals.pop(0)
                jobs.append((labels, since))
            for name in [name for name, end in ends.items() if end <= now]:
                del ends[name], alive[name], machines[name]
            for name in rng.sample(sorted(machines), len(machines)):
                machine = machines[name]
                if name in alive and rng.random() < 0.01 and not machine["busy"]:
                    del alive[name], machines[name]
                    continue
                if name in alive and now - alive[name]["since"] >= 50:
                    machine["online"] = True
                fitting = [job for job in jobs if job[0] <= machine["labels"]]
                if machine["online"] and not machine["busy"] and fitting:
                    taken = rng.choice(fitting)
                    jobs.remove(taken)
                    machines[name] = machine | {"busy": True}
                    ends[name] = now + rng.uniform(30, 900)
                    done += 1
            cloud = FakeCloud(jobs, machines, alive.values())
            runners.serve(CONFIG, cloud, now)
            for kind, _ in cloud.started:
                made += 1
                fresh = vm(kind, f"i-{made}", now)
                alive[fresh["runner"]] = fresh
                machines |= {name: state | {"labels": CONFIG["vms"][kind]["labels"]} for name, state in runner_of(fresh).items()}
            coming = collections.Counter(v["kind"] for name, v in alive.items() if not machines[name]["busy"])
            waiting = collections.Counter(runners.kind_of(CONFIG, labels) for labels, _ in jobs)
            assert all(coming[kind] >= count for kind, count in waiting.items()), (seed, now - T0)
            now += 5
        assert done == 60, seed


def test_every_job_the_workflows_send_to_our_machines_has_one():
    asked = set()
    for path in (ROOT / ".github" / "workflows").glob("*.yml"):
        for block in re.findall(r"runs-on:\n((?:\s+- .+\n)+)", path.read_text()):
            labels = re.findall(r"- (.+)", block)
            if labels[0].startswith("bench"):
                asked |= {frozenset(("bench", name)) for name in json.loads((AWS.parent / "bench_machines.json").read_text())["machines"]}
                continue
            for arch in ("linux-amd64", "linux-arm64"):
                kind = "test-s3" if arch == "linux-amd64" else "test"
                found = [arch if "LOCATION }}" in label or "location }}" in label else kind if "'test-s3'" in label else label for label in labels]
                asked.add(frozenset(label for label in found if ":" not in label))
    assert {frozenset(TEST), frozenset(BUILD), frozenset(ARM), frozenset(("linux-amd64", "lan")), frozenset(("linux-arm64", "test"))} <= asked
    for labels in asked:
        assert runners.served(CONFIG, labels), labels
    assert runners.served(CONFIG, frozenset({"self-hosted", *BUILD})) and not runners.served(CONFIG, frozenset({"ubuntu-latest"}))
    assert runners.kind_of(CONFIG, frozenset(BOX_BENCH)) is None


def test_the_kinds_of_vm_come_from_the_config_and_the_benchmark_machines():
    vms = CONFIG["vms"]
    machines = json.loads((AWS.parent / "bench_machines.json").read_text())["machines"]
    assert set(vms) == {"test", "build-x64", "build-arm64"} | {f"bench-{name}" for name in machines}
    assert vms["bench-c7i.24xlarge"]["types"] == ["c7i.24xlarge"] and vms["bench-c7i.24xlarge"]["iops"] == 10000
    assert vms["bench-c8g.4xlarge"]["labels"] >= {"bench", "c8g.4xlarge", "arm64", "self-hosted"}
    for kind, machine in vms.items():
        assert ("randomize_va_space=0" in machine.get("setup", "")) == kind.startswith("build-")
        assert ("noinit_itable" in machine.get("setup", "")) == kind.startswith("bench-")


@pytest.fixture(scope="module")
def key(tmp_path_factory):
    if not shutil.which("openssl"):
        pytest.skip("openssl is missing")
    path = tmp_path_factory.mktemp("key") / "key.pem"
    subprocess.run(["openssl", "genrsa", "-traditional", "-out", path, "2048"], check=True, capture_output=True)
    return path


def test_the_app_signs_its_token_as_openssl_verifies(key, tmp_path):
    token = runners.GitHub("42", key.read_text(), "org").app_token()
    header, claims, signature = token.split(".")
    (tmp_path / "text").write_text(f"{header}.{claims}")
    (tmp_path / "signature").write_bytes(base64.urlsafe_b64decode(signature + "=" * (-len(signature) % 4)))
    subprocess.run(["openssl", "rsa", "-in", key, "-pubout", "-out", tmp_path / "public"], check=True, capture_output=True)
    subprocess.run(["openssl", "dgst", "-sha256", "-verify", tmp_path / "public", "-signature", tmp_path / "signature", tmp_path / "text"],
                   check=True, capture_output=True)
    assert json.loads(base64.urlsafe_b64decode(claims + "=="))["iss"] == "42"


def test_a_key_of_another_format_is_an_error():
    with pytest.raises(ValueError, match="PKCS#1"):
        runners.rsa_numbers("-----BEGIN PRIVATE KEY-----\nAAAA\n-----END PRIVATE KEY-----")


class Answer(io.BytesIO):
    headers = {"X-RateLimit-Remaining": "4321"}

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False


def job(status, labels, created="2026-12-26T10:00:00Z", number=0):
    return {"id": number or abs(hash((status, *labels))), "status": status, "labels": labels, "created_at": created}


class FakeGitHub:
    def __init__(self, failures=()):
        self.calls, self.failures = [], list(failures)

    def urlopen(self, request, timeout):
        path = request.full_url.removeprefix("https://api.github.com/")
        body = json.loads(request.data) if request.data else None
        self.calls.append((request.method, path, body, request.get_header("Authorization")))
        if self.failures:
            raise self.failures.pop(0)
        return Answer(json.dumps(self.answer(path.split("?")[0], path)).encode() if request.method != "DELETE" else b"")

    def answer(self, path, full):
        if path.endswith("/runs"):
            state = "queued" if "status=queued" in full else "in_progress"
            return {"workflow_runs": [{"jobs_url": f"https://api.github.com/{path}/{state}/jobs"}]}
        return {
            "orgs/serenedb/installation": {"id": 7}, "app/installations/7/access_tokens": {"token": "installation"},
            "installation/repositories": {"repositories": [{"full_name": "org/one"}]},
            "repos/org/one/actions/runs/queued/jobs": {"jobs": [
                job("queued", ["linux-amd64", "Build"]), job("in_progress", ["linux-amd64", "build"]), job("queued", ["ubuntu-latest"])]},
            "repos/org/one/actions/runs/in_progress/jobs": {"jobs": [job("queued", ["linux-amd64", "test-s3"])]},
            "orgs/serenedb/actions/runners": {"runners": [
                {"id": n, "name": f"box-{n}", "status": "online" if n else "offline", "busy": bool(n % 2),
                 "labels": [{"name": "X64", "type": "read-only"}, {"name": "build", "type": "custom"}]}
                for n in (range(100) if full.endswith("page=1") else range(100, 103))]},
            "orgs/serenedb/actions/runners/generate-jitconfig": {"encoded_jit_config": "jit"},
            "orgs/serenedb/actions/runners/downloads": [
                {"os": "linux", "architecture": arch, "download_url": f"https://x/{arch}", "sha256_checksum": arch * 2} for arch in ("x64", "arm64")]
            + [{"os": "win", "architecture": "x64", "download_url": "", "sha256_checksum": ""}],
        }.get(path, {})


class FakeEc2:
    def __init__(self, room=100, instances=(), quota="MaxSpotInstanceCountExceeded"):
        self.room, self.instances, self.quota, self.fleets, self.terminated = room, list(instances), quota, [], []

    def create_fleet(self, **ask):
        self.fleets.append(ask)
        count = ask["TargetCapacitySpecification"]["TotalTargetCapacity"]
        if count > self.room:
            return {"Errors": [{"ErrorCode": self.quota}]}
        self.room -= count
        return {"Instances": [{"InstanceIds": [f"i-{len(self.fleets)}{n}" for n in range(count)]}]}

    def get_paginator(self, name):
        assert name == "describe_instances"
        return self

    def paginate(self, Filters):
        assert Filters == [{"Name": "tag-key", "Values": ["ci-vm"]}]
        return [{"Reservations": [{"Instances": self.instances}]}]

    def terminate_instances(self, InstanceIds):
        self.terminated += InstanceIds


class FakeSsm:
    def __init__(self, secrets=None):
        self.put, self.secrets = [], secrets or {}

    def put_parameter(self, **ask):
        self.put.append(ask)

    def get_parameter(self, Name, WithDecryption):
        assert WithDecryption
        return {"Parameter": {"Value": self.secrets[Name]}}


@pytest.fixture
def cloud(monkeypatch):
    monkeypatch.setattr(runners, "rs256", lambda pem, message: b"signature")
    web, ec2, ssm = FakeGitHub(), FakeEc2(), FakeSsm()
    github = runners.GitHub("42", "pem", "serenedb", web.urlopen, sleep=lambda seconds: None)
    made = runners.Cloud(CONFIG, github, ec2, ssm, "ci", ["subnet-a", "subnet-b"])
    made.web = web
    return made


def test_waiting_jobs_come_from_the_queued_runs_and_now_and_then_from_the_running_ones(cloud):
    since = datetime(2026, 12, 26, 10, tzinfo=timezone.utc).timestamp()
    assert cloud.jobs(False) == [{"labels": frozenset(BUILD), "since": since}]
    assert sorted(map(sorted, (found["labels"] for found in cloud.jobs(True)))) == [sorted(BUILD), sorted(TEST)]
    assert sum(path == "app/installations/7/access_tokens" for _, path, _, _ in cloud.web.calls) == 1
    assert cloud.calls_left() == "4321"
    assert {auth for _, path, _, auth in cloud.web.calls if path.startswith("repos/")} == {"Bearer installation"}


def test_a_job_github_told_about_waits_even_while_its_lists_do_not_show_it(cloud, capsys):
    now = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    path = "repos/org/one/actions/runs/7/jobs"
    lists, shown = cloud.web.answer, []
    cloud.web.answer = lambda short, full: {"jobs": list(shown)} if short == path else {"workflow_runs": []} if short.endswith("/runs") else lists(short, full)

    def tell(number=70, created=now):
        cloud.told[number] = {"id": number, "labels": ["linux-amd64", "Test-S3"], "created_at": created, "run": path}
    assert cloud.jobs(False) == []
    tell()
    waits = [{"labels": frozenset(TEST), "since": runners.epoch(now)}]
    assert cloud.jobs(False) == waits
    shown.append(job("queued", ["linux-amd64", "test-s3"], now, 70))
    assert cloud.jobs(False) == waits
    shown[0]["status"] = "in_progress"
    assert cloud.jobs(False) == [] and cloud.told == {}
    tell(71, "2026-12-26T10:00:00Z")
    assert cloud.jobs(False) == [] and cloud.told == {}
    tell(72)
    cloud.github.token()
    cloud.github.repositories()
    answered = cloud.web.urlopen

    def gone(request, timeout):
        if request.full_url.startswith(f"https://api.github.com/{path}"):
            raise urllib.error.HTTPError("u", 404, "x", {}, io.BytesIO(b"no such run"))
        return answered(request, timeout)
    cloud.github.urlopen = gone
    assert cloud.jobs(False) == waits and "no such run" in capsys.readouterr().err


def test_runners_are_read_page_by_page_and_only_their_own_labels_change(cloud):
    found = cloud.runners()
    assert len(found) == 103 and not found["box-0"]["online"] and found["box-1"]["busy"]
    assert found["box-2"]["labels"] == {"x64", "build"} and found["box-2"]["custom"] == {"build"}
    cloud.label(found["box-2"], found["box-2"]["custom"] | {"test"})
    assert cloud.web.calls[-1][:3] == ("PUT", "orgs/serenedb/actions/runners/2/labels", {"labels": ["build", "test"]})


def test_a_vm_is_started_registered_and_told_how_to_run_its_one_job(cloud):
    assert cloud.start("build-x64", 2, "spot") == (2, False)
    fleet = cloud.ec2.fleets[0]
    assert fleet["TargetCapacitySpecification"] == {"TotalTargetCapacity": 2, "DefaultTargetCapacityType": "spot"}
    config = fleet["LaunchTemplateConfigs"][0]
    assert config["LaunchTemplateSpecification"]["LaunchTemplateName"] == "ci-x64"
    assert [(o["InstanceType"], o["SubnetId"], o["Priority"]) for o in config["Overrides"]][:4] == [
        ("m8a.8xlarge", "subnet-a", 0.0), ("m7a.8xlarge", "subnet-a", 1.0), ("m6a.8xlarge", "subnet-a", 2.0), ("m8a.8xlarge", "subnet-b", 0.0)]
    assert config["Overrides"][0]["BlockDeviceMappings"][0]["Ebs"] | {"Encrypted": True} == {
        "VolumeSize": 300, "VolumeType": "gp3", "Iops": 6000, "Throughput": 500, "Encrypted": True, "DeleteOnTermination": True}
    assert fleet["SpotOptions"] == {"AllocationStrategy": "capacity-optimized-prioritized"}
    asked = next(body for _, path, body, _ in cloud.web.calls if path.endswith("generate-jitconfig"))
    assert asked["name"].startswith("aws-build-i-1") and {"self-hosted", "linux", "x64", *BUILD} == set(asked["labels"])
    told = cloud.ssm.put[0]
    assert told["Name"].startswith("/ci/runners/i-1") and told["Tags"] == [{"Key": "InstanceId", "Value": told["Name"].rsplit("/", 1)[-1]}]
    assert json.loads(told["Value"]) == {"jit": "jit", "setup": "sysctl -w kernel.randomize_va_space=0", "pull": "image", "runner": {"url": "https://x/x64", "sha256": "x64x64"}}
    assert json.loads(told["Policies"])[0]["Type"] == "Expiration"
    assert [(v["kind"], v["on_demand"]) for v in cloud.vms()] == [("build-x64", False)] * 2


def test_one_type_of_vm_needs_no_priorities_and_on_demand_has_its_own_strategy(cloud):
    cloud.start("test", 1, "spot")
    cloud.start("test", 1, "on-demand")
    cloud.start("build-arm64", 1, "on-demand")
    spot, single, several = cloud.ec2.fleets
    assert spot["SpotOptions"] == {"AllocationStrategy": "price-capacity-optimized"}
    assert "Priority" not in spot["LaunchTemplateConfigs"][0]["Overrides"][0]
    assert (single["OnDemandOptions"], several["OnDemandOptions"]) == ({"AllocationStrategy": "lowest-price"}, {"AllocationStrategy": "prioritized"})
    assert several["LaunchTemplateConfigs"][0]["LaunchTemplateSpecification"]["LaunchTemplateName"] == "ci-arm64"


def test_a_full_quota_still_gives_the_vms_that_fit_one_by_one(cloud):
    cloud.ec2.room = 2
    assert cloud.start("test", 5, "spot") == (2, True)
    assert [f["TargetCapacitySpecification"]["TotalTargetCapacity"] for f in cloud.ec2.fleets] == [5, 1, 1, 1]
    cloud.ec2.quota = "InsufficientInstanceCapacity"
    assert cloud.start("test", 1, "spot") == (0, False)
    assert cloud.start("test", 0, "spot") == (0, False)


def test_a_kind_of_vm_aws_refuses_does_not_stop_the_others(cloud, capsys):
    def refuse(**ask):
        raise ValueError("no such type")
    cloud.ec2.create_fleet = refuse
    assert cloud.start("bench-c6a.metal", 2, "spot") == (0, False)
    assert "no such type" in capsys.readouterr().err


def test_a_vm_github_does_not_register_is_terminated_and_not_counted(cloud, capsys):
    cloud.github.downloads()
    cloud.web.failures = [urllib.error.HTTPError("u", 422, "no", {}, io.BytesIO(b"bad name"))]
    assert cloud.start("test", 1, "spot") == (0, False)
    assert len(cloud.ec2.terminated) == 1 and cloud.vms() == [] and "HTTP 422" in capsys.readouterr().err


def test_vms_are_the_running_ones_and_the_ones_aws_does_not_list_yet(cloud):
    def instance(name, state, **extra):
        return {"InstanceId": name, "State": {"Name": state}, "LaunchTime": datetime.now(timezone.utc),
                "Tags": [{"Key": "Name", "Value": "x"}, {"Key": "ci-vm", "Value": "test"}], **extra}
    cloud.start("test", 2, "spot")
    first, second = sorted(cloud.recent)
    cloud.ec2.instances = [instance("i-a", "running", InstanceLifecycle="spot"), instance("i-b", "pending"), instance("i-c", "terminated"),
                           instance(first, "terminated")]
    assert {v["id"]: v["on_demand"] for v in cloud.vms()} == {"i-a": False, "i-b": True, second: False}
    assert cloud.vms()[0]["runner"] == "aws-test-i-a"


@pytest.mark.parametrize("answer, terminated", [(None, ["i-1"]), (422, []), (404, []), (500, None)])
def test_a_vm_is_retired_only_when_github_lets_its_runner_go(cloud, capsys, answer, terminated):
    send = cloud.web.urlopen

    def urlopen(request, timeout):
        if request.method == "DELETE" and answer:
            raise urllib.error.HTTPError(request.full_url, answer, "", {}, io.BytesIO(b"Runner is currently running a job and cannot be deleted."))
        return send(request, timeout)
    cloud.github.urlopen = urlopen
    machine = vm("test")
    if terminated is None:
        with pytest.raises(RuntimeError, match="HTTP 500"):
            cloud.retire(machine, {"id": 5})
    else:
        cloud.retire(machine, {"id": 5})
    assert cloud.ec2.terminated == (terminated or [])
    assert ('"kept": "i-1"' in capsys.readouterr().out) == (terminated == [])
    assert answer or cloud.web.calls[-1][:2] == ("DELETE", "orgs/serenedb/actions/runners/5")


def test_a_registration_is_deleted_only_after_its_vm_was_gone_for_a_while(cloud):
    offline = [{"id": 5, "name": "aws-test-i-5"}, {"id": 6, "name": "aws-test-i-6"}]
    cloud.forget(offline, {"aws-test-i-6"}, T0)
    cloud.forget(offline, {"aws-test-i-6"}, T0 + runners.BOOT)
    assert cloud.web.calls == []
    cloud.forget(offline, {"aws-test-i-6"}, T0 + runners.BOOT + 1)
    assert [call[:2] for call in cloud.web.calls if call[0] == "DELETE"] == [("DELETE", "orgs/serenedb/actions/runners/5")]


def test_github_is_asked_again_after_its_own_errors_only(cloud):
    def failed(code):
        return urllib.error.HTTPError("u", code, "x", {}, io.BytesIO(b"why"))
    cloud.github.token()
    cloud.web.failures = [failed(502), OSError("reset")]
    assert cloud.github.repositories() == ["org/one"]
    cloud.web.failures = [failed(403)]
    with pytest.raises(RuntimeError, match="HTTP 403: b'why'"):
        cloud.github.call("GET", "x")
    for error in (failed(502), OSError("reset")):
        cloud.web.failures = [error] * 3
        with pytest.raises((RuntimeError, OSError)):
            cloud.github.call("GET", "x")
        assert cloud.web.failures == []


@pytest.fixture
def service(monkeypatch):
    monkeypatch.setattr(runners, "rs256", lambda pem, message: b"signature")
    web, sent = FakeGitHub(), []
    monkeypatch.setattr(runners.GitHub.__init__, "__defaults__", (web.urlopen, lambda seconds: None))
    ssm = FakeSsm({"/app/id": "42", "/app/key_base64": base64.b64encode(b"pem").decode(), "/app/webhook_secret": "secret"})
    queue = type("Sqs", (), {"send_message": staticmethod(lambda **ask: sent.append(ask))})
    clients = {"ssm": ssm, "sqs": queue, "ec2": FakeEc2()}
    env = {"QUEUE_URL": "queue", "APP_PREFIX": "/app", "NAME": "ci", "SUBNETS": "a,b"}
    made = runners.App(env, clients.get)
    made.web, made.sent = web, sent
    return made


def note(action, labels, event="workflow_job", secret="secret", encode=False, **extra):
    body = json.dumps({"action": action, "workflow_job": {
        "id": 9, "labels": labels, "created_at": "2026-12-26T10:00:00Z", "run_url": "https://api.github.com/repos/o/r/actions/runs/7", **extra}})
    signature = "sha256=" + hmac.new(secret.encode(), body.encode(), hashlib.sha256).hexdigest()
    return {"requestContext": {}, "headers": {"X-GitHub-Event": event, "X-Hub-Signature-256": signature},
            "isBase64Encoded": encode, "body": base64.b64encode(body.encode()).decode() if encode else body}


@pytest.mark.parametrize("event, status, woken", [
    (note("queued", ["linux-amd64", "build"]), 202, ["9-1-queued"]),
    (note("queued", ["linux-amd64", "build"], encode=True, run_attempt=2), 202, ["9-2-queued"]),
    (note("queued", ["ubuntu-latest"]), 202, []),
    (note("in_progress", ["linux-amd64", "build"]), 202, []),
    (note("completed", ["linux-amd64", "build"], runner_name="ranetka-1"), 202, ["9-1-completed"]),
    (note("completed", ["linux-arm64", "build"], runner_name="bulavka-1"), 202, ["9-1-completed"]),
    (note("completed", ["linux-amd64", "build"], runner_name="aws-build-i-1"), 202, []),
    (note("queued", ["linux-amd64", "build"], event="ping"), 202, []),
    (note("queued", ["linux-amd64", "build"], secret="wrong"), 401, []),
])
def test_github_wakes_the_service_for_our_jobs_only(service, event, status, woken):
    assert service.handle(event, None) == {"statusCode": status}
    assert [ask["MessageDeduplicationId"] for ask in service.sent] == woken
    told = {"id": 9, "labels": ["linux-amd64", "build"], "created_at": "2026-12-26T10:00:00Z", "run": "repos/o/r/actions/runs/7/jobs"}
    assert [json.loads(ask["MessageBody"]) for ask in service.sent] == [{"waits": told} if why.endswith("queued") else {} for why in woken]
    assert all(ask["MessageGroupId"] == "pass" and ask["QueueUrl"] == "queue" for ask in service.sent)


def test_the_app_is_pointed_at_the_service(service):
    assert service.handle({"hook": "https://here"}, None) == {"hook": "https://here"}
    method, path, body, _ = service.web.calls[-1]
    assert (method, path) == ("PATCH", "app/hook/config") and body == {"url": "https://here", "content_type": "json", "secret": "secret"}


class Clock:
    def __init__(self, seconds):
        self.left, self.now = seconds, T0

    def get_remaining_time_in_millis(self):
        return self.left * 1000

    def sleep(self, seconds):
        self.left, self.now = self.left - seconds, self.now + seconds


def test_a_wake_up_looks_until_every_job_has_a_machine(service, monkeypatch):
    seen = []
    monkeypatch.setattr(runners, "keep_serving", lambda config, cloud, remaining: seen.append(remaining()) or 0)
    records = [{"body": json.dumps(body)} for body in ({"source": "aws.events"}, {"waits": {"id": 5, "run": "x"}}, {})]
    assert service.handle({"Records": records}, Clock(120)) == {"without a machine": 0} and seen == [120]
    assert service.cloud.told == {5: {"id": 5, "run": "x"}}


NIGHTLY = "repos/serenedb/serenedb/actions/workflows/jobs-schedule.yml"
NIGHTLY_CALLS = [("GET", f"{NIGHTLY}/runs?event=workflow_dispatch&branch=main&created=%3E%3D2026-12-29T03%3A00%3A00Z", None),
                 ("POST", f"{NIGHTLY}/dispatches", {"ref": "main", "inputs": {"PUBLISH": "true"}})]


def nightly_calls(cloud, running, *times):
    cloud.web.answer = lambda path, full: {"id": 7, "token": "installation", "total_count": running}
    for hour, minute in times:
        runners.start_nightly(CONFIG, cloud.github, datetime(2026, 12, 29, hour, minute, 7, tzinfo=timezone.utc).timestamp())
    return [call[:3] for call in cloud.web.calls if NIGHTLY in call[1]]


@pytest.mark.parametrize("times", [[(3, 0), (3, 1), (3, 2)], [(2, 58), (2, 59), (3, 0), (3, 1)], [(5, 59), (6, 0), (6, 1)]])
def test_the_nightly_starts_once_at_its_hour_or_as_soon_after_as_it_can(cloud, times):
    assert nightly_calls(cloud, 0, *times) == NIGHTLY_CALLS


@pytest.mark.parametrize("time", [(0, 0), (2, 59), (6, 1), (16, 0), (23, 59)])
def test_the_nightly_does_not_start_at_another_time_of_the_day(cloud, time):
    assert nightly_calls(cloud, 0, time) == []


def test_a_nightly_another_lambda_started_is_not_started_again(cloud):
    assert nightly_calls(cloud, 1, (3, 1), (3, 2)) == NIGHTLY_CALLS[:1]


def test_a_nightly_that_failed_to_start_is_started_by_the_next_look(cloud):
    post = cloud.web.urlopen

    def refuse(request, timeout):
        if request.method == "POST" and "dispatches" in request.full_url:
            raise urllib.error.HTTPError(request.full_url, 403, "", {}, io.BytesIO(b"Resource not accessible by integration"))
        return post(request, timeout)
    cloud.github.urlopen = refuse
    with pytest.raises(RuntimeError, match="HTTP 403"):
        nightly_calls(cloud, 0, (3, 0))
    cloud.github.urlopen = post
    assert nightly_calls(cloud, 0, (3, 1)) == [NIGHTLY_CALLS[0], *NIGHTLY_CALLS]


def test_a_nightly_that_cannot_start_does_not_stop_the_pass(service, monkeypatch, capsys):
    def fail(config, github, now):
        raise RuntimeError("HTTP 403")
    monkeypatch.setattr(runners, "start_nightly", fail)
    monkeypatch.setattr(runners, "keep_serving", lambda config, cloud, remaining: 0)
    assert service.handle({"Records": [{"body": "{}"}]}, Clock(120)) == {"without a machine": 0}
    assert "HTTP 403" in capsys.readouterr().err


def test_the_nightly_of_the_config_is_a_workflow_with_these_inputs():
    text = (ROOT / ".github" / "workflows" / CONFIG["nightly"]["workflow"]).read_text()
    assert "\n  workflow_dispatch:\n" in text and "schedule:" not in text
    assert all(f"\n      {name}:\n" in text for name in CONFIG["nightly"]["inputs"])


def test_it_looks_again_while_a_job_waits_and_after_an_error(monkeypatch, capsys):
    clock, answers = Clock(200), [RuntimeError("GitHub is down"), 3, 0]

    def serve(config, cloud, now, everywhere):
        got = answers.pop(0)
        if isinstance(got, Exception):
            raise got
        return got
    monkeypatch.setattr(runners, "serve", serve)
    assert runners.keep_serving(CONFIG, None, lambda: clock.left, lambda: clock.now, clock.sleep) == 0
    assert clock.now == T0 + 2 * runners.PAUSE and "GitHub is down" in capsys.readouterr().err
    monkeypatch.setattr(runners, "serve", lambda *args: 1)
    assert runners.keep_serving(CONFIG, None, lambda: clock.left, lambda: clock.now, clock.sleep) == 1
    assert clock.left < runners.LONGEST_PASS + runners.PAUSE


def test_the_handler_makes_the_service_once(monkeypatch):
    made = []

    class Service:
        def __init__(self, env, client):
            made.append(client)

        def handle(self, event, context):
            return event
    monkeypatch.setitem(sys.modules, "boto3", type(sys)("boto3"))
    sys.modules["boto3"].client = "client"
    monkeypatch.setattr(runners, "App", Service)
    runners.app.cache_clear()
    assert runners.handler(1, None) == 1 and runners.handler(2, None) == 2 and made == ["client"]
    runners.app.cache_clear()


VM_STUBS = {
    "curl": '''out=""; for a in "$@"; do [[ $prev == -o ]] && out=$a; prev=$a; done
case "$*" in *api/token*) echo token ;; *instance-id*) echo i-7 ;; *placement/region*) echo eu-central-1 ;; *) echo data >"$out" ;; esac''',
    "aws": '''case "$*" in *get-parameter*) [[ -n "${NO_CONFIG:-}" ]] && exit 1; cat "$CONFIG" ;; esac''',
    "unzip": 'mkdir -p "${@: -1}/aws"; printf "#!/bin/bash\\n" >"${@: -1}/aws/install"; chmod +x "${@: -1}/aws/install"',
    "sudo": 'shift 3; exec "$@"', "sha256sum": "cat >/dev/null", "seq": "/usr/bin/seq 3", "sleep": "exec /bin/sleep 0.2",
    "fuser": "exit 1", "tar": "true", "logger": "cat", "tee": "cat", "dpkg": "echo amd64", "pgrep": '[[ -e "$RAN" ]]',
    "git": '[[ $1 != clone ]] || touch "$CLONED"', "python3": 'printf "one\\ntwo\\n"',
    **{name: "true" for name in ("systemctl", "apt-get", "usermod", "install", "chown", "amazon-cloudwatch-agent-ctl", "shutdown", "rm", "docker")},
}


def run_vm(tmp_path, job_comes=True, runner_starts=True, pull="images", **env):
    if not shutil.which("jq"):
        pytest.skip("jq is missing")
    stubs, home, log = tmp_path / "bin", tmp_path / "runner", tmp_path / "log"
    for directory in (stubs, home / "bin"):
        directory.mkdir(parents=True)
    for name, body in VM_STUBS.items():
        (stubs / name).write_text(f'#!/bin/bash\necho "{name} $*" >>"{log}"\n{body}\n')
        (stubs / name).chmod(0o755)
    (home / "bin" / "installdependencies.sh").write_text(f'#!/bin/bash\necho installdependencies >>"{log}"\n')
    (home / "bin" / "Runner.Listener").write_text("#!/bin/bash\n" + ("" if runner_starts else "exit 1\n"))
    job = 'touch "$RAN"' if job_comes else 'exec >/dev/null 2>&1\nwhile (( PPID > 1 )) && kill -0 "$PPID"; do /bin/sleep 0.05; done'
    (home / "run.sh").write_text(f'#!/bin/bash\necho "run.sh $*" >>"{log}"\n{job}\n')
    for script in (home / "bin" / "installdependencies.sh", home / "bin" / "Runner.Listener", home / "run.sh"):
        script.chmod(0o755)
    (tmp_path / "config").write_text(json.dumps({"jit": "secret-jit", "setup": f"echo setup >>{log}", "pull": pull, "runner": {"url": "https://x/r", "sha256": "abc"}}))
    script = (AWS / "vm.sh").read_text().replace("@NAME@", "ci").replace("/opt/actions-runner", str(home)).replace(">/var/log", f">{tmp_path}")
    script = script.replace("exec > >(tee /var/log/vm.log | logger -t vm -s 2>/dev/console) 2>&1\n", "")
    done = subprocess.run(["bash", "-c", script], capture_output=True, text=True, timeout=30, env={
        "PATH": f"{stubs}:/usr/bin:/bin", "CONFIG": str(tmp_path / "config"), "RAN": str(tmp_path / "ran"), "CLONED": str(tmp_path / "cloned"), **env})
    return done, log.read_text().splitlines()


def test_a_vm_runs_its_one_job_and_shuts_down(tmp_path):
    done, log = run_vm(tmp_path)
    assert done.returncode == 0, done.stderr
    assert log.index("setup") < log.index("run.sh --jitconfig secret-jit") < log.index("shutdown -h now")
    assert any(line.startswith("aws ssm get-parameter --name /ci/runners/i-7 ") for line in log)
    assert "aws ssm delete-parameter --name /ci/runners/i-7" in log


def test_a_vm_pulls_the_images_of_main_while_its_runner_starts(tmp_path):
    _, log = run_vm(tmp_path / "test")
    assert log.index("setup") < next(i for i, line in enumerate(log) if line.startswith("git clone ") and "serenedb/serenedb" in line)
    assert any(line.startswith("python3 ") and line.endswith("/scripts/ci/ci.py images") for line in log)
    assert {"docker pull -q one", "docker pull -q two"} <= set(log)
    _, log = run_vm(tmp_path / "bench", pull="")
    assert not any(line.startswith(("git clone", "docker pull")) for line in log)


def test_a_vm_installs_what_the_runner_lacks_only_when_it_does_not_start(tmp_path):
    assert "installdependencies" not in run_vm(tmp_path / "fine")[1]
    assert "installdependencies" in run_vm(tmp_path / "broken", runner_starts=False)[1]


def test_a_vm_without_a_job_or_without_its_registration_shuts_down_too(tmp_path):
    done, log = run_vm(tmp_path / "idle", job_comes=False)
    assert "no job came in 15 minutes" in done.stdout and log[-1] == "shutdown -h now"
    done, log = run_vm(tmp_path / "unknown", NO_CONFIG="1")
    assert done.returncode != 0 and log[-1] == "shutdown -h now" and not any("run.sh" in line for line in log)


def test_the_launch_template_uses_the_script_and_the_lambda_gets_every_setting_it_reads():
    terraform = (AWS / "runners.tf").read_text()
    code = (AWS / "runners.py").read_text()
    assert 'replace(file("${path.module}/vm.sh"), "@NAME@", var.name)' in terraform
    block = re.search(r"variables = \{\n(.*?)\n    \}", terraform, re.S).group(1)
    assert set(re.findall(r"^\s+(\w+)\s+=", block, re.M)) == set(re.findall(r'env\["(\w+)"\]', code))
    assert "module " not in terraform
    packed = re.search(r'for path in \((.*?)\)', (AWS / "tofu.sh").read_text()).group(1)
    assert packed == '"runners.py", "runners.json", "../bench_machines.json"'


def test_the_packed_lambda_finds_its_config(tmp_path):
    for path in (AWS / "runners.json", AWS.parent / "bench_machines.json"):
        shutil.copy(path, tmp_path)
    assert runners.load_config(tmp_path) == CONFIG
