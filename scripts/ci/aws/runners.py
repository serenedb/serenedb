import base64
import collections
import functools
import hashlib
import hmac
import json
import os
import time
import traceback
import urllib.error
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from pathlib import Path

HERE = Path(__file__).resolve().parent
API = "https://api.github.com"
TAG = "ci-vm"
QUOTA_ERRORS = {"MaxSpotInstanceCountExceeded", "VcpuLimitExceeded"}
JOB_LABELS = {"build", "test", "test-s3"}
PAUSE = 15
LONGEST_PASS = 40
NEWS = 120
BOOT = 300
BENCH_BOOT = 900
IDLE = 180
LONGEST_JOB = 12 * 3600
DAY = 24 * 3600
LATEST_NIGHTLY = 3 * 3600
SHA256_PREFIX = bytes.fromhex("3031300d060960864801650304020105000420")


def load_config(directory=HERE):
    config = json.loads((directory / "runners.json").read_text())
    machines = directory / "bench_machines.json"
    machines = json.loads((machines if machines.exists() else directory.parent / machines.name).read_text())["machines"]
    vms = dict(config["vms"])
    for name, machine in machines.items():
        vms[f"bench-{name}"] = {**machine, "labels": ["bench", name], "types": [name], "max": config["bench_vms_per_type"],
                                "setup": "mount -o remount,noinit_itable /"}
    for vm in vms.values():
        vm["labels"] = frozenset(["self-hosted", "linux", vm["arch"], *vm["labels"]])
    config["vms"] = vms
    config["boxes"]["labels"] = frozenset(config["boxes"]["labels"])
    return config


def epoch(stamp):
    return datetime.fromisoformat(stamp.replace("Z", "+00:00")).timestamp()


def is_bench(kind):
    return kind.startswith("bench-")


def runner_name(kind, instance):
    return f"aws-{kind.split('-')[0]}-{instance}"


def kind_of(config, labels):
    return next((kind for kind, vm in config["vms"].items() if labels <= vm["labels"]), None)


def served(config, labels):
    return "lan" in labels or kind_of(config, labels) is not None


def serve(config, cloud, now, everywhere=False):
    boxes = config["boxes"]
    runners = cloud.runners()
    jobs = sorted(cloud.jobs(everywhere), key=lambda job: job["since"])
    if not jobs and not everywhere and cloud.settled:
        return 0
    vms = cloud.vms()
    dead = {vm["id"] for vm in vms if now - vm["since"] > LONGEST_JOB or never_came_up(runners, vm, now)}
    if dead:
        cloud.terminate(sorted(dead))
    vms = [vm for vm in vms if vm["id"] not in dead]
    coming = collections.Counter(vm["kind"] for vm in vms if not runners.get(vm["runner"], {"busy": True})["busy"])
    ours = [runners[name] for name in boxes["names"] if name in runners]
    spare = [box for box in ours if box["online"] and not box["busy"]]
    lent, need, left = set(), collections.defaultdict(list), 0

    def lend(job):
        box = next((box for box in spare if job["labels"] <= box["labels"] | boxes["labels"]), None)
        if box:
            spare.remove(box)
            if not job["labels"] <= box["labels"] - boxes["labels"]:
                lent.add(box["name"])
        return box is not None

    for job in jobs:
        kind = kind_of(config, job["labels"])
        if kind and coming[kind]:
            coming[kind] -= 1
        elif kind:
            need[kind].append(job)
        elif "lan" not in job["labels"] or not lend(job):
            left += 1
    for vm in vms:
        runner = runners.get(vm["runner"])
        if coming[vm["kind"]] and now - vm["since"] > IDLE and runner and runner["online"] and not runner["busy"]:
            coming[vm["kind"]] -= 1
            cloud.retire(vm, runner)

    on_demand = config["on_demand_vms"] - sum(vm["on_demand"] and not is_bench(vm["kind"]) for vm in vms)
    wanted = {kind: max(0, min(len(waiting), config["vms"][kind].get("max", len(waiting))
                               - sum(vm["kind"] == kind for vm in vms if is_bench(kind)))) for kind, waiting in need.items()}

    def start_on_spot(kind):
        return (0, False) if config["vms"][kind].get("on_demand") else cloud.start(kind, wanted[kind], "spot")

    with ThreadPoolExecutor(8) as pool:
        spot = dict(zip(wanted, pool.map(start_on_spot, wanted)))
    for kind, waiting in need.items():
        count, over_quota = spot[kind]
        if is_bench(kind):
            short = wanted[kind] - count
            if short and not over_quota:
                count += cloud.start(kind, short, "on-demand")[0]
            left += len(waiting) - count
            continue
        waiting = [job for job in waiting[count:] if not lend(job)]
        count = cloud.start(kind, max(0, min(on_demand, len(waiting))), "on-demand")[0]
        on_demand -= count
        left += len(waiting) - count

    for box in ours:
        labels = box["custom"] - JOB_LABELS | (boxes["labels"] if box["name"] in lent else frozenset())
        if labels != box["custom"]:
            cloud.label(box, labels)
    cloud.forget([r for r in runners.values() if r["name"].startswith("aws-") and not r["online"] and not r["busy"]],
                 {vm["runner"] for vm in vms}, now)
    cloud.settled = not lent and not any(coming.values())
    print(json.dumps({"waiting": len(jobs), "vms": len(vms), "lent": sorted(lent), "without a machine": left,
                      "GitHub calls left": cloud.calls_left()}))
    return left


def never_came_up(runners, vm, now):
    runner = runners.get(vm["runner"])
    late = now - vm["since"] > (BENCH_BOOT if is_bench(vm["kind"]) else BOOT)
    return late and runner is not None and not runner["online"] and not runner["busy"]


def rsa_numbers(pem):
    if "BEGIN RSA PRIVATE KEY" not in pem:
        raise ValueError("the GitHub App's key is not a PKCS#1 RSA key")
    der = base64.b64decode("".join(line for line in pem.splitlines() if not line.startswith("-----")))

    def content(at):
        size, at = der[at + 1], at + 2
        if size & 0x80:
            size, at = int.from_bytes(der[at:at + (size & 0x7F)], "big"), at + (size & 0x7F)
        return at, size

    at, _ = content(0)
    numbers = []
    for _ in range(4):
        at, size = content(at)
        numbers.append(int.from_bytes(der[at:at + size], "big"))
        at += size
    return numbers[1], numbers[3]


def rs256(pem, message):
    modulus, exponent = rsa_numbers(pem)
    size = (modulus.bit_length() + 7) // 8
    digest = SHA256_PREFIX + hashlib.sha256(message).digest()
    block = b"\x00\x01" + b"\xff" * (size - len(digest) - 3) + b"\x00" + digest
    return pow(int.from_bytes(block, "big"), exponent, modulus).to_bytes(size, "big")


def base64url(data):
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode()


class GitHub:
    def __init__(self, app_id, key, org, urlopen=urllib.request.urlopen, sleep=time.sleep):
        self.app_id, self.key, self.org, self.urlopen, self.sleep = app_id, key, org, urlopen, sleep
        self.kept, self.calls_left = {}, None

    def app_token(self):
        now = int(time.time())
        parts = [{"alg": "RS256", "typ": "JWT"}, {"iat": now - 60, "exp": now + 540, "iss": self.app_id}]
        text = ".".join(base64url(json.dumps(part).encode()) for part in parts)
        return f"{text}.{base64url(rs256(self.key, text.encode()))}"

    def keep(self, name, seconds, make):
        value, until = self.kept.get(name, (None, 0))
        if until < time.time():
            value = make()
            self.kept[name] = value, time.time() + seconds
        return value

    def token(self):
        def make():
            installation = self.call("GET", f"orgs/{self.org}/installation", token=self.app_token())["id"]
            return self.call("POST", f"app/installations/{installation}/access_tokens", token=self.app_token())["token"]
        return self.keep("token", 3000, make)

    def call(self, method, path, body=None, token=None):
        request = urllib.request.Request(f"{API}/{path}", method=method, data=None if body is None else json.dumps(body).encode(), headers={
            "Authorization": f"Bearer {token or self.token()}", "Accept": "application/vnd.github+json",
            "X-GitHub-Api-Version": "2022-11-28", "User-Agent": "ci-runners"})
        for attempt in range(3):
            try:
                with self.urlopen(request, timeout=10) as answer:
                    if token is None:
                        self.calls_left = answer.headers.get("X-RateLimit-Remaining")
                    text = answer.read()
                    return json.loads(text) if text else None
            except urllib.error.HTTPError as e:
                if e.code < 500 or attempt == 2:
                    raise RuntimeError(f"{method} {path}: HTTP {e.code}: {e.read()[:300]}") from e
            except OSError:
                if attempt == 2:
                    raise
            self.sleep(attempt + 1)

    def pages(self, path, key):
        page, found = 1, []
        while True:
            got = self.call("GET", f"{path}{'&' if '?' in path else '?'}per_page=100&page={page}")[key]
            found += got
            if len(got) < 100:
                return found
            page += 1

    def repositories(self):
        return self.keep("repositories", 600, lambda: [
            repo["full_name"] for repo in self.pages("installation/repositories", "repositories")])

    def downloads(self):
        return self.keep("downloads", 3600, lambda: {
            found["architecture"]: {"url": found["download_url"], "sha256": found["sha256_checksum"]}
            for found in self.call("GET", f"orgs/{self.org}/actions/runners/downloads") if found["os"] == "linux"})


class Cloud:
    def __init__(self, config, github, ec2, ssm, name, subnets):
        self.config, self.github, self.ec2, self.ssm = config, github, ec2, ssm
        self.name, self.subnets = name, subnets
        self.org = f"orgs/{config['org']}/actions/runners"
        self.recent, self.gone, self.told, self.settled = {}, {}, {}, False

    def calls_left(self):
        return self.github.calls_left

    def jobs(self, everywhere):
        states = ("queued", "in_progress") if everywhere else ("queued",)
        lists = [f"repos/{repo}/actions/runs?status={state}" for repo in self.github.repositories() for state in states]
        with ThreadPoolExecutor(8) as pool:
            runs = {run["jobs_url"].removeprefix(f"{API}/") for found in pool.map(
                lambda path: self.github.pages(path, "workflow_runs"), lists) for run in found}
            news = {job["run"] for job in self.told.values()} - runs
            found = [job for got in pool.map(lambda path: self.github.pages(path, "jobs"), sorted(runs)) for job in got]
            found += [job for got in pool.map(self.jobs_of_news, sorted(news)) for job in got]
        states = {job["id"]: job["status"] for job in found}
        self.told = {i: job for i, job in self.told.items()
                     if states.get(i, "queued") == "queued" and time.time() - epoch(job["created_at"]) < NEWS}
        waiting = self.told | {job["id"]: job for job in found if job["status"] == "queued"}
        jobs = [{"labels": frozenset(label.lower() for label in job["labels"]), "since": epoch(job["created_at"])}
                for job in waiting.values()]
        return [job for job in jobs if served(self.config, job["labels"])]

    def jobs_of_news(self, path):
        try:
            return self.github.pages(path, "jobs")
        except (RuntimeError, OSError):
            traceback.print_exc()
            return []

    def runners(self):
        return {runner["name"]: {
            "id": runner["id"], "name": runner["name"], "online": runner["status"] == "online", "busy": runner["busy"],
            "labels": frozenset(label["name"].lower() for label in runner["labels"]),
            "custom": frozenset(label["name"] for label in runner["labels"] if label["type"] == "custom"),
        } for runner in self.github.pages(self.org, "runners")}

    def vms(self):
        found = {}
        for page in self.ec2.get_paginator("describe_instances").paginate(Filters=[{"Name": "tag-key", "Values": [TAG]}]):
            for instance in (i for reservation in page["Reservations"] for i in reservation["Instances"]):
                kind = next(tag["Value"] for tag in instance["Tags"] if tag["Key"] == TAG)
                found[instance["InstanceId"]] = instance["State"]["Name"] in ("pending", "running") and self.vm(
                    instance["InstanceId"], kind, instance.get("InstanceLifecycle") != "spot", instance["LaunchTime"].timestamp())
        self.recent = {i: vm for i, vm in self.recent.items() if i not in found and time.time() - vm["since"] < BOOT}
        return [vm for vm in [*found.values(), *self.recent.values()] if vm]

    @staticmethod
    def vm(instance, kind, on_demand, since):
        return {"id": instance, "kind": kind, "on_demand": on_demand, "since": since, "runner": runner_name(kind, instance)}

    def fleet(self, kind, count, market):
        vm = self.config["vms"][kind]
        ordered = len(vm["types"]) > 1
        disk = {"VolumeSize": vm["disk_gb"], "VolumeType": vm["volume_type"], "Encrypted": True, "DeleteOnTermination": True}
        disk |= {api: vm[key] for key, api in (("iops", "Iops"), ("throughput", "Throughput")) if key in vm}
        options = {"SpotOptions": {"AllocationStrategy": "capacity-optimized-prioritized" if ordered else "price-capacity-optimized"}}
        if market == "on-demand":
            options = {"OnDemandOptions": {"AllocationStrategy": "prioritized" if ordered else "lowest-price"}}
        answer = self.ec2.create_fleet(
            Type="instant",
            TargetCapacitySpecification={"TotalTargetCapacity": count, "DefaultTargetCapacityType": market},
            LaunchTemplateConfigs=[{
                "LaunchTemplateSpecification": {"LaunchTemplateName": f"{self.name}-{vm['arch']}", "Version": "$Latest"},
                "Overrides": [{"InstanceType": instance_type, "SubnetId": subnet, **({"Priority": float(place)} if ordered else {}),
                               "BlockDeviceMappings": [{"DeviceName": "/dev/sda1", "Ebs": disk}]}
                              for subnet in self.subnets for place, instance_type in enumerate(vm["types"])]}],
            TagSpecifications=[{"ResourceType": "instance", "Tags": [
                {"Key": TAG, "Value": kind}, {"Key": "Name", "Value": f"{self.name}-{kind}"}]}],
            **options)
        return ([instance for group in answer.get("Instances", []) for instance in group["InstanceIds"]],
                {error["ErrorCode"] for error in answer.get("Errors", [])})

    def start(self, kind, count, market):
        started, errors, ask = [], set(), count
        while ask and len(started) < count:
            try:
                got, errors = self.fleet(kind, min(ask, count - len(started)), market)
            except Exception as e:
                traceback.print_exc()
                got, errors, ask = [], {type(e).__name__}, 0
            started += got
            if not got:
                ask = 1 if ask > 1 else 0
        with ThreadPoolExecutor(8) as pool:
            ready = sum(pool.map(lambda instance: self.register(kind, instance, market), started))
        if count:
            print(json.dumps({"kind": kind, "market": market, "wanted": count, "started": started, "errors": sorted(errors)}))
        return ready, bool(errors & QUOTA_ERRORS)

    def register(self, kind, instance, market):
        vm = self.config["vms"][kind]
        try:
            jit = self.github.call("POST", f"{self.org}/generate-jitconfig", {
                "name": runner_name(kind, instance), "runner_group_id": self.config["runner_group"],
                "labels": sorted(vm["labels"]), "work_folder": "_work"})["encoded_jit_config"]
            until = (datetime.now(timezone.utc) + timedelta(hours=1)).strftime("%Y-%m-%dT%H:%M:%SZ")
            self.ssm.put_parameter(
                Name=f"/{self.name}/runners/{instance}", Type="SecureString", Tier="Advanced",
                Tags=[{"Key": "InstanceId", "Value": instance}],
                Policies=json.dumps([{"Type": "Expiration", "Version": "1.0", "Attributes": {"Timestamp": until}}]),
                Value=json.dumps({"jit": jit, "setup": vm.get("setup", ""), "pull": vm.get("pull", ""), "runner": self.github.downloads()[vm["arch"]]}))
        except Exception:
            traceback.print_exc()
            self.terminate([instance])
            return False
        self.recent[instance] = self.vm(instance, kind, market == "on-demand", time.time())
        return True

    def terminate(self, instances):
        print(json.dumps({"terminated": instances}))
        self.ec2.terminate_instances(InstanceIds=instances)
        for instance in instances:
            self.recent.pop(instance, None)

    def retire(self, vm, runner):
        try:
            self.github.call("DELETE", f"{self.org}/{runner['id']}")
        except RuntimeError as e:
            if ": HTTP 4" not in str(e):
                raise
            print(json.dumps({"kept": vm["id"], "why": str(e)}))
        else:
            self.terminate([vm["id"]])

    def label(self, box, labels):
        print(json.dumps({"box": box["name"], "labels": sorted(labels)}))
        self.github.call("PUT", f"{self.org}/{box['id']}/labels", {"labels": sorted(labels)})

    def forget(self, offline, alive, now):
        self.gone = {r["name"]: self.gone.get(r["name"], now) for r in offline if r["name"] not in alive}
        for runner in [r for r in offline if now - self.gone.get(r["name"], now) > BOOT][:20]:
            self.github.call("DELETE", f"{self.org}/{runner['id']}")


def webhook(config, event, secret, wake):
    body = event.get("body") or ""
    body = base64.b64decode(body) if event.get("isBase64Encoded") else body.encode()
    headers = {name.lower(): value for name, value in event["headers"].items()}
    signature = "sha256=" + hmac.new(secret.encode(), body, hashlib.sha256).hexdigest()
    if not hmac.compare_digest(signature.encode(), headers.get("x-hub-signature-256", "").encode()):
        return {"statusCode": 401}
    if headers.get("x-github-event") == "workflow_job":
        note = json.loads(body)
        job = note["workflow_job"]
        freed = note["action"] == "completed" and job.get("runner_name") in config["boxes"]["names"]
        waits = note["action"] == "queued" and served(config, frozenset(label.lower() for label in job["labels"]))
        if freed or waits:
            told = {"id": job["id"], "labels": job["labels"], "created_at": job["created_at"],
                    "run": f"{job['run_url'].removeprefix(f'{API}/')}/jobs"}
            wake(f"{job['id']}-{job.get('run_attempt', 1)}-{note['action']}", {"waits": told} if waits else {})
    return {"statusCode": 202}


def keep_serving(config, cloud, remaining, clock=time.time, sleep=time.sleep):
    everywhere = int(clock() / 60) % 5 == 0
    while True:
        try:
            left = serve(config, cloud, clock(), everywhere)
        except Exception:
            traceback.print_exc()
            left = 1
        if not left or remaining() < LONGEST_PASS + PAUSE:
            return left
        sleep(PAUSE)


def start_nightly(config, github, now):
    nightly = config["nightly"]
    late = (int(now) - nightly["hour"] * 3600) % DAY
    if late > LATEST_NIGHTLY:
        return
    since = datetime.fromtimestamp(int(now) - late, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

    def start():
        workflow = f"repos/{nightly['repository']}/actions/workflows/{nightly['workflow']}"
        tonight = urllib.parse.urlencode({"event": "workflow_dispatch", "branch": "main", "created": f">={since}"})
        if github.call("GET", f"{workflow}/runs?{tonight}")["total_count"] == 0:
            github.call("POST", f"{workflow}/dispatches", {"ref": "main", "inputs": nightly["inputs"]})
        return True

    github.keep(f"nightly of {since}", DAY, start)


class App:
    def __init__(self, env, client):
        self.ssm, self.sqs, self.queue = client("ssm"), client("sqs"), env["QUEUE_URL"]
        self.config, self.prefix = load_config(), env["APP_PREFIX"]
        self.secret = self.parameter("webhook_secret")
        self.github = GitHub(self.parameter("id"), base64.b64decode(self.parameter("key_base64")).decode(), self.config["org"])
        self.cloud = Cloud(self.config, self.github, client("ec2"), self.ssm, env["NAME"], env["SUBNETS"].split(","))

    def parameter(self, name):
        return self.ssm.get_parameter(Name=f"{self.prefix}/{name}", WithDecryption=True)["Parameter"]["Value"]

    def wake(self, why, news):
        self.sqs.send_message(QueueUrl=self.queue, MessageBody=json.dumps(news), MessageGroupId="pass", MessageDeduplicationId=why)

    def handle(self, event, context):
        if "hook" in event:
            self.github.call("PATCH", "app/hook/config", {"url": event["hook"], "content_type": "json", "secret": self.secret},
                             token=self.github.app_token())
            return {"hook": event["hook"]}
        if "Records" in event:
            news = [json.loads(record["body"]).get("waits") for record in event["Records"]]
            self.cloud.told |= {job["id"]: job for job in news if job}
            try:
                start_nightly(self.config, self.github, time.time())
            except Exception:
                traceback.print_exc()
            return {"without a machine": keep_serving(self.config, self.cloud, lambda: context.get_remaining_time_in_millis() / 1000)}
        return webhook(self.config, event, self.secret, self.wake)


@functools.cache
def app():
    import boto3
    return App(os.environ, boto3.client)


def handler(event, context):
    return app().handle(event, context)
