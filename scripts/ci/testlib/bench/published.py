import json
import re
import shutil
import subprocess
from pathlib import Path

ORG = "https://github.com/serenedb"
DATASET = re.compile(r"\d+[kmb]")
UNITS = (("b", 10**9), ("m", 10**6), ("k", 10**3))


def dataset(bench, scale):
    if scale == "large":
        scale = bench.large_scale
    if bench.dataset_size:
        size = bench.scales.get(scale, scale)
        return size if bench.dataset_size.fullmatch(size) else ""
    rows = bench.scales.get(scale)
    rows = rows[0] if isinstance(rows, tuple) else rows
    if isinstance(rows, int):
        scale = next((f"{rows // n}{unit}" for unit, n in UNITS if rows % n == 0), str(rows))
    return scale if DATASET.fullmatch(scale) else ""


def datasets_text(bench):
    if bench.dataset_size:
        return f"smoke, ci, large or {bench.sizes}"
    return (f"smoke, ci, large or a dataset of serenedb/{bench.name} by its rows, such as "
            f"{dataset(bench, 'large')}")


class Run:
    def __init__(self, unit, *, build, bench, scale, entry, ref, work, log):
        self.unit = unit
        self.build = build
        self.bench = bench
        self.scale = scale
        self.entry = entry
        self.ref = ref
        self.work = Path(work)
        self.log = log
        self.repo = ""
        self.checkout = None
        self.commit = ""

    def binary(self, name="serened"):
        return str(self.build.bin(name))

    def clone(self, repo, *dirs):
        self.repo = repo
        checkout = self.work / repo
        shutil.rmtree(checkout, ignore_errors=True)
        self.work.mkdir(parents=True, exist_ok=True)
        self.sh(["git", "clone", "-q", "--depth", "1", "--filter=blob:none", "--sparse",
                 *(["--branch", self.ref] if self.ref else []), f"{ORG}/{repo}.git", checkout], self.work)
        self.sh(["git", "-C", checkout, "sparse-checkout", "set", *dirs], self.work)
        self.checkout = checkout
        self.commit = subprocess.run(["git", "-C", str(checkout), "rev-parse", "HEAD"], capture_output=True, text=True,
                                     check=True).stdout.strip()
        return checkout

    def takes(self, entry, variable):
        if any(p.is_file() and variable in p.read_text(errors="replace") for p in Path(entry).rglob("*")):
            return
        raise RuntimeError(f"{Path(entry).name} of serenedb/{self.repo} at {self.ref or 'its default branch'} does "
                           f"not take {variable}, so it would not measure this build")

    def venv(self, path, *install):
        self.sh(["python3", "-m", "venv", path], self.work)
        self.sh([Path(path) / "bin" / "pip", "install", "-q", *install], self.work)
        return Path(path) / "bin" / "python"

    def sh(self, argv, cwd, env=None):
        argv = [str(a) for a in argv]
        command = " ".join(argv)
        self.log(f"{self.bench}: {command}")
        with open(self.unit.log, "a") as log:
            log.write(f"$ {command}\n")
        res = self.unit.exec(argv, cwd=cwd, env=env)
        if res.stuck:
            raise RuntimeError(f"{command} did not finish in time; stacks in {self.unit.dir}")
        if not res.ok:
            raise RuntimeError(f"{command} exited with {res.returncode}: {self.unit.log}")

    def output(self):
        return Path(self.unit.log).read_text(errors="replace")

    def load(self, path):
        if not Path(path).is_file():
            raise RuntimeError(f"{self.bench} wrote no result to {path}")
        return json.loads(Path(path).read_text())
