import hashlib
import json
import os
import subprocess
import time
from pathlib import Path

from testlib.bench import api
from testlib.bench.compare import OURS, query, row, rows, standing

GAME = "serenedb/search-benchmark-game"
PUBLISHED_ON = "c7i.2xlarge"
CACHED_CORPUS = Path("/mnt/data/searchbench/wiki_small/corpus.json")
QUERIES = "resources/tests/iresearch/iresearch-load/wiki_small/queries.json"
REFERENCE = "resources/tests/iresearch/iresearch-load/wiki_small/reference.json"
COMMANDS = ("count", "top_100", "top_100_count")
EXACT = ("count", "top_100_count")
BUILD = "search-benchmark-game-build"
QUERY = "search-benchmark-game-query"
COMPACTING = "Compacting all segments"


def average(queries):
    mins = [min(q["duration"]) for q in queries if q["duration"]]
    return sum(mins) / len(queries) / 1e6 if queries and len(mins) == len(queries) else None


def comparison(published, ours, machine):
    parts, per_query = [], []
    for mode, engines in published.items():
        mine = list(ours.get(mode, {}).values())
        others = {e: average(q) for e, q in engines.items()}
        if len(mine) != 1 or average(mine[0]) is None or not any(v is not None for v in others.values()):
            continue
        parts.append(standing([*others.items(), (OURS, average(mine[0]))], mode, "s"))
        best = {}
        for engine, queries in engines.items():
            for q in queries:
                if q["duration"] and (q["query"] not in best or min(q["duration"]) / 1e6 < best[q["query"]][0]):
                    best[q["query"]] = (min(q["duration"]) / 1e6, engine)
        per_query += [query(q["query"], mode, min(q["duration"]) / 1e6, best[q["query"]])
                      for q in mine[0] if q["duration"] and q["query"] in best]
    if not parts:
        return None
    note = {} if machine == PUBLISHED_ON else {"note": f"The published results are from {PUBLISHED_ON}."}
    return {"score": f"average {parts[0]['part']} latency", **parts[0], "parts": parts, "queries": per_query, **note}


def values(modes):
    return [row(q["query"], mode, min(q["duration"]) / 1e6, "s") for mode, queries in modes.items()
            for q in queries if q["duration"]]


def published_rows(published, ours):
    engines = sorted({e for found in published.values() for e in found})
    mine = {mode: next(iter(found.values())) for mode, found in ours.items() if len(found) == 1}
    return {"systems": {OURS: {"system": OURS}, **{e: {"system": e} for e in engines}},
            "rows": rows(OURS, values(mine)) + [r for e in engines for r in rows(e, values(
                {mode: found[e] for mode, found in published.items() if e in found}))]}


def corpus(env):
    found = os.environ.get("CORPUS_PATH")
    if found and Path(found).is_file():
        return Path(found)
    if CACHED_CORPUS.is_file():
        return CACHED_CORPUS
    fetch = env.ctx.root / "scripts" / "ci" / "steps" / "iresearch-load-fetch-corpus.bash"
    res = subprocess.run(["bash", str(fetch)], capture_output=True, text=True, env=env.ctx.base_env, timeout=7200)
    if res.returncode != 0:
        raise RuntimeError(f"no wiki corpus: {res.stderr.strip()[-500:]}")
    return Path(res.stdout.strip().splitlines()[-1])


class GameInstance:
    def __init__(self, binary, idx, queries, setup, log):
        self.binary = binary
        self.idx = idx
        self.queries = queries
        self.setup = setup
        self.log_path = log
        self.proc = None
        self.start()

    def start(self):
        with open(self.log_path, "a") as err:
            self.proc = subprocess.Popen([str(self.binary), str(self.idx)], stdin=subprocess.PIPE,
                                         stdout=subprocess.PIPE, stderr=err, text=True, bufsize=1,
                                         cwd=self.idx.parent)

    @property
    def pid(self):
        return self.proc.pid if self.alive() else None

    def prepare(self, case):
        pass

    def run(self, case):
        command, tag = case.id.split("/", 1)
        h = hashlib.sha256()
        for query in self.queries[tag]:
            self.proc.stdin.write(f"{command}\t{query}\n")
            self.proc.stdin.flush()
            line = self.proc.stdout.readline()
            if not line:
                raise RuntimeError(f"{QUERY} exited with {self.proc.poll()}")
            h.update(line.encode())
        return api.Outcome(h.hexdigest()[:16] if command in EXACT else None)

    def counts(self, queries):
        found = {}
        for query in queries:
            self.proc.stdin.write(f"count\t{query}\n")
            self.proc.stdin.flush()
            line = self.proc.stdout.readline().strip()
            found[query] = 0 if line == "UNSUPPORTED" else int(line)
        return found

    def alive(self):
        return self.proc is not None and self.proc.poll() is None

    def reset(self):
        if not self.alive():
            raise RuntimeError(f"{QUERY} exited with {self.proc.poll()}")

    def log(self):
        return str(self.log_path)

    def pause(self):
        return self.close()

    def resume(self):
        self.start()

    def close(self):
        if self.proc is None:
            return None
        self.proc.stdin.close()
        try:
            rc = self.proc.wait(timeout=120)
        except subprocess.TimeoutExpired:
            self.proc.kill()
            return ("stuck", [])
        return ("exit", rc)


class SearchBenchmarkGame(api.Benchmark):
    name = "search-benchmark-game"
    scales = {"smoke": 500_000, "ci": None}
    cost = {"smoke": 600.0, "ci": 2400.0}
    disk_gb = {"smoke": (0.9, 2.0), "ci": (0.1, 12.0)}
    threads = 8

    def queries(self, side):
        groups = {}
        for line in side.read(self.root / QUERIES).splitlines():
            if line.strip():
                q = json.loads(line)
                groups.setdefault(q["tags"][0], []).append(q["query"])
        return groups

    def cases(self, side):
        return [api.Case(f"{command}/{tag}", check="none" if command not in EXACT else "sorted",
                         title=f"{len(queries)} {'query' if len(queries) == 1 else 'queries'}: "
                               + " · ".join(queries))
                for command in COMMANDS for tag, queries in self.queries(side).items()]

    def prepare(self, env):
        source = corpus(env)
        docs = env.params
        if docs is None:
            self.corpus = source
            return

        def head(tmp):
            with open(source) as src, open(tmp / "corpus.json", "w") as out:
                for _, line in zip(range(docs), src):
                    out.write(line)

        self.corpus = env.prepared(f"wiki_{docs}", head) / "corpus.json"

    def inputs(self, env):
        return (self.corpus,)

    def open(self, env, side):
        build, query = side.bin(BUILD), side.bin(QUERY)
        if not build.is_file() or not query.is_file():
            raise api.Unsupported(f"{side.build.dir} has no {BUILD} and {QUERY}: build the "
                                  "search-benchmark-game target")
        home = env.work / side.name
        home.mkdir(parents=True, exist_ok=True)
        threads = min(self.threads, len(os.sched_getaffinity(0)))
        env.log(f"{self.name}: {side.name}: indexing {self.corpus} with {threads} threads")
        started = time.perf_counter()
        compacting = None
        with open(self.corpus, "rb") as src, open(home / "build.log", "w") as log:
            proc = subprocess.Popen([str(build), str(threads)], stdin=src, stdout=subprocess.PIPE,
                                    stderr=subprocess.STDOUT, cwd=home, text=True, errors="replace")
            for line in proc.stdout:
                log.write(line)
                if compacting is None and COMPACTING in line:
                    compacting = time.perf_counter()
            rc = proc.wait()
        finished = time.perf_counter()
        if rc != 0 or compacting is None:
            raise RuntimeError(f"{BUILD} exited with {rc}: {(home / 'build.log').read_text()[-1000:]}")
        setup = {"load": {"time": compacting - started}, "compact": {"time": finished - compacting},
                 "size": {"size": api.directory_size(home / "idx")}}
        inst = GameInstance(query, home / "idx", self.queries(side), setup, home / "query.log")
        if env.params is None:
            self.check_reference(env, side, inst)
        return inst

    def check_reference(self, env, side, inst):
        reference = {r["query"]: r["count"] for r in json.loads(side.read(self.root / REFERENCE))}
        found = inst.counts(reference)
        wrong = [q for q, n in reference.items() if found.get(q) != n]
        if wrong:
            raise RuntimeError(f"{side.name}: {len(wrong)} of {len(reference)} counts differ from "
                               f"{REFERENCE}, first {wrong[0]!r}: {found.get(wrong[0])} not {reference[wrong[0]]}")

    def published(self, run):
        checkout = run.clone("search-benchmark-game", "engines/iresearch", "src")
        tools = checkout / "engines" / "iresearch" / "build" / "bin"
        tools.mkdir(parents=True, exist_ok=True)
        ours = {name: run.binary(name) for name in (BUILD, QUERY)}
        for name, path in ours.items():
            (tools / name).symlink_to(path)
        (checkout / "results.json").unlink(missing_ok=True)
        for target in (["corpus"], ["index", "ENGINES=iresearch"], ["bench", "ENGINES=iresearch"], ["merge"]):
            run.sh(["make", *target], checkout)
        replaced = [n for n, p in ours.items() if not (tools / n).is_symlink() or os.readlink(tools / n) != p]
        if replaced:
            raise RuntimeError(f"the game's driver replaced {', '.join(replaced)}, so it did not measure this build")
        return run.load(checkout / "results.json")

    def compare(self, result, machine, checkout):
        repo = checkout(GAME, "/results.json")
        published = json.loads((repo.path / "results.json").read_text())["results"]
        found = comparison(published, result["results"], machine)
        return (found and {"source": f"{GAME}@{repo.revision}", **found}), published_rows(published, result["results"])
