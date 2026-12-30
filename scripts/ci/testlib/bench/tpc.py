import hashlib
import math
import re
import subprocess
from pathlib import Path

from . import api, our_format

LIMIT = re.compile(r"\blimit\s+\d+", re.IGNORECASE)
REPO = "serenedb/tpcbench"
TIMEOUT = 600


def case_id(path):
    return f"Q{int(re.sub(r'[^0-9]', '', path.stem)):02d}"


class TpcBenchmark(api.SqlBenchmark):
    generator = ""
    queries_dir = ""
    chunk_sf = 0.0
    cost_per_sf = 0.0
    disk_gb_per_sf = (0.0, 0.0)
    scales = {"smoke": 0.01, "ci": 1.0}
    large_scale = "10"
    factor_scale = True
    in_all = False
    phases = (("load", ("load.sql",)), ("compact", ("settle.sql",)))

    def scale_cost(self, scale):
        return 300.0 + self.cost_per_sf * self.scale_params(scale)

    def scale_disk(self, scale):
        sf = self.scale_params(scale)
        return tuple(max(0.1, gb * sf) for gb in self.disk_gb_per_sf)

    def tables(self):
        return sorted(set(api.PLACEHOLDER.findall((self.dir / "load.sql").read_text())))

    def generator_digest(self, side):
        source = Path(self.queries_dir).parent
        if side.rev:
            tree = subprocess.run(["git", "-C", str(side.root), "rev-parse", f"{side.rev}:{source.as_posix()}"],
                                  capture_output=True, text=True, check=True).stdout
            return tree.strip()[:12]
        h = hashlib.sha256()
        for path in sorted(p for p in (side.root / source).rglob("*") if p.is_file()):
            h.update(f"{path.relative_to(side.root / source)}\0{api.file_digest(path)}\n".encode())
        return h.hexdigest()[:12]

    def cases(self, side):
        cases = []
        for path in sorted((self.root / self.queries_dir).glob("*.sql")):
            sql = api.split_statements(side.read(path))[-1]
            check = "count" if LIMIT.search(sql) else "sorted"
            cases.append(api.Case(case_id(path), sql, check=check))
        return cases

    def published(self, run):
        checkout = run.clone("tpcbench", "lib", "serenedb")
        run.takes(checkout / "serenedb", "SERENED_BIN")
        measured = run.work / "results.json"
        measured.unlink(missing_ok=True)
        run.sh(["./benchmark.sh"], checkout / "serenedb",
               {"SERENED_BIN": run.binary(), "TPCBENCH_DATASET": f"{self.name}_sf{run.scale}",
                "TPCBENCH_DATA_DIR": str(run.work / "data"), "TPCBENCH_RESULTS": str(measured)})
        return run.load(measured)

    def query_sources(self, checkout, entry=""):
        return our_format.query_sources(checkout, f"serenedb/queries/{self.name}.sql")

    def compare(self, result, machine, checkout):
        return our_format.compare(REPO, result, checkout, self.name, TIMEOUT, lambda e: e.get("machine") == machine)

    def prepare(self, env):
        sf = env.params
        parts = max(1, math.ceil(sf / self.chunk_sf)) if self.chunk_sf else 1
        tables = self.tables()

        def generate(tmp):
            for step in range(parts):
                folder = tmp / f"part{step}"
                folder.mkdir()
                split = f", children={parts}, step={step}" if parts > 1 else ""
                copies = [f"COPY {t} TO {api.sql_string(folder / f'{t}.parquet')} (FORMAT parquet)" for t in tables]
                env.shell("; ".join([f"CALL {self.generator}(sf={sf:.15g}{split})", *copies]), tmp)

        self.folder = env.prepared(f"sf{sf:.15g}-{self.generator_digest(env.prep)}", generate)

    def inputs(self, env):
        return sorted(self.folder.glob("part*/*.parquet"))

    def substitutions(self, env):
        return {t: api.sql_list(sorted(self.folder.glob(f"part*/{t}.parquet"))) for t in self.tables()}
