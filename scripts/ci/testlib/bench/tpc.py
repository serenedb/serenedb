import math
import re

from . import api

LIMIT = re.compile(r"\blimit\s+\d+", re.IGNORECASE)


class TpcBenchmark(api.SqlBenchmark):
    generator = ""
    queries_dir = ""
    chunk_sf = 0.0
    cost_per_sf = 0.0
    disk_gb_per_sf = (0.0, 0.0)
    scales = {"smoke": 0.01, "ci": 1.0}
    large_scale = "10"
    factor_scale = True
    phases = (("load", ("load.sql",)), ("compact", ("settle.sql",)))

    def scale_cost(self, scale):
        return 300.0 + self.cost_per_sf * self.scale_params(scale)

    def scale_disk(self, scale):
        sf = self.scale_params(scale)
        return tuple(max(0.1, gb * sf) for gb in self.disk_gb_per_sf)

    def tables(self):
        return sorted(set(api.PLACEHOLDER.findall((self.dir / "load.sql").read_text())))

    def cases(self, side):
        cases = []
        for path in sorted((self.root / self.queries_dir).glob("*.sql")):
            sql = api.split_statements(side.read(path))[-1]
            check = "count" if LIMIT.search(sql) else "sorted"
            cases.append(api.Case(f"Q{int(re.sub(r'[^0-9]', '', path.stem)):02d}", sql, check=check))
        return cases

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
                env.shell("; ".join([f"CALL {self.generator}(sf={sf:g}{split})", *copies]), tmp)

        self.folder = env.prepared(f"sf{sf:g}", generate)

    def inputs(self, env):
        return sorted(self.folder.glob("part*/*.parquet"))

    def substitutions(self, env):
        return {t: api.sql_list(sorted(self.folder.glob(f"part*/{t}.parquet"))) for t in self.tables()}
