import subprocess

from testlib.bench import api

DATASETS = "https://datasets.ldbcouncil.org/graphalytics"
READ = "delim = ' ', header = false"


def properties(path, graph):
    values = {}
    for line in path.read_text().splitlines():
        key, sep, value = line.partition("=")
        if sep and not line.startswith("#"):
            values[key.strip().removeprefix(f"graph.{graph}.")] = value.strip()
    return values


class Graphalytics(api.SqlBenchmark):
    name = "graphalytics"
    scales = {"smoke": ("example-directed",), "ci": ("wiki-Talk",), "cit-patents": ("cit-Patents",)}
    large_scale = "cit-patents"
    cost = {"smoke": 300.0, "ci": 1800.0, "cit-patents": 3600.0}
    disk_gb = {"smoke": (0.01, 0.2), "ci": (0.2, 2.0), "cit-patents": (0.5, 6.0)}

    def prepare(self, env):
        (graph,) = env.params
        archive = env.download(f"{DATASETS}/{graph}.tar.zst")

        def build(tmp):
            names = [f"{graph}.properties", f"{graph}.v", f"{graph}.e"]
            subprocess.run(["tar", "--zstd", "-xf", str(archive), "-C", str(tmp), *names], check=True)
            weighted = "weight" in properties(tmp / names[0], graph).get("edge-properties.names", "")
            columns = "'src': 'BIGINT', 'dst': 'BIGINT'" + (", 'weight': 'DOUBLE'" if weighted else "")
            weight = "weight" if weighted else "CAST(1 + hash(src, dst) % 255 AS DOUBLE)"
            env.shell(f"COPY (SELECT id FROM read_csv('{names[1]}', {READ}, columns = {{'id': 'BIGINT'}})) "
                      f"TO 'vertices.parquet' (FORMAT parquet); "
                      f"COPY (SELECT src, dst, {weight} AS weight FROM read_csv('{names[2]}', {READ}, "
                      f"columns = {{{columns}}})) TO 'edges.parquet' (FORMAT parquet)", tmp)
            for name in names[1:]:
                (tmp / name).unlink()

        self.folder = env.prepared(f"{graph}_{api.file_digest(__file__)[:12]}", build)
        self.graph = properties(self.folder / f"{graph}.properties", graph)

    def inputs(self, env):
        return (self.folder / "vertices.parquet", self.folder / "edges.parquet")

    def substitutions(self, env):
        return {
            "vertices": api.sql_string(self.folder / "vertices.parquet"),
            "edges": api.sql_string(self.folder / "edges.parquet"),
            "directed": self.graph["directed"],
        }

    def parameters(self, env):
        graph = self.graph
        return {
            "bfs_source": graph["bfs.source-vertex"],
            "sssp_source": graph.get("sssp.source-vertex", graph["bfs.source-vertex"]),
            "pr_damping": graph["pr.damping-factor"],
            "pr_iterations": graph["pr.num-iterations"],
            "cdlp_iterations": graph["cdlp.max-iterations"],
        }
