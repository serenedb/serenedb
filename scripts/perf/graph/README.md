# Graph benchmarks against other graph engines

Runs a graph benchmark of the bench suite (`graphbench`, `graphalytics`, `gap`, [tests/bench/README.md](../../../tests/bench/README.md)) on SereneDB and on DuckPGQ, Kuzu, LadybugDB, Neo4j with GDS and ArangoDB: the same prepared data, each case in the engine's own language, every engine's rows checked against SereneDB's. It measures the load until queryable, the size on disk, the first run of each case after a restart and its repeated runs.

## Prerequisites

- An optimized serened of the current tree: `cmake --preset perf && ninja -C build_perf serenedb`.
- docker, for Neo4j and ArangoDB; `neo4j:2026.11.0-community` and `arangodb:3.12.14` are pulled on first use. The DuckPGQ and LadybugDB extensions are downloaded on first use.
- systemd with a user session, which caps each engine's memory.
- The engines' Python packages, in a virtual environment of their own:

```bash
python3 -m venv ~/.cache/serenedb-graph-bench/venv
~/.cache/serenedb-graph-bench/venv/bin/pip install -r scripts/perf/graph/requirements.txt
```

## Running

```bash
scripts/perf/graph/run.py graphbench
scripts/perf/graph/run.py graphalytics --engines serenedb,neo4j --scale cit-patents
```

The data is the one `test.py --suite bench` prepares, prepared here when missing. Engines run one after another, each in a process of its own inside a memory-capped scope, its containers capped the same; a killed engine fails alone. The report is printed and saved as `reports/<time>-<benchmark>-<scale>.md`, with every event in `.events.jsonl` beside it and the engines' logs in `<time>-<benchmark>-<scale>-logs/`.

| Option | Default | Meaning |
|---|---|---|
| `--scale` | the benchmark's `ci` scale | a scale of the benchmark |
| `--engines` | all | comma-separated: `serenedb`, `duckpgq`, `kuzu`, `ladybug`, `neo4j`, `arangodb` |
| `--runs` | 5 | repeated runs of a case after its first |
| `--timeout` | 600 | seconds for one case; a case that used them up gets no more repeated runs |
| `--memory` | 32 | GB an engine may use before it is killed |
| `--serened` | `build_perf/bin/serened` | the binary measured |
| `SERENEDB_GRAPH_BENCH_DATA` | `~/.cache/serenedb-graph-bench` | work directories, reports, reference rows |
| `SERENEDB_GRAPH_BENCH_PYTHON` | the virtual environment above | the interpreter the engines run in |

## What is compared

- SereneDB runs the benchmark's own `create.sql`, `load.sql`, `settle.sql` and `queries.sql`. Its rows are the reference, kept per dataset, so a run without SereneDB is checked against its last run.
- The other engines' cases are in `queries/<benchmark>/<engine>.<language>`, under the same case names, with `<engine>.load.<language>` for the engines that load with statements. Neo4j (`neo4j-admin database import` of Parquet) and ArangoDB (`arangoimport` of JSON lines) load from the graph shapes in `schemas.py`; rewriting the Parquet files for them is reported as staging, inside the load time.
- A case is written the way a user of that engine would write it, and enumerates the pattern it names: no closed-form rewrite replaces a path count.
- Rows compare as sets unless the case says `check=ordered`, numbers within a relative 1e-6. **MISMATCH** marks rows that differ.
- An engine whose algorithm is defined differently is not compared on that case: its header carries `check=none note=<why>` and the report marks it †. An engine without the algorithm has `skip=<why>` and shows `n/a`.
- Graphs the benchmark stores in both directions are loaded in both directions everywhere.
- Every engine restarts after its load; a `@prepare` case (a graph projection) runs once after the restart and is reported apart.

## Engines

- **DuckPGQ**: DuckDB 2.0.1 in process with the community extension; `memory_limit` is three quarters of the cap.
- **Kuzu** 0.11.3 and **LadybugDB** 0.23.1: in process, buffer pool three quarters of the cap. LadybugDB's published `algo` extension does not load (it links NetworKit and Arrow libraries it does not ship), so its algorithm cases are `n/a`.
- **Neo4j** 2026.11.0 Community with the GDS its image bundles: heap and page cache a quarter of the cap each, usage reporting off, one Bolt session. Community limits GDS to 4 threads and has no parallel runtime.
- **ArangoDB** 3.12.14: one HTTP connection. It has no graph algorithms since Pregel was removed in 3.12; BFS and SSSP are traversals.

## Caveats

- The machine is shared: the report records the load before each engine. Compare runs only at similar load.
- The page cache is warm for every first run: dropping it needs root.
- The first run of a case follows the earlier cases of the same session, for every engine alike.
