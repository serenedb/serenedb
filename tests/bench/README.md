# Benchmarks

- `micro/`: microbenchmarks of single functions, run through `serenedb bench-micro` in a build with `SDB_BENCH_MICRO` ([.claude/rules/cpp.md](../../.claude/rules/cpp.md), "Performance").
- `search-benchmark-game/`: the two tools of the search benchmark game, `search-benchmark-game-build` and `search-benchmark-game-query`: links to `serenedb` in a build with `SDB_BENCH_MICRO`, or standalone executables in an `IRESEARCH_BENCH` build.
- Every directory with a `bench.py`: an end-to-end benchmark the `bench` suite of `scripts/ci/test.py` runs. It names a dataset, how to load it and the cases to time: `clickbench`, `searchbench`, `search-benchmark-game` and `vectorbench`.

## IVF training modes

`serenedb bench-micro ivf_tree_quality` accepts `training=fixed` (default), `training=fresh` or `training=full` for both a tree and `mode=node`. Use `algo=emeans` to compare all three. `fixed` reuses one sample, `fresh` draws a different sample each epoch until the rows are exhausted, and `full` visits all rows per epoch. `fresh` and `full` use plain e-means even with `algo=auto`; they cannot use Lloyd or the pruned algorithms.

For a tree, `sample=F` sets the root sample fraction for `fixed` and `fresh`, and `cell_bytes=B` sets the cell budget. For a single node, `k=K rpc=R` requests `K * R` rows per epoch for `fixed` and `fresh`; `full` ignores `rpc`. Set `rows=N` for all three node runs to evaluate the objective on the same prefix of the base file. Without `rows`, the fixed node reports the objective on its training sample. Node times exclude loading the fixed sample but include reading streaming batches; use tree builds to compare total build cost.

## Running

```bash
scripts/ci/test.py --build-dir build_perf --suite bench --bench-baseline ../main/build_perf
scripts/ci/test.py --build-dir build_perf --suite bench --test 'bench:searchbench:Q4*' --bench-profile
scripts/ci/test.py --build-dir build_perf --suite bench --bench-scale smoke --bench-scale searchbench=1b
```

- Both builds are optimized; a sanitizer or Debug build is refused. CI builds them as the release packages are built, plus frame pointers for the profiles (the `bench` config of `scripts/ci/config.sh`); the same build locally is `cmake --preset bench -DSDB_FRAME_POINTERS=ON -DSDB_REMAP_EXECUTABLE=OFF`, and the `perf` preset links faster and serves for a lead. Without `--bench-baseline` a run measures the one build.
- `serened` runs with `--remap_executable=true`, its machine code copied into huge pages as in a release server; `--bench-profile` restarts it without the copy, which `perf` could not name. The copy gets huge pages only while the machine has free 2 MB blocks, and a machine whose memory is full of page cache has few, so two servers started one after the other can get different shares, and the one with fewer can lose time without running more instructions. So `--bench-drop-caches` also drops the page cache and compacts memory right before the servers restart, the sides take turns restarting first, and each benchmark's line shows the share of each side's code on huge pages for every load, with a note when the sides differ by more than 10 points.
- `serened` starts without address randomization (`setarch -R`) where the machine allows it, so every server lays out its memory the same way; the report's header says so.
- The baseline runs the SQL files of the commit `--bench-base-rev` names, the merge base with `origin/main` by default, so a change to a benchmark's SQL compares each build with the files it was written for.
- `--bench-scale` picks the dataset size of every benchmark or of one: `smoke` checks the plumbing in minutes, `ci` is what CI runs, and `large` is each benchmark's largest (`searchbench=1b`, `clickbench=full`, `vectorbench=10m`). A scale that needs more disk than the work directory has fails before it loads anything; `--bench-sequential` loads and measures the sides one after the other, which needs room for one copy of the data.
- Datasets download once into `--bench-data` (`$SDB_BENCH_DATA`, `/mnt/data/bench` when writable, else `~/.cache/serenedb-bench`). `--bench-reuse` keeps each side's loaded data and reuses it while its binary, scale and SQL stay the same.
- `--bench-arg`, `--bench-base-arg` and `--bench-head-arg` add `serened` flags, so a run can also compare two settings of one build.
- `serened` and the benchmark tools run on the CPUs of one L3 cache and the client on a core of its own, the same CPUs for both sides, so a case does not move between caches from one round to the next (`--no-bench-pin` lifts it; on a machine with one L3 cache only the client's core is left out). `--bench-tune` switches the machine to the performance governor without boost (the `cpufreq/boost` or `intel_pstate/no_turbo` switch, or else each CPU capped at its nominal frequency), so the clock does not follow the temperature, keeps its CPUs out of idle states deeper than C1 and lowers `kernel.perf_event_paranoid` to 2 where it is higher, so `perf` can count and profile the servers, while a benchmark runs, through a privileged container, and restores all of it afterwards: CI does it, elsewhere it is off, since it changes the whole machine.
- A run on a shared machine is a lead, not a result: the machine's load and CPU governor are in the report's header. The **Benchmarks** boxes of a PR run the same comparison on a CI machine the run has to itself while it measures ([.claude/rules/ci.md](../../.claude/rules/ci.md)).

## What a run reports

- Each side loads the dataset into its own server and settles it once the machine is quiet, while the other side's server is stopped, and both servers restart before the cases run. A wait for a quiet machine gives up after `--bench-quiet` seconds (600 in CI), and once one has, the rest of the run measures without waiting; the benchmark's line says how busy the machine was. The load, compaction and index build times and the size on disk are measured once per side; a single sample is called changed only when it moves by 15% and 5 s (5% and 1 MB for sizes).
- Every case first runs once on each side; their rows and their `EXPLAIN` plans are compared, and the plans of a case whose plan changed are kept under `<benchmark>/plans/`.
- Then every case runs once per side and round, the sides alternating and the cases shuffled between rounds. A fast case repeats inside one sample until the sample takes 50 ms. A case whose change looks larger than 3% after `--bench-pairs` rounds runs more rounds, up to `--bench-max-pairs` within `--bench-budget` seconds.
- A sample records the wall time on the client, the server's CPU time and, when the kernel allows (`kernel.perf_event_paranoid` at most 2, which `--bench-tune` sees to), the instructions and cycles of its threads.
- A case is `slower` or `faster` when its median paired change is at least 5% and its 99% interval excludes changes under 3% (signed-rank test, p < 0.01); `same` when the interval stays within ±5%; `noisy` otherwise. A recall is `worse` or `better` when it moves by a point. A case can also be `error` (fails on the build, not on the baseline), `fixed`, `broken` (fails on both), `results differ`, `redefined` (its SQL changed), `new` or `gone`.
- Every `slower`, `faster`, `larger`, `smaller`, `worse`, `better` or `noisy`, setup rows included, goes to a vote of fresh loads: both servers stop, their data is deleted, both sides load again and restart, the other side first on the second load, and the cases still open run their rounds again. The verdict most loads give stands: a second load that agrees settles it, and a third decides when the first two disagree, so a case that is slower on one load and the same on two is `same`. More rounds on the same data cannot do this: two loads of the same data lay it out differently, since the threads of a parallel `INSERT` race for the input, and every round on one load repeats its luck. A case the loads give no majority is `unclear`. The row shows every load's change. `--bench-loads` sets how many loads may vote (default 3; 1 keeps the first load's verdicts, as do `--bench-reuse` and `--bench-sequential` runs).
- A benchmark fails when a case is `slower`, `larger`, `worse` or `noisy` on most loads, `unclear` or `error`; the report is written either way. A `noisy` time whose instruction counts came out the `same` on both sides is reported without failing it, as are `faster`, `results differ` and `plan changed`.
- `--bench-profile` records `perf` profiles of the cases the run measures, `--bench-profile slower` only of the slower ones: `<benchmark>/profiles/<case>/` holds each side's top symbols, folded stacks (an inlined function counts toward its caller) and `perf.data`, and `diff.txt`, the per-symbol change. The symbol that grew most goes into the case's row.
- `out/test/bench/diff.md` has the changes, then a table per benchmark with every case and its query, setup phases first, and a command to reproduce one; it is also the summary of the CI benchmark job. `diff.csv` has the same rows for tools; `summary.md` is the section of the CI report.

## Adding a benchmark

A benchmark is a directory `tests/bench/<name>/` with a `bench.py` that defines one class derived from `testlib.bench.api.SqlBenchmark`, or from `Benchmark` for a tool that is not a server:

```python
from testlib.bench import api


class ClickBench(api.SqlBenchmark):
    name = "clickbench"
    scales = {"smoke": (0,), "ci": tuple(range(0, 100, 10))}
    cost = {"smoke": 300.0, "ci": 1200.0}
    disk_gb = {"smoke": (0.2, 1.0), "ci": (1.5, 8.0)}

    def prepare(self, env):
        for i in env.params:
            env.download(URL.format(i))

    def inputs(self, env):
        return [env.data / "downloads" / f"hits_{i}.parquet" for i in env.params]

    def substitutions(self, env):
        return {"files": api.sql_list(self.inputs(env))}
```

- `scales` maps each scale to the parameters `prepare` reads as `env.params`, and `large_scale` names the one `large` stands for; `cost` is the expected seconds of a run, and `disk_gb` the dataset's size and one side's data, both in GB.
- The benchmark's name goes into `BENCHMARKS` of `.github/workflows/pr-build-trigger.yml`, which gives it a box in the trigger comment.
- `prepare(env)` puts the dataset into the cache: `env.download(url, name, first, last)` fetches a file or a byte range once, resuming a broken download, and `env.prepared(name, build)` runs `build(directory)` once and keeps what it wrote; `env.shell(sql, cwd)` runs SQL in `serenedb shell`, which reads and writes Parquet, CSV and JSON, local or over HTTP.
- `inputs(env)` names the files the timed setup reads. Before each side's setup the runner drops the page cache, so both sides load from a cold disk and neither inherits what the other read: in CI the whole machine's (`--bench-drop-caches`, through a privileged container unless the run is root), elsewhere only these files, sparing the other users of the machine.
- `create.sql` and `load.sql` load the data (timed together as `load`), `settle.sql` flushes and compacts it (timed as `compact`); `phases` names other steps, such as `index.sql`. `{{name}}` in them takes the value `substitutions(env)` gives `name`. Disable background compaction in `CREATE TABLE ... WITH (compaction_interval = 0)` and compact in `settle.sql`, so the layout does not change while the cases run; what still differs between two loads is what the fresh load catches.
- `queries.sql` holds the cases: the comment line right above a statement names the case, as in `-- Q01 task=count`, and its `key=value` words become the case's tags. Statements between the name and the last one are its setup, such as `SET` statements, run before the case is timed. Other comment lines are ignored.
- `check=` in a case's name line says how the two sides' results are compared: `sorted` (the default: the same rows in any order), `ordered`, `count` (the number of rows, for a `LIMIT` that cuts through ties) or `none`.
- The report's query column shows a case's SQL. A benchmark that is not SQL gives its `api.Case` a `title` instead, as `search-benchmark-game` lists the queries of a group; a case whose SQL or title differs between the sides is `redefined`.
- A new benchmark lands with an A/A run, the same build as both sides, at its `ci` scale: no case may come out `slower`, `faster` or with `results differ`.
