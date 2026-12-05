---
name: bench
description: Benchmark a SereneDB change end to end against main (clickbench, searchbench, search-benchmark-game, vectorbench) - compare two builds, profile a slow case, or read a CI Benchmarks report. Use when asked whether a change makes something faster or slower, to profile a query on a real workload, or to look into a benchmark regression.
---

# Benchmarking a change

Read `tests/bench/README.md` first, and `.claude/rules/ci.md` for a CI run.

- Benchmarks run locally only when the user asks; otherwise tick the **Benchmarks** boxes on the PR, whose run has a CI machine to itself while it measures.
- Both builds are optimized the same way, never `build/` or a sanitizer tree: `cmake --preset bench -DSDB_FRAME_POINTERS=ON -DSDB_REMAP_EXECUTABLE=OFF` matches CI, `cmake --preset perf` links faster for a lead. The baseline is the merge base: build it in a worktree (`git worktree add ../<repo>-base $(git merge-base origin/main HEAD)`, same preset there), or reuse such a build of that commit.
- Start with `--bench-scale smoke` to check the plumbing, then the default scale. Pick what you need with `--test 'bench:<name>'` or `'bench:<name>:<case glob>'`.
- Read `out/test/bench/diff.md`: `results differ`, `plan changed` and `error` first, they explain most changes; `slower` and `faster` are what most of up to three loads of both sides gave, and the row lists every load's change; `unclear` means the loads gave no majority, so the change came from how each load laid out the data or from one server process, not from the code, and more rounds would not settle it; `noisy` means the machine was too loud to tell, so rerun that case alone with `--bench-pairs 15`. `slower`, `unclear` and `noisy` fail the benchmark, except a `noisy` time whose instruction counts stayed the `same`. Compare Δ time with Δ cpu and Δ instr: more instructions means more work, flat instructions with more time means waiting, memory or lost parallelism.
- For a slower case: `--test 'bench:<name>:<case>' --bench-profile`, then `profiles/<case>/diff.txt` (per-symbol change, base to head), each side's `.txt` and `.folded`, and `plans/<case>.diff` when the plan changed.
- Before trusting a local number, check the header's load and governor and `top -b -n 2 -d 1 -o %CPU`; a lead from a shared machine is confirmed by the PR's Benchmarks run. Load and compaction times are single samples: locally only the benchmark's inputs are evicted before each side's setup, and `--bench-drop-caches` drops the whole page cache as CI does, which slows everyone else on a shared machine, so use it only on one of your own.
- A CI run: `gh run download <id> -n results-bench-linux-amd64`; `scripts/ci/ci.py bench-history <name> <case>` shows a case over time.
- Report what ran: both builds, the scale, the diff lines that changed, and where the profile points.
