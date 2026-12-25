#!/usr/bin/env python3
import argparse
import json
import os
import re
import subprocess
import time
from collections import defaultdict
from pathlib import Path

from testlib.bench import render
from testlib.scheduler import BAD

MARKER = "<!-- serenedb-ci-report -->"
HISTORY = re.compile(r"<!-- ci-history:(.*?) -->")
BENCH = "bench"
ORDER = ("perf", "dev", "asan", "tsan", "msan", BENCH)
CHECK_JOBS = {"bugfix": "bugfix"}
COVERAGE_ROWS = 40
UNCOVERED_CHARS = 4000
KEEP_RUNS = 30
GITHUB_FILE_LIMIT = 3000
REPO = os.environ.get("GITHUB_REPOSITORY", "serenedb/serenedb")


def job_keys(job, keys):
    if job in CHECK_JOBS:
        return [k for k in keys if k[2] == CHECK_JOBS[job]]
    config, _, location = job.partition("-")
    arch = {"": "x86_64", "arm64": "aarch64"}.get(location)
    return [k for k in keys if (k[0], k[1]) == (config, arch) and k[2] not in CHECK_JOBS.values()]


def failed_jobs(needs):
    return {job: info.get("result") for job, info in (needs or {}).items()
            if info.get("result") in ("failure", "cancelled")}


def statuses(needs):
    return {"tests": "failure" if failed_jobs(needs).keys() - {BENCH} else "success",
            "bench": "success" if (needs or {}).get(BENCH, {}).get("result") == "success" else "failure"}


def load(results_dir):
    rows = []
    metas = []
    for meta_path in sorted(Path(results_dir).glob("**/meta.json")):
        meta = json.loads(meta_path.read_text())
        metas.append(meta)
        res = meta_path.parent / "results.jsonl"
        if res.is_file():
            for line in res.read_text().splitlines():
                if line.strip():
                    rows.append(json.loads(line))
    return metas, rows


def _label(key):
    config, arch, check = key
    return f"{config}/{arch}" + (f" {check}" if check else "")


def _duration(seconds):
    m, s = divmod(int(seconds), 60)
    h, m = divmod(m, 60)
    return f"{h}h{m:02d}m" if h else f"{m}m{s:02d}s"


def load_coverage(*dirs):
    found = []
    for path in sorted(p for d in dirs if d for p in Path(d).glob("**/coverage-*/summary.txt")):
        details = path.with_name("coverage.json")
        uncovered = json.loads(details.read_text())["uncovered"] if details.is_file() else []
        found.append({"summary": path.read_text().strip(), "uncovered": uncovered})
    return found


def load_bench(*dirs):
    return [json.loads(p.read_text()) for d in dirs if d for p in sorted(Path(d).glob("**/bench/summary.json"))]


def kind_of(path):
    if re.search(r"(^|/)tests?/", path):
        return "tests"
    return "docs" if path.startswith("docs/") or path.endswith(".md") else "code"


def change_size(files):
    size = {kind: {"files": 0, "added": 0, "removed": 0} for kind in ("code", "tests", "docs")}
    for path, added, removed in files:
        row = size[kind_of(path)]
        row["files"] += 1
        row["added"] += added
        row["removed"] += removed
    return size


def load_size(pr):
    out = subprocess.run(["gh", "api", "--paginate", f"repos/{REPO}/pulls/{pr}/files?per_page=100",
                          "--jq", ".[] | [.filename, .additions, .deletions]"],
                         stdout=subprocess.PIPE, text=True, check=True)
    return change_size(json.loads(line) for line in out.stdout.splitlines())


def size_section(size):
    lines = ["**Size of the change**", "", "| | files | added | removed |", "| --- | ---: | ---: | ---: |",
             *(f"| {kind} | {n['files']:,} | {n['added']:,} | {n['removed']:,} |" for kind, n in size.items())]
    if sum(n["files"] for n in size.values()) >= GITHUB_FILE_LIMIT:
        lines.append(f"\nGitHub lists only the first {GITHUB_FILE_LIMIT:,} files.")
    return lines


def bench_warnings(benches, needs=None, limit=5):
    lines = []
    for b in benches:
        for meta in b["metas"]:
            if meta.get("fatal"):
                lines.append(f"{meta['bench']}: {meta['fatal'][:200]}")
                continue
            bad = [r for r in b["rows"] if r["bench"] == meta["bench"] and
                   (render.severity(r) <= render.SEVERITY["differ"] or render.failing(r))]
            if bad:
                kinds = [render.flag(r) if render.flag(r) in ("unclear", "noisy") else "worse" for r in bad]
                counts = ", ".join(f"{kinds.count(k)} {k}" for k in ("worse", "unclear", "noisy") if k in kinds)
                cases = ", ".join(render.brief(r) for r in bad[:limit])
                lines.append(f"{meta['bench']}: {counts} ({cases}{', ...' if len(bad) > limit else ''})")
    job = failed_jobs(needs).get(BENCH)
    if job and not lines:
        lines.append(f"the benchmark job: {job}")
    return lines


def _code(text):
    text = " ".join(text.split())[:80].replace("|", "\\|")
    return f"`{text}`" if text and "`" not in text else text


def budgeted_summary(summary):
    lines = []
    for line in summary.splitlines():
        prefix = "uncovered: "
        if line.startswith(prefix) and len(line) > UNCOVERED_CHARS:
            files = line[len(prefix):].split("  ")
            kept, size = [], len(prefix)
            for f in files:
                if size + len(f) + 2 > UNCOVERED_CHARS:
                    break
                kept.append(f)
                size += len(f) + 2
            line = (prefix + "  ".join(kept) + f"  ... and {len(files) - len(kept)} more files "
                    "(full list: the run's report artifact)")
        lines.append(line)
    return "\n".join(lines)


def uncovered_row(d):
    what = {"line": "line", "function": "function never called",
            "branch": f"branch never {d.get('direction')}",
            "mcdc": f"MC/DC condition {d.get('condition')}"}[d["kind"]]
    code = d.get("condition_source") if d["kind"] == "mcdc" else d.get("source")
    return f"| `{d['file']}:{d['line']}` | {what} | {_code(code or '')} |"


def build_report(metas, rows, needs, run_url, coverage=(), subject="", whole_coverage="", bench=(), size=None):
    by_config = defaultdict(lambda: defaultdict(int))
    longest = defaultdict(float)
    shards = defaultdict(int)
    planned = defaultdict(int)
    plans = defaultdict(set)
    for m in metas:
        key = (m["config"], m["arch"], m.get("check", ""))
        longest[key] = max(longest[key], m["duration"])
        shards[key] += 1
        planned[key] = max(planned[key], int(m["shard"].split("/")[1]))
        plans[key].add(m.get("plan"))
    failures = []
    signatures = defaultdict(set)
    covered_wrappers = {(r["member_of"], r["config"], r["arch"], r.get("check", "")) for r in rows
                        if r.get("member_of") and r["status"] in BAD and r["attempt"] == 0}
    for r in rows:
        if r["attempt"] != 0:
            continue
        key = (r["config"], r["arch"], r.get("check", ""))
        if not r.get("wrapper"):
            by_config[key][r["status"]] += 1
        if r["status"] in BAD:
            if r.get("wrapper") and (r["unit"], *key) in covered_wrappers:
                continue
            failures.append(r)
            if "Sanitizer" in (r.get("signature") or ""):
                signatures[r["signature"]].add(f"{r['config']}/{r['arch']}")
    lines = ["### CI results" + (f" · {subject}" if subject else ""), ""]
    keys = sorted(set(by_config) | set(longest),
                  key=lambda k: (ORDER.index(k[0]) if k[0] in ORDER else 99, k[1], k[2]))
    red = set()
    for key in keys:
        c = by_config[key]
        bad = sum(c[s] for s in BAD)
        missing = planned[key] - shards[key]
        split = len(plans[key]) > 1
        if bad or missing or split:
            red.add(key)
        mark = "❌" if key in red else "✅"
        lines.append(
            f"- {mark} **{_label(key)}**: {c['passed']} passed, {c['failed']} failed, "
            f"{c['flaky']} flaky, {c['stuck']} stuck, {c['crashed']} crashed, {c['skipped']} skipped; "
            f"{shards[key]} of {planned[key]} shards"
            + (f" ({missing} without results)" if missing else "")
            + (" (the shards planned different units, so some ran twice and others not at all)"
               if split else "")
            + f", longest {_duration(longest[key])}")
    failed = failed_jobs(needs)
    for job, result in sorted(failed.items()):
        mine = job_keys(job, keys)
        if not mine:
            tests = job in CHECK_JOBS or job.partition("-")[0] in ORDER
            lines.append(f"- ❌ **{job}**: {result}" + (" before any test result" if tests else ""))
        elif not red.intersection(mine):
            lines.append(f"- ❌ **{job}**: {result} outside the tests")
    tested = [k for k in keys if k[0] != BENCH]
    counts = {s: sum(by_config[k][s] for k in tested) for s in BAD}
    verdict = ("❌ " + (", ".join(f"{n} {s}" for s, n in counts.items() if n) or "failed")
               if red.intersection(tested) or failed.keys() - {BENCH} else "✅")
    if BENCH in failed or any(k[0] == BENCH for k in red):
        verdict += " · benchmarks ❌"
    if size:
        lines += ["", *size_section(size)]
    if coverage:
        lines += ["", "**Coverage of the change**", "", "```", *(budgeted_summary(c["summary"]) for c in coverage),
                  "```"]
        uncovered = [d for c in coverage for d in c["uncovered"]]
        if uncovered:
            lines += ["", f"<details><summary>{len(uncovered)} uncovered</summary>", "",
                      "| where | not covered | code |", "| --- | --- | --- |",
                      *(uncovered_row(d) for d in uncovered[:COVERAGE_ROWS])]
            if len(uncovered) > COVERAGE_ROWS:
                lines.append(f"\n... and {len(uncovered) - COVERAGE_ROWS} more in the "
                             "`coverage.json` of the `coverage-dev-linux-amd64` artifact")
            lines += ["", "</details>"]
    if whole_coverage:
        lines += ["", whole_coverage.rstrip()]
    if bench:
        lines += ["", *render.pr_section(bench)]
        lines.append(f"`gh run download {run_url.rsplit('/', 1)[-1]} -n results-bench-linux-amd64` for "
                     "bench/diff.md, diff.csv, the plans and the profiles")
    if signatures:
        lines += ["", f"**Sanitizer reports** ({len(signatures)})", ""]
        ranked = sorted(signatures.items(), key=lambda kv: (-len(kv[1]), kv[0]))
        for sig, where in ranked[:40]:
            lines.append(f"- `{sig[:200]}` ({', '.join(sorted(where))})")
        if len(ranked) > 40:
            lines.append(f"\n... and {len(ranked) - 40} more in the `report` artifact")
    if failures:
        lines += ["", f"**Failures** ({len(failures)})", "",
                  "| config | status | unit | detail |", "| --- | --- | --- | --- |"]
        for r in sorted(failures, key=lambda r: (r["config"], r["status"], r["unit"]))[:60]:
            detail = r.get("detail") or ""
            if r.get("elsewhere"):
                detail = f"also failed in {r['elsewhere']} · {detail}"
            detail = detail.replace("|", "\\|").replace("\n", " ")[:300]
            lines.append(f"| {r['config']}/{r['arch']} | {r['status']} | `{r['unit']}` | {detail} |")
        if len(failures) > 60:
            lines.append(f"\n... and {len(failures) - 60} more in the `report` artifact")
    lines += ["", f"[Run]({run_url}) · `gh run download {run_url.rsplit('/', 1)[-1]} -n report` "
              "for report.json"]
    summary = {
        "verdict": verdict,
        "configs": {_label(k): dict(by_config[k]) for k in keys},
        "failures": failures,
        "sanitizer_signatures": {k: sorted(v) for k, v in signatures.items()},
        "size": size,
        "coverage": list(coverage),
        "bench": [{"info": b["info"], "metas": b["metas"],
                   "changes": [r for r in b["rows"] if render.severity(r) < render.SEVERITY["same"]]}
                  for b in bench],
    }
    return "\n".join(lines) + "\n", summary


def run_options(inputs):
    opts = sorted(name.lower().replace("_", " ") for name, value in inputs.items()
                  if value is True or value == "true")
    location = {"all": "all architectures", "dev-only": "dev only"}.get(inputs.get("LOCATION"))
    if location:
        opts.append(location)
    config = json.loads(inputs.get("BUILD_CONFIG") or "{}")
    runs = int(config.get("FLAKY_RUNS", 1))
    if runs > 1:
        opts.append(f"flaky check {runs} runs")
    bench = config.get("BENCH")
    only = inputs.get("LOCATION") == "bench-only"
    if bench or only:
        names = "" if not bench or bench is True or bench == "all" else f" {bench}"
        scale = config.get("BENCH_SCALE") or ""
        opts.append(f"benchmarks{names}" + (f" {scale}" if scale not in ("", "ci") else "")
                    + (" only" if only else ""))
    return ", ".join(opts) or "default"


def updated_history(comment, entry):
    found = HISTORY.search(comment or "")
    history = json.loads(found.group(1)) if found else []
    return ([h for h in history if h["run"] != entry["run"]] + [entry])[-KEEP_RUNS:]


def render_comment(report_body, history):
    lines = [MARKER, f"<!-- ci-history:{json.dumps(history, separators=(',', ':'))} -->",
             report_body.rstrip()]
    previous = history[:-1]
    if previous:
        lines += ["", f"<details><summary>Previous runs ({len(previous)})</summary>", "",
                  "| run | commit | options | result | finished |", "| --- | --- | --- | --- | --- |",
                  *(f"| [{h['run']}]({h['url']}) | `{h['sha']}` | {h['options']} | {h['verdict']} | "
                    f"{h['time']} |" for h in reversed(previous)),
                  "", "</details>"]
    return "\n".join(lines) + "\n"


def post_comment(pr, report_body, entry):
    out = subprocess.run(["gh", "api", "--paginate", f"repos/{REPO}/issues/{pr}/comments",
                          "--jq", f'.[] | select(.body | startswith("{MARKER}")) | {{id, body}}'],
                         stdout=subprocess.PIPE, text=True, check=True)
    found = [json.loads(line) for line in out.stdout.splitlines() if line.strip()]
    body = render_comment(report_body, updated_history(found[0]["body"] if found else "", entry))
    if found:
        subprocess.run(["gh", "api", "-X", "PATCH", f"repos/{REPO}/issues/comments/{found[0]['id']}",
                        "-F", "body=@-"], input=body, text=True, check=True, stdout=subprocess.DEVNULL)
    else:
        subprocess.run(["gh", "api", f"repos/{REPO}/issues/{pr}/comments", "-F", "body=@-"],
                       input=body, text=True, check=True, stdout=subprocess.DEVNULL)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--results", required=True)
    ap.add_argument("--coverage", default="")
    ap.add_argument("--whole-coverage", default="",
                    help="the nightly's coverage of the whole system, as Markdown, when it exists")
    ap.add_argument("--bench-warnings", default="",
                    help="write a line per benchmark with worse cases here, for the notification")
    ap.add_argument("--status", default="",
                    help="append tests= and bench= lines here (success or failure): the jobs other than the "
                         "benchmarks, and the benchmarks")
    ap.add_argument("--out", required=True)
    args = ap.parse_args()
    metas, rows = load(args.results)
    needs = json.loads(os.environ.get("NEEDS", "{}") or "{}")
    run_url = os.environ.get("RUN_URL", "")
    sha = os.environ.get("REPORT_SHA", "")[:9]
    options = run_options(json.loads(os.environ.get("REPORT_INPUTS", "{}") or "{}"))
    whole = Path(args.whole_coverage) if args.whole_coverage else None
    bench = load_bench(args.results)
    pr = os.environ.get("PR_NUMBER")
    body, summary = build_report(metas, rows, needs, run_url,
                                 load_coverage(args.coverage),
                                 " · ".join(s for s in (sha and f"`{sha}`", options) if s),
                                 whole.read_text() if whole and whole.is_file() else "", bench,
                                 load_size(pr) if pr else None)
    if args.bench_warnings:
        Path(args.bench_warnings).write_text("".join(f"{line}\n" for line in bench_warnings(bench, needs)))
    if args.status:
        with open(args.status, "a") as fh:
            fh.writelines(f"{key}={value}\n" for key, value in statuses(needs).items())
    Path(args.out).write_text(body)
    Path(args.out).with_suffix(".json").write_text(json.dumps(summary, indent=1))
    step = os.environ.get("GITHUB_STEP_SUMMARY")
    if step:
        with open(step, "a") as fh:
            fh.write(body)
    if pr:
        post_comment(pr, body, {
            "run": run_url.rsplit("/", 1)[-1], "url": run_url, "sha": sha, "options": options,
            "verdict": summary["verdict"], "time": time.strftime("%Y-%m-%d %H:%M UTC", time.gmtime())})
    print(body)


if __name__ == "__main__":
    main()
