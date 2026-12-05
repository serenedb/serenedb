import csv
import json
import math
from collections import Counter, defaultdict
from pathlib import Path

from . import stats

COLUMNS = ("bench", "scale", "case", "metric", "base", "head", "change", "lo", "hi", "p", "n", "reps", "verdict",
           "status", "results", "plan", "cpu", "instructions", "cycles", "top", "profile", "error", "title")
SEVERITY = {"error": 0, "differ": 1, "slower": 2, "larger": 2, "worse": 2, "faster": 3, "smaller": 3,
            "better": 3, "noisy": 4, "redefined": 5, "fixed": 5, "broken": 5, "new": 6, "gone": 6, "same": 7,
            "": 8}
PR_ROWS = 25
TITLE = 70


def load(out_dir):
    rows, metas = [], []
    for path in sorted(Path(out_dir).glob("*/cases.jsonl")):
        rows += [json.loads(line) for line in path.read_text().splitlines() if line.strip()]
        meta = path.with_name("info.json")
        if meta.is_file():
            metas.append(json.loads(meta.read_text()))
    return rows, metas


def flag(row):
    if row["status"] in ("error", "broken", "fixed", "new", "gone", "redefined"):
        return row["status"]
    if row["results"] == "differ":
        return "differ"
    if not row["verdict"] and row["base"] is None:
        return ""
    return row["verdict"] or "same"


def severity(row):
    return SEVERITY.get(flag(row), 8)


def value(v, kind):
    if v is None or (isinstance(v, float) and math.isnan(v)):
        return ""
    if kind == "size":
        for unit, scale in (("GB", 1 << 30), ("MB", 1 << 20), ("KB", 1 << 10)):
            if v >= scale:
                return f"{v / scale:.2f} {unit}"
        return f"{int(v)} B"
    if kind == "quality":
        return f"{v:.4f}"
    if v >= 100:
        return f"{v:.0f} s"
    if v >= 1:
        return f"{v:.2f} s"
    if v >= 1e-3:
        return f"{v * 1e3:.1f} ms"
    return f"{v * 1e6:.0f} µs"


def percent(ratio):
    return f"{(ratio - 1) * 100:+.1f}%"


def change(row):
    if row["ratio"] is None:
        return ""
    if row["kind"] == "quality":
        return f"{row['head'] - row['base']:+.4f}"
    text = percent(row["ratio"])
    if row["n"] and row["n"] > 1 and row["lo"] is not None and row["lo"] != row["hi"]:
        text += f" ({percent(row['lo'])}...{percent(row['hi'])})"
    return text


def ratio_cell(r):
    return percent(r) if r else ""


def title(row, limit=TITLE):
    text = row["title"] if row["title"] != row["case"] else ""
    text = text.replace("|", "\\|").replace("`", "'")
    if len(text) > limit:
        text = text[:limit - 1] + "..."
    return f" `{text}`" if text else ""


def what(row):
    parts = [flag(row)]
    if row["plan"] == "changed":
        parts.append("plan changed")
    if row["results"] == "differ" and parts[0] != "differ":
        parts.append("results differ")
    if row["reused"]:
        parts.append("reused data")
    return ", ".join(parts)


def case_cell(row, limit=TITLE):
    metric = "" if row["metric"] in ("time", "size") else f" {row['metric']}"
    return f"{row['case']}{metric}{title(row, limit)}"


def table(rows, two, limit=TITLE):
    if not two:
        lines = ["| benchmark | case | median | n | notes |", "| --- | --- | ---: | ---: | --- |"]
        for r in rows:
            notes = r["error"] or ("reused data" if r["reused"] else "")
            lines.append(f"| {r['bench']} | {case_cell(r, limit)} | {value(r['head'], r['kind'])} | {r['n']} | "
                         f"{notes} |")
        return lines
    lines = ["| benchmark | case | base | head | change (99% interval) | Δ cpu | Δ instr | verdict | where |",
             "| --- | --- | ---: | ---: | ---: | ---: | ---: | --- | --- |"]
    for r in rows:
        where = r["top"] or ""
        if r["error"] and flag(r) in ("error", "broken", "fixed"):
            where = r["error"].replace("|", "\\|").replace("\n", " ")[:160]
        lines.append(f"| {r['bench']} | {case_cell(r, limit)} | {value(r['base'], r['kind'])} | "
                     f"{value(r['head'], r['kind'])} | {change(r)} | {ratio_cell(r.get('cpu'))} | "
                     f"{ratio_cell(r.get('instructions'))} | {what(r)} | {where} |")
    return lines


def bench_line(name, rows, meta, two=True):
    timed = [r for r in rows if r["metric"] == "time" and not r.get("setup") and not r["reused"]]
    flags = Counter(flag(r) for r in rows)
    worse = sum(flags[w] for w in stats.WORSE)
    better = sum(flags[b] for b in stats.BETTER)
    mark = "❌" if meta.get("fatal") or flags["error"] else "📉" if worse or flags["differ"] else "✅"
    parts = [f"{worse} slower", f"{better} faster", f"{flags['same']} same"]
    if not two:
        parts = [f"{sum(1 for r in rows if r['n'] and r['metric'] == 'time' and not r.get('setup'))} cases measured"]
    for f in ("noisy", "differ", "error", "fixed", "broken", "redefined", "new", "gone"):
        if flags[f]:
            parts.append(f"{flags[f]} {'results differ' if f == 'differ' else f}")
    ratios = [r["ratio"] for r in timed if r["ratio"]]
    same = [abs(r["ratio"] - 1) for r in timed if r["verdict"] == "same" and r["ratio"]]
    tail = []
    if ratios:
        tail.append(f"geomean {percent(stats.geomean(ratios))}")
    if same:
        tail.append(f"noise ±{sorted(same)[len(same) // 2] * 100:.1f}%")
    if meta.get("fatal"):
        return f"- ❌ **{name}** ({meta.get('scale', '')}): {meta['fatal']}"
    text = f"- {mark} **{name}** ({meta.get('scale', '')}): " + ", ".join(parts)
    if tail:
        text += " · " + ", ".join(tail)
    if meta.get("notes"):
        text += " · " + "; ".join(meta["notes"])
    return text


def side_label(side, default):
    label = side.get("label") or default
    return f"`{label}`" + "".join(f" `{a}`" for a in side.get("args", ()))


def header(info):
    base, head = info.get("base", {}), info.get("head", {})
    box = info.get("box", {})
    if base:
        text = f"{side_label(head, 'head')} vs {side_label(base, 'base')}"
    else:
        text = f"{side_label(head, 'head')} alone"
    machine = [box.get("host"), box.get("cpu"), box.get("cpus") and f"{box['cpus']} CPUs"]
    if box.get("governor") and box["governor"] != "performance":
        machine.append(f"governor {box['governor']}")
    if any(machine):
        text += " · " + ", ".join(m for m in machine if m)
    warnings = []
    if base and base.get("compiler") and head.get("compiler") and base["compiler"] != head["compiler"]:
        warnings.append(f"⚠️ built by different compilers ({base['compiler']} vs {head['compiler']})")
    for side in (head, base):
        if side.get("warning"):
            warnings.append(f"⚠️ {side['warning']}")
    return text, warnings


def compared(meta):
    return len(meta.get("sides", ())) == 2


def section(rows, metas, info, limit=PR_ROWS, all_rows=False):
    head_text, warnings = header(info)
    lines = [f"**Benchmarks** · {head_text}", ""]
    if warnings:
        lines += [*warnings, ""]
    by_bench = defaultdict(list)
    for r in rows:
        by_bench[r["bench"]].append(r)
    for meta in metas:
        lines.append(bench_line(meta["bench"], by_bench.get(meta["bench"], []), meta, compared(meta)))
        busy = meta.get("busy_cpus_max", 0)
        if busy and busy > info.get("quiet_cpus", 1.0):
            lines[-1] += f" · box busy up to {busy:.1f} CPUs"
    pairs = {m["bench"] for m in metas if compared(m)}
    changed = [r for r in rows if r["bench"] in pairs and (all_rows or severity(r) < SEVERITY["same"])]
    changed = sorted(changed, key=lambda r: (severity(r), -abs(math.log(r["ratio"])) if r["ratio"] else 0,
                                             r["bench"], r["case"]))
    alone = [r for r in rows if r["bench"] not in pairs]
    width = TITLE if limit else 200
    for shown, two in ((changed, True), (alone, False)):
        if shown:
            lines += [""] + table(shown[:limit] if limit else shown, two, width)
            if limit and len(shown) > limit:
                lines.append(f"\n... and {len(shown) - limit} more in `bench/diff.md`")
    return lines


def write(out_dir, info):
    out_dir = Path(out_dir)
    rows, metas = load(out_dir)
    with open(out_dir / "diff.csv", "w", newline="") as fh:
        w = csv.writer(fh)
        w.writerow(COLUMNS)
        for r in sorted(rows, key=lambda r: (severity(r), r["bench"], r["case"], r["metric"])):
            w.writerow([_csv(r, c) for c in COLUMNS])
    summary = section(rows, metas, info)
    full = ["# " + summary[0].removeprefix("**Benchmarks** · ").strip(), *summary[1:]]
    pairs = {m["bench"] for m in metas if compared(m)}
    every = sorted((r for r in rows if r["bench"] in pairs), key=lambda r: (r["bench"], severity(r), r["case"]))
    if every:
        full += ["", "## Every case", ""] + table(every, True, 200)
    repro = info.get("repro")
    if repro:
        full += ["", "## Reproduce", "", "```", repro, "```"]
    (out_dir / "diff.md").write_text("\n".join(full) + "\n")
    (out_dir / "summary.md").write_text("\n".join(summary) + "\n")
    (out_dir / "summary.json").write_text(json.dumps({"info": info, "metas": metas, "rows": rows}))
    return "\n".join(summary)


def _csv(row, column):
    if column == "change":
        return "" if row["ratio"] is None else (
            f"{row['head'] - row['base']:.6g}" if row["kind"] == "quality" else f"{row['ratio'] - 1:.6g}")
    if column in ("lo", "hi"):
        v = row[column]
        return "" if v is None else (f"{v:.6g}" if row["kind"] == "quality" else f"{v - 1:.6g}")
    if column == "verdict":
        return flag(row)
    v = row.get(column)
    if v is None:
        return ""
    if isinstance(v, float):
        return f"{v - 1:.6g}" if column in ("cpu", "instructions", "cycles") else f"{v:.6g}"
    return v


def pr_section(summaries, limit=PR_ROWS):
    lines = []
    for s in summaries:
        lines += section(s["rows"], s["metas"], s["info"], limit) + [""]
    return lines
