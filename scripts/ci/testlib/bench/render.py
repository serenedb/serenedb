import csv
import json
import math
from collections import Counter, defaultdict
from pathlib import Path

from . import stats

COLUMNS = ("bench", "scale", "case", "metric", "base", "head", "change", "lo", "hi", "p", "n", "reps", "verdict",
           "first", "loads", "votes", "changes", "steady", "status", "results", "plan", "cpu", "instructions",
           "cycles", "top", "profile", "error", "title")
SEVERITY = {"error": 0, "differ": 1, "slower": 2, "larger": 2, "worse": 2, "unclear": 2, "faster": 3, "smaller": 3,
            "better": 3, "noisy": 4, "redefined": 5, "fixed": 5, "broken": 5, "new": 6, "gone": 6, "same": 7,
            "": 8}
FAILING = stats.WORSE | {"unclear", "noisy"}
PR_ROWS = 25
TITLE = 70
QUERY = 500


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


def failing(row):
    word = flag(row)
    return word in FAILING and not (word == "noisy" and row.get("steady"))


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


def brief(row):
    return " ".join(filter(None, (row["case"], flag(row), row["ratio"] and percent(row["ratio"]))))


def query_cell(row, limit=TITLE):
    text = row["title"] if row["title"] != row["case"] else ""
    text = text.replace("|", "\\|").replace("`", "'")
    if len(text) > limit:
        text = text[:limit - 1] + "..."
    return f"`{text}`" if text else ""


def what(row):
    word = flag(row)
    parts = [word]
    votes = row.get("votes") or []
    if len(votes) > 1:
        numbers = "" if row["kind"] == "quality" else f" ({', '.join(percent(r) for r in row['ratios'])})"
        if word == "unclear":
            parts = [f"unclear: {', '.join(votes)} on {len(votes)} loads{numbers}"]
        elif word in votes:
            agree = votes.count(word)
            share = ("both" if agree == 2 else f"all {agree}") if agree == len(votes) else f"{agree} of {len(votes)}"
            parts = [f"{word} on {share} loads{numbers}"]
    elif word == "noisy" and row.get("steady"):
        parts = ["noisy, same instructions"]
    if row["plan"] == "changed":
        parts.append("plan changed")
    if row["results"] == "differ" and parts[0] != "differ":
        parts.append("results differ")
    if row["reused"]:
        parts.append("reused data")
    return ", ".join(parts)


def case_cell(row):
    metric = "" if row["metric"] in ("time", "size") else f" {row['metric']}"
    return f"{row['case']}{metric}"


def table(rows, two, limit=TITLE, bench=True):
    if two:
        head = ["case", "query", "base", "head", "change (99% interval)", "Δ cpu", "Δ instr", "verdict", "where"]
        align = ["---", "---", "---:", "---:", "---:", "---:", "---:", "---", "---"]
    else:
        head, align = ["case", "query", "median", "n", "notes"], ["---", "---", "---:", "---:", "---"]
    if bench:
        head, align = ["benchmark", *head], ["---", *align]
    lines = [f"| {' | '.join(head)} |", f"| {' | '.join(align)} |"]
    for r in rows:
        if two:
            where = r["top"] or ""
            if r["error"] and flag(r) in ("error", "broken", "fixed"):
                where = r["error"].replace("|", "\\|").replace("\n", " ")[:160]
            cells = [case_cell(r), query_cell(r, limit), value(r["base"], r["kind"]), value(r["head"], r["kind"]),
                     change(r), ratio_cell(r.get("cpu")), ratio_cell(r.get("instructions")), what(r), where]
        else:
            cells = [case_cell(r), query_cell(r, limit), value(r["head"], r["kind"]), str(r["n"]),
                     r["error"] or ("reused data" if r["reused"] else "")]
        if bench:
            cells.insert(0, r["bench"])
        lines.append(f"| {' | '.join(cells)} |")
    return lines


def bench_line(name, rows, meta, two=True):
    timed = [r for r in rows if r["metric"] == "time" and not r.get("setup") and not r["reused"]]
    flags = Counter(flag(r) for r in rows)
    worse = sum(flags[w] for w in stats.WORSE)
    better = sum(flags[b] for b in stats.BETTER)
    mark = ("❌" if meta.get("fatal") or flags["error"] else "📉" if worse or flags["differ"] else
            "⚠️" if any(failing(r) for r in rows) else "✅")
    parts = [f"{worse} slower", f"{better} faster", f"{flags['same']} same"]
    if not two:
        parts = [f"{sum(1 for r in rows if r['n'] and r['metric'] == 'time' and not r.get('setup'))} cases measured"]
    for f in ("unclear", "noisy", "differ", "error", "fixed", "broken", "redefined", "new", "gone"):
        if flags[f]:
            parts.append(f"{flags[f]} {'results differ' if f == 'differ' else f}")
    ratios = [r["ratio"] for r in timed if r["ratio"]]
    same = [abs(r["ratio"] - 1) for r in timed if r["verdict"] == "same" and r["ratio"]]
    tail = []
    checked = sum(1 for r in rows if r.get("loads", 1) > 1)
    if checked:
        tail.append(f"{checked} checked on a fresh load")
    if ratios:
        tail.append(f"geomean {percent(stats.geomean(ratios))}")
    if same:
        tail.append(f"noise ±{sorted(same)[len(same) // 2] * 100:.1f}%")
    if meta.get("huge_pages"):
        tail.append("code on huge pages " + ", ".join(f"{name} {'/'.join(map(str, shares))}%"
                                                      for name, shares in meta["huge_pages"].items()))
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


def header(info, metas=()):
    base, head = info.get("base", {}), info.get("head", {})
    box = info.get("box", {})
    if base:
        text = f"{side_label(head, 'head')} vs {side_label(base, 'base')}"
    else:
        text = f"{side_label(head, 'head')} alone"
    machine = [box.get("host"), box.get("cpu"), box.get("cpus") and f"{box['cpus']} CPUs"]
    if box.get("serened_cpus"):
        machine.append(f"serened on CPUs {box['serened_cpus']}")
    if metas and all(m.get("tuned") for m in metas):
        boost = ", boost off" if all(m.get("boost") == "off" for m in metas) else ""
        machine.append(f"performance governor{boost}, C-states up to C1")
    elif box.get("governor") and box["governor"] != "performance":
        machine.append(f"governor {box['governor']}")
    if box.get("aslr") == "off":
        machine.append("address randomization off")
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


def by_bench(rows):
    grouped = defaultdict(list)
    for r in rows:
        grouped[r["bench"]].append(r)
    return grouped


def overview(rows, metas, info):
    head_text, warnings = header(info, metas)
    lines = [f"**Benchmarks** · {head_text}", ""]
    if warnings:
        lines += [*warnings, ""]
    grouped = by_bench(rows)
    for meta in metas:
        lines.append(bench_line(meta["bench"], grouped.get(meta["bench"], []), meta, compared(meta)))
        busy = meta.get("busy_cpus_max", 0)
        if busy and busy > info.get("quiet_cpus", 1.0):
            lines[-1] += f" · box busy up to {busy:.1f} CPUs"
    return lines


def changes(rows, metas):
    pairs = {m["bench"] for m in metas if compared(m)}
    changed = [r for r in rows if r["bench"] in pairs and severity(r) < SEVERITY["same"]]
    return sorted(changed, key=lambda r: (severity(r), -abs(math.log(r["ratio"])) if r["ratio"] else 0,
                                          r["bench"], r["case"]))


def section(rows, metas, info, limit=PR_ROWS):
    lines = overview(rows, metas, info)
    pairs = {m["bench"] for m in metas if compared(m)}
    alone = [r for r in rows if r["bench"] not in pairs]
    for shown, two in ((changes(rows, metas), True), (alone, False)):
        if shown:
            lines += [""] + table(shown[:limit], two)
            if len(shown) > limit:
                lines.append(f"\n... and {len(shown) - limit} more in `bench/diff.md`")
    return lines


def in_order(rows):
    return sorted(rows, key=lambda r: (not r.get("setup"), "" if r.get("setup") else r["case"]))


def write(out_dir, info):
    out_dir = Path(out_dir)
    rows, metas = load(out_dir)
    with open(out_dir / "diff.csv", "w", newline="") as fh:
        w = csv.writer(fh)
        w.writerow(COLUMNS)
        for r in sorted(rows, key=lambda r: (severity(r), r["bench"], r["case"], r["metric"])):
            w.writerow([_csv(r, c) for c in COLUMNS])
    summary = section(rows, metas, info)
    full = overview(rows, metas, info)
    full[0] = "# " + full[0].replace("**", "")
    changed = changes(rows, metas)
    if changed:
        full += ["", "## Changes", ""] + table(changed, True, QUERY)
    grouped = by_bench(rows)
    for meta in metas:
        mine = grouped.get(meta["bench"])
        if mine:
            full += ["", f"## {meta['bench']} ({meta.get('scale', '')})", ""]
            full += table(in_order(mine), compared(meta), QUERY, bench=False)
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
    if column == "votes":
        return " ".join(row.get("votes") or [])
    if column == "changes":
        return "" if row["kind"] == "quality" else " ".join(f"{r - 1:.6g}" for r in row.get("ratios") or [])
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
