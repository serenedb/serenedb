import json
import math
import re

from . import api
from .compare import OURS, query, row, rows, standing

SMOOTH = 0.01
SYSTEM_FIELDS = ("system", "version", "date", "tags")
CASE = re.compile(r"Q\d+")


def timing(entry, i, part):
    t = entry["result"][i]
    if not isinstance(t, list):
        return None
    if part == "cold":
        return t[0] if isinstance(t[0], (int, float)) else None
    hot = [x for x in t[1:] if isinstance(x, (int, float))]
    return min(hot) if hot else None


def cap(entry, part, timeout):
    hot = entry["query_timeout"] if entry.get("query_timeout") is not None else timeout
    return entry["cold_timeout"] if part == "cold" and entry.get("cold_timeout") is not None else hot


def comparison(published, ours, score, timeout):
    entries = published + [{**ours, "system": OURS}]
    if len(entries) == 1:
        return None
    ids = [tag["id"] for tag in ours["query_tags"]]
    parts, per_query = [], []
    for part in ("hot", "cold"):
        times = {e["system"]: {tag["id"]: timing(e, i, part) for i, tag in enumerate(e.get("query_tags") or [])}
                 for e in entries}
        done = {e["system"]: {q: t for q, t in times[e["system"]].items()
                              if t is not None and not 0 < cap(e, part, timeout) <= t} for e in entries}
        fastest = {q: min((t[q] for t in times.values() if t.get(q) is not None), default=None) for q in ids}
        scores, first = [], {}
        for system, finished in done.items():
            logs = [math.log((SMOOTH + finished[q]) / (SMOOTH + fastest[q])) for q in ids
                    if q in finished and fastest[q] is not None]
            scores.append((system, math.exp(sum(logs) / len(logs)) if logs else None))
            first[system] = (-sum(times[system].get(q) is not None for q in ids), -sum(q in finished for q in ids))
        parts.append(standing(scores, part, "x", first))
        for q in ids:
            best = min(((t[q], s) for s, t in done.items() if s != OURS and q in t), default=None)
            if q in done[OURS] and best is not None:
                per_query.append(query(q, part, done[OURS][q], best, SMOOTH))
    return {"score": f"{score} hot ({ours['dataset']})", **parts[0], "parts": parts, "queries": per_query}


def values(entry, timeout):
    found = []
    for i, tag in enumerate(entry.get("query_tags") or []):
        for part in ("hot", "cold"):
            t = timing(entry, i, part)
            if t is not None:
                status = {"status": "timeout"} if 0 < cap(entry, part, timeout) <= t else {}
                found.append(row(tag["id"], part, t, "s", **status))
    found += [row("", "load", entry.get("load_time"), "s"), row("", "size", entry.get("data_size"), "B")]
    return [r for r in found if r["value"] is not None]


def compare(repo, result, checkout, score, timeout, same=lambda entry: True):
    found = checkout(repo, "/*/results/*.json")
    files = {str(p.relative_to(found.path)): json.loads(p.read_text())
             for p in sorted(found.path.glob("*/results/*.json"))}
    files = {key: e for key, e in files.items() if e.get("dataset") == result["dataset"] and same(e)}
    ranked = comparison(list(files.values()), result, score, timeout)
    data = {"systems": {OURS: {"system": OURS}, **{key: {k: e.get(k) for k in SYSTEM_FIELDS}
                                                     for key, e in files.items()}},
            "rows": rows(OURS, values(result, timeout)) + [r for key, e in files.items()
                                                            for r in rows(key, values(e, timeout))]}
    return (ranked and {"source": f"{repo}@{found.revision}", **ranked}), data


def query_sources(checkout, path):
    found = {}
    for n, line in enumerate((checkout / path).read_text().splitlines(), 1):
        head = api.HEADER.match(line.strip())
        if head and CASE.fullmatch(head.group(1)):
            name = head.group(1)
            found[name] = {"path": path, "line": n, "sql": ""}
        elif found and line.strip() and not head:
            found[name]["sql"] = f"{found[name]['sql']} {line.strip()}".strip()
    return found
