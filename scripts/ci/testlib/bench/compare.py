OURS = "SereneDB (this run)"


def standing(scores, part, unit, first=None):
    first = first or {}
    ranked = sorted((s for s in scores if s[1] is not None), key=lambda s: (first.get(s[0], ()), s[1], s[0] == OURS))
    place = next(i for i, s in enumerate(ranked) if s[0] == OURS) + 1
    leader = next(s for s in ranked if s[0] != OURS)
    return {"part": part, "unit": unit, "place": place, "systems": len(ranked),
            "ours": next(s[1] for s in ranked if s[0] == OURS), "leader": leader[0], "leader_score": leader[1]}


def query(name, part, ours, best, add=0.0):
    return {"query": name, "part": part, "ours": ours, "best": best[0], "best_system": best[1],
            "ratio": (add + ours) / (add + best[0])}


def row(query, part, value, unit, better="lower", **extra):
    return {"query": query, "part": part, "value": value, "unit": unit, "better": better, **extra}


def rows(system, values):
    return [{"system": system, **v} for v in values]
