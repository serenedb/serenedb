import snapshot as snap_mod
from model import ABSENT, Present


class OidRegistry:
    def __init__(self):
        self._seen = {}
        self._per_incarnation = {}

    def check_identity(self, models, snap):
        findings = []
        oids = snap.oids()
        for model in models:
            for key in model.owned_keys():
                oid = oids.get(key)
                if oid is None:
                    continue
                gen = model.incarnation(key)
                prev = self._per_incarnation.get((key, gen))
                if prev is not None and prev != oid:
                    findings.append({
                        "kind": "oid_changed_within_one_incarnation",
                        "key": list(key),
                        "detail": f"oid moved {prev} -> {oid} without the object being "
                                  f"dropped and recreated; for a kind with no COMMENT "
                                  f"token this is the only identity signal there is",
                        "candidates": None, "observed": oid,
                    })
                self._per_incarnation[(key, gen)] = oid
        return findings

    def check(self, snap):
        findings = []
        for key, oid in snap.oids().items():
            prev = self._seen.get(oid)
            if prev is not None and prev != key:
                findings.append({
                    "kind": "oid_reused",
                    "key": list(key),
                    "detail": f"oid {oid} previously named {prev}; ids are never reused",
                    "candidates": None,
                    "observed": oid,
                })
            self._seen[oid] = key
        return findings


def check_models(models, snap):
    observed = {}
    for key, oid in snap.pg_objects.items():
        token = snap.pg_tokens.get(key)
        token = token if token is not None else snap_mod.NO_TOKEN
        rows = snap.row_tokens.get(key, frozenset())
        observed[key] = Present(token, rows)
    # A dictionary, a server or a database is made without a token, so only its
    # presence is asserted; check_identity covers what it is.
    for key in snap.identities:
        observed[key] = Present(None)
    findings = [{
        "kind": "table_unreadable",
        "key": list(key),
        "detail": f"reading its rows failed: {error}",
        "candidates": None, "observed": None,
    } for key, error in snap.row_errors.items()]
    for model in models:
        for f in model.collapse(observed, unread=snap.row_errors):
            findings.append(f.as_dict())
    return findings


def check_ghosts(models, snap):
    known = set()
    for model in models:
        known |= set(model.owned_keys())
        known |= model.shared_keys()
    return [{
        "kind": "ghost_entry",
        "key": list(key),
        "detail": "the catalog holds a generated name no worker model created",
        "candidates": None,
        "observed": oid,
    } for key, oid in snap.oids().items()
        if key not in known and snap.is_generated(key[1])]


def check_names(snap):
    findings = []
    for key, oid in snap.pg_objects.items():
        if not snap.is_generated(key[1]):
            continue
        named = snap.named_oids.get(key)
        if named is None:
            findings.append({
                "kind": "name_not_found",
                "key": list(key),
                "detail": "pg_class holds it, but a lookup by its name finds nothing",
                "candidates": None, "observed": oid,
            })
        elif named != oid:
            findings.append({
                "kind": "oid_mismatch",
                "key": list(key),
                "detail": f"pg_class oid {oid}, but its name leads to {named}",
                "candidates": None, "observed": named,
            })
    return findings


def check_references(snap):
    return [{
        "kind": "lost_reference",
        "key": None,
        "detail": f"the definition of {dependent} refers to {referenced}, but "
                  f"{referenced} has no such dependent, so a DROP misses it",
        "candidates": None, "observed": dependent,
    } for dependent, referenced in snap.lost_references]


def check_orphan_files(snap):
    return [{
        "kind": "orphan_artifact",
        "key": None,
        "detail": f"{where} holds {entry} more segment files than the live "
                  "tables and indexes own",
        "candidates": None, "observed": entry,
    } for where, entry in snap.orphan_files]


def run_all(models, snap, oid_registry):
    findings = []
    findings += [{"kind": "oracle_query_failed", "key": None, "detail": e,
                  "candidates": None, "observed": None} for e in snap.errors]
    findings += check_models(models, snap)
    findings += check_ghosts(models, snap)
    findings += check_names(snap)
    findings += check_references(snap)
    findings += check_orphan_files(snap)
    findings += oid_registry.check(snap)
    findings += oid_registry.check_identity(models, snap)
    return findings
