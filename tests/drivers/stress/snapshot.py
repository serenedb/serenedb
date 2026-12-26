import os
import re
import time

import ops

RELKIND_TO_KIND = {
    "r": ops.TABLE,
    "v": ops.VIEW,
    "S": ops.SEQUENCE,
    "i": ops.INDEX,
}

ENTRY_TYPE_TO_KIND = {
    "Table": ops.TABLE,
    "View": ops.VIEW,
    "Sequence": ops.SEQUENCE,
    "Index": ops.INDEX,
    # Neither appears in pg_class, and neither can hold a COMMENT ON token, so
    # sdb_catalog_sets() is the only place they are observable at all. A foreign
    # server also carries an empty schema_name.
    "Tokenizer": ops.TOKENIZER,
    "Foreign Server": ops.SERVER,
    "Database": ops.DATABASE,
}

DEPENDENCY_ENTRY_TYPE = "Dependency"


def generated_name_re(run_tag):
    # The kind letter must cover every family the generator makes: t table,
    # q sequence, v view, i index, d text search dictionary, s foreign server.
    # Engine-derived names (<table>_pkey, <table>_<column>_seq) never match,
    # which is what keeps them out of the ghost check.
    return re.compile(rf"^s{re.escape(run_tag)}_w\d+_(?:t|q|v|i|d|s|b|a)\d+$")


class Snapshot:
    def __init__(self, run_tag):
        self.run_tag = run_tag
        self.pg_objects = {}
        self.pg_tokens = {}
        self.set_objects = {}
        self.set_oids = {}
        self.edges = []
        self.all_oids = set()
        self.epoch = None
        self.orphan_files = []
        self.row_tokens = {}
        self.row_errors = {}
        self.database_count = 1
        self.errors = []

    def is_generated(self, name):
        return bool(generated_name_re(self.run_tag).match(name))


def _rows(conn, sql, params=None):
    with conn.cursor() as cur:
        cur.execute(sql, params or ())
        return cur.fetchall()


def read_row_tokens(conn, keys):
    out = {}
    errors = {}
    for key in keys:
        if key[0] != ops.TABLE:
            continue
        try:
            with conn.cursor() as cur:
                cur.execute(f"SELECT label FROM {key[1]}")
                out[key] = frozenset(
                    r[0] for r in cur.fetchall() if r[0] is not None)
        except Exception as exc:
            errors[key] = f"{type(exc).__name__}: {exc}"
    return out, errors


def take(conn, run_tag, datadir=None, scan_artifacts=False):
    snap = Snapshot(run_tag)
    like = f"s{run_tag}\\_%"

    try:
        for relkind, relname, oid, descr in _rows(conn, """
            SELECT c.relkind, c.relname, c.oid, d.description
            FROM pg_class c
            LEFT JOIN pg_description d ON d.objoid = c.oid AND d.objsubid = 0
            WHERE c.relname LIKE %s
        """, (like,)):
            kind = RELKIND_TO_KIND.get(relkind)
            if kind is None or not snap.is_generated(relname):
                continue
            snap.pg_objects[(kind, relname)] = int(oid)
            snap.pg_tokens[(kind, relname)] = descr
    except Exception as exc:
        snap.errors.append(f"pg_class scan failed: {exc}")

    try:
        for schema, entry_type, name, entry_oid, visible in _rows(conn, """
            SELECT schema_name, entry_type, name, entry_oid, visible
            FROM sdb_catalog_sets()
        """):
            snap.all_oids.add(int(entry_oid))
            if entry_type == DEPENDENCY_ENTRY_TYPE:
                snap.edges.append((int(name), int(entry_oid)))
                continue
            kind = ENTRY_TYPE_TO_KIND.get(entry_type)
            if kind is None or not snap.is_generated(name):
                continue
            snap.set_objects[(kind, name)] = int(entry_oid)
            snap.set_oids.setdefault(int(entry_oid), []).append((kind, name))
    except Exception as exc:
        snap.errors.append(f"sdb_catalog_sets scan failed: {exc}")

    for name in {n for (k, n) in snap.set_objects if k == ops.INDEX}:
        snap.set_objects.pop((ops.TABLE, name), None)

    try:
        rows = _rows(conn, "SELECT count(*) FROM pg_database")
        snap.database_count = int(rows[0][0]) if rows else 1
    except Exception as exc:
        snap.errors.append(f"pg_database count failed: {exc}")

    try:
        rows = _rows(conn, "SELECT catalog_version FROM sdb_deferred_catalog()")
        snap.epoch = int(rows[0][0]) if rows else None
    except Exception as exc:
        snap.errors.append(f"sdb_deferred_catalog failed: {exc}")

    wanted = [k for k in snap.pg_objects if k[0] == ops.TABLE]
    if wanted:
        snap.row_tokens, snap.row_errors = read_row_tokens(conn, wanted)

    if datadir:
        # Artifact reclamation is deferred to a background pool after the commit
        # that decided the drop, so mid-run a just-dropped index legitimately
        # still has its files. Boot's orphan sweep is the real contract, so
        # this only runs where that contract applies: after a restart. Even
        # then the server is still writing out the rows it replayed from the
        # WAL, and a segment's files are on disk before its store owns them;
        # files the last WAL snapshot names stay until the next one, so the scan
        # takes checkpoints while it waits for the counts to agree; an orphan
        # never does.
        if scan_artifacts:
            try:
                snap.orphan_files = settled_orphans(
                    lambda: scan_datadir(datadir, owned_files(conn)),
                    lambda: conn.execute("CHECKPOINT"))
            except Exception as exc:
                snap.errors.append(f"store scan failed: {exc}")
    return snap


ORPHAN_SETTLE_S = 60.0


def settled_orphans(sample, checkpoint, timeout=ORPHAN_SETTLE_S, poll=0.25):
    deadline = time.monotonic() + timeout
    found = sample()
    while found and time.monotonic() < deadline:
        checkpoint()
        time.sleep(poll)
        found = sample()
    return found


SEGMENT_FILE = re.compile(r"[0-9a-f]{16}\.")


def owned_files(conn):
    owned = 0
    for (name,) in _rows(conn, "SELECT datname FROM pg_database"):
        rows = _rows(conn, "SELECT coalesce(sum(value), 0) FROM "
                     f'"{name}".pg_catalog.sdb_metrics WHERE metric = %s',
                     ("num_files",))
        owned += int(rows[0][0])
    return owned


def scan_datadir(datadir, owned):
    store = os.path.join(datadir, "segments")
    if not os.path.isdir(store):
        return []
    files = sum(1 for entry in os.listdir(store) if SEGMENT_FILE.match(entry))
    if files == owned:
        return []
    return [("segments", files - owned)]


def observed_states(snap):
    out = {}
    for key, oid in snap.pg_objects.items():
        token = snap.pg_tokens.get(key)
        out[key] = token if token is not None else _NO_TOKEN
    return out


_NO_TOKEN = "__present_without_token__"
NO_TOKEN = _NO_TOKEN
