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

IDENTITY_CATALOGS = {
    ops.TOKENIZER: "SELECT dictname, oid FROM pg_ts_dict",
    ops.SERVER: "SELECT srvname, oid FROM pg_foreign_server",
    ops.DATABASE: "SELECT datname, oid FROM pg_database",
}

DEFINITIONS = ("sdb_tables", "sdb_views", "sdb_indexes", "sdb_sequences")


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
        self.named_oids = {}
        self.identities = {}
        self.lost_references = []
        self.orphan_files = []
        self.row_tokens = {}
        self.row_errors = {}
        self.errors = []

    def is_generated(self, name):
        return bool(generated_name_re(self.run_tag).match(name))

    def oids(self):
        return self.pg_objects | self.identities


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


def lost_references(conn, oids):
    defined = {}
    for dependent, referenced in _rows(
            conn, "SELECT objid, refobjid FROM pg_depend"):
        if int(referenced) in oids:
            defined.setdefault(int(referenced), set()).add(int(dependent))
    lost = []
    for referenced, dependents in defined.items():
        kept = {int(row[0]) for row in _rows(
            conn, f"SELECT objid FROM pg_depend WHERE refobjid = {referenced}")}
        lost += [(dependent, referenced)
                 for dependent in sorted(dependents - kept)]
    return lost


def take(conn, run_tag, datadir=None, scan_artifacts=False):
    snap = Snapshot(run_tag)
    like = f"s{run_tag}\\_%"

    try:
        for relkind, relname, oid, named, descr in _rows(conn, """
            SELECT c.relkind, c.relname, c.oid,
                   to_regclass(format('%%I.%%I', n.nspname, c.relname))::oid,
                   d.description
            FROM pg_class c
            JOIN pg_namespace n ON n.oid = c.relnamespace
            LEFT JOIN pg_description d ON d.objoid = c.oid AND d.objsubid = 0
            WHERE c.relname LIKE %s
        """, (like,)):
            kind = RELKIND_TO_KIND.get(relkind)
            if kind is None or not snap.is_generated(relname):
                continue
            snap.pg_objects[(kind, relname)] = int(oid)
            snap.pg_tokens[(kind, relname)] = descr
            if named is not None:
                snap.named_oids[(kind, relname)] = int(named)
    except Exception as exc:
        snap.errors.append(f"pg_class scan failed: {exc}")

    for kind, query in IDENTITY_CATALOGS.items():
        try:
            for name, oid in _rows(conn, query):
                if snap.is_generated(name):
                    snap.identities[(kind, name)] = int(oid)
        except Exception as exc:
            snap.errors.append(f"{kind} scan failed: {exc}")

    try:
        snap.lost_references = lost_references(
            conn, set(snap.oids().values()))
    except Exception as exc:
        snap.errors.append(f"pg_depend scan failed: {exc}")

    for listing in DEFINITIONS:
        try:
            _rows(conn, f"SELECT count(sql) FROM {listing}()")
        except Exception as exc:
            snap.errors.append(f"{listing}() failed: {exc}")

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
