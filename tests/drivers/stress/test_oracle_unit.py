import pytest

import ops
import oracle
import snapshot as snap_mod
from model import Model, Outcome

RUN_TAG = "abcd"
T1 = (ops.TABLE, "sabcd_w0_t1")
T2 = (ops.TABLE, "sabcd_w0_t2")
S1 = (ops.SERVER, "sabcd_w0_s1")


def snap(pg=None, tokens=None):
    s = snap_mod.Snapshot(RUN_TAG)
    s.pg_objects = dict(pg or {})
    s.named_oids = dict(s.pg_objects)
    s.pg_tokens = dict(tokens or {})
    return s


def healthy():
    m = Model()
    m.declare_owned(T1)
    m.apply_create(T1, "tok1", Outcome.COMMITTED)
    s = snap(pg={T1: 100}, tokens={T1: "tok1"})
    return m, s


def kinds(findings):
    return sorted(f["kind"] for f in findings)


def run(models, s):
    return oracle.run_all(models, s, oracle.OidRegistry())


def test_a_healthy_snapshot_produces_no_findings():
    m, s = healthy()
    assert run([m], s) == []


def test_mutant_committed_object_vanished():
    m, s = healthy()
    s.pg_objects.pop(T1)
    s.pg_tokens.pop(T1)
    assert "model_disagreement_missing" in kinds(run([m], s))


def test_mutant_dropped_object_still_present():
    m = Model()
    m.declare_owned(T1)
    m.apply_create(T1, "tok1", Outcome.COMMITTED)
    m.collapse({T1: "tok1"})
    m.apply_drop(T1, Outcome.COMMITTED)
    s = snap(pg={T1: 100}, tokens={T1: "tok1"})
    assert "model_disagreement_unexpected_present" in kinds(run([m], s))


def test_mutant_content_token_rewritten_behind_the_model():
    m, s = healthy()
    s.pg_tokens[T1] = "someone_elses_token"
    got = kinds(run([m], s))
    assert "model_disagreement_wrong_content" in got, (
        "the oracle must notice a same-named object with the wrong content token, "
        "or drop-then-recreate is indistinguishable from survival"
    )


def test_mutant_ghost_entry_no_worker_created():
    m, s = healthy()
    s.pg_objects[T2] = 200
    s.named_oids[T2] = 200
    assert kinds(run([m], s)) == ["ghost_entry"]


def test_mutant_ghost_of_a_kind_that_pg_class_does_not_hold():
    m, s = healthy()
    s.identities[S1] = 300
    assert kinds(run([m], s)) == ["ghost_entry"]


def test_mutant_name_leads_nowhere():
    m, s = healthy()
    s.named_oids.pop(T1)
    assert kinds(run([m], s)) == ["name_not_found"]


def test_mutant_name_leads_to_another_object():
    m, s = healthy()
    s.named_oids[T1] = 999
    assert kinds(run([m], s)) == ["oid_mismatch"]


def test_mutant_reference_without_its_dependent():
    m, s = healthy()
    s.lost_references = [(54321, 100)]
    assert kinds(run([m], s)) == ["lost_reference"]


def test_mutant_orphan_artifact_on_disk():
    m, s = healthy()
    s.orphan_files = [("segments", 3)]
    assert "orphan_artifact" in kinds(run([m], s))


def test_mutant_reissued_oid_is_detected_across_snapshots():
    reg = oracle.OidRegistry()
    m, s = healthy()
    assert reg.check(s) == []
    s2 = snap(pg={T2: 100}, tokens={T2: "tok2"})
    got = sorted(f["kind"] for f in reg.check(s2))
    assert "oid_reused" in got, "ids are never reused, so a reappearing oid is a finding"


def test_mutant_snapshot_query_failure_is_surfaced_not_swallowed():
    m, s = healthy()
    s.errors.append("sdb_views() failed: boom")
    assert "oracle_query_failed" in kinds(run([m], s))


def test_engine_derived_names_are_out_of_scope():
    m, s = healthy()
    s.pg_objects[(ops.INDEX, "sabcd_w0_t1_pkey")] = 600
    assert run([m], s) == [], (
        "no worker makes *_pkey indexes itself; only generator-shaped names may "
        "be asserted on"
    )


def test_mutant_rows_lost_behind_the_models_back():
    from model import Present
    m = Model()
    m.declare_owned(T1)
    m.apply_create(T1, "tok1", Outcome.COMMITTED, rows={"r1", "r2", "r3"})
    s = snap(pg={T1: 100}, tokens={T1: "tok1"})
    s.row_tokens = {T1: frozenset({"r1", "r2"})}
    got = kinds(run([m], s))
    assert "model_disagreement_wrong_rows" in got, (
        "a definition that survived a crash while its rows did not is the "
        "post-flush-window assertion; it must not pass as healthy"
    )


def test_mutant_rows_gained_behind_the_models_back():
    m = Model()
    m.declare_owned(T1)
    m.apply_create(T1, "tok1", Outcome.COMMITTED, rows={"r1"})
    s = snap(pg={T1: 100}, tokens={T1: "tok1"})
    s.row_tokens = {T1: frozenset({"r1", "r_ghost"})}
    assert "model_disagreement_wrong_rows" in kinds(run([m], s))


def test_matching_rows_are_not_a_finding():
    m = Model()
    m.declare_owned(T1)
    m.apply_create(T1, "tok1", Outcome.COMMITTED, rows={"r1", "r2"})
    s = snap(pg={T1: 100}, tokens={T1: "tok1"})
    s.row_tokens = {T1: frozenset({"r1", "r2"})}
    assert run([m], s) == []


def test_a_table_whose_rows_cannot_be_read_is_unreadable_not_empty():
    m = Model()
    m.declare_owned(T1)
    m.apply_create(T1, "tok1", Outcome.COMMITTED, rows={"r1", "r2"})
    s = snap(pg={T1: 100}, tokens={T1: "tok1"})
    s.row_errors = {T1: "OperationalError: the read failed"}
    assert kinds(run([m], s)) == ["table_unreadable"]
    s.row_errors = {}
    s.row_tokens = {T1: frozenset({"r1", "r2"})}
    assert run([m], s) == []


def test_dropping_a_view_must_cascade_its_inverted_index_in_the_model():
    import ops
    import scenarios
    from ops import NameGen
    from rng import derive

    st = scenarios.WorkerState(NameGen("ab", 0),
                               env={"iceberg_fixtures": ["/x/plain_v1"]})
    view = ops.key_of(ops.VIEW, "sab_w0_v1")
    idx = ops.key_of(ops.INDEX, "sab_w0_i1")
    st.views = [view]
    st.indexes = [idx]
    st.parent = {idx: view}

    op = scenarios._build(derive(1, 0), st, "drop_view")
    assert idx in op.cascade, (
        "DROP VIEW silently removes inverted indexes over that view; a model that "
        "does not cascade them reports a vanished private key on every later op"
    )
