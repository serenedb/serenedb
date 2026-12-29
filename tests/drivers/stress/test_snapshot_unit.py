import snapshot as snap_mod


def samples(*results):
    pending = list(results)

    def sample():
        return pending.pop(0) if len(pending) > 1 else pending[0]

    return sample


def no_checkpoint():
    pass


def test_files_a_write_out_has_not_published_yet_are_no_orphans():
    sample = samples([("segments", 236)], [("segments", 4)], [])
    assert snap_mod.settled_orphans(sample, no_checkpoint, timeout=5.0, poll=0.0) == []


def test_files_nothing_ever_owns_are_orphans():
    sample = samples([("segments", 3)])
    assert snap_mod.settled_orphans(
        sample, no_checkpoint, timeout=0.05, poll=0.01) == [("segments", 3)]


def test_files_kept_until_the_next_checkpoint_are_no_orphans():
    kept = [("segments", 3)]
    assert snap_mod.settled_orphans(
        lambda: list(kept), kept.clear, timeout=5.0, poll=0.0) == []


def test_a_consistent_store_is_read_once():
    calls = []

    def sample():
        calls.append("sample")
        return []

    assert snap_mod.settled_orphans(
        sample, lambda: calls.append("checkpoint"), timeout=5.0, poll=0.0) == []
    assert calls == ["sample"]
