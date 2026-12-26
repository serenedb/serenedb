import snapshot as snap_mod


def samples(*results):
    pending = list(results)

    def sample():
        return pending.pop(0) if len(pending) > 1 else pending[0]

    return sample


def test_files_a_write_out_has_not_published_yet_are_no_orphans():
    sample = samples([("segments", 236)], [("segments", 4)], [])
    assert snap_mod.settled_orphans(sample, timeout=5.0, poll=0.0) == []


def test_files_nothing_ever_owns_are_orphans():
    sample = samples([("segments", 3)])
    assert snap_mod.settled_orphans(sample, timeout=0.05, poll=0.01) == [("segments", 3)]


def test_a_consistent_store_is_read_once():
    calls = []

    def sample():
        calls.append(1)
        return []

    assert snap_mod.settled_orphans(sample, timeout=5.0, poll=0.0) == []
    assert len(calls) == 1
