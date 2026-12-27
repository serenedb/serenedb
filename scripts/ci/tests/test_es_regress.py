import hashlib
import io
import json
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "scripts" / "ci"), str(ROOT / "tests" / "drivers" / "harness"),
                str(ROOT / "tests" / "pg_regress"), str(ROOT / "tests" / "es_regress")]

import ci
import compare
from testlib import cli
from testlib.scheduler import CRASHED, PASSED, STUCK, Outcome
from testlib.suites import es_regress
from testlib.timing import Timing

VERSION = (9, 6, 0)
COUNT = {"do": {"count": {"index": "test"}}}


def test_the_suite_is_opt_in_and_selectable_beside_other_suites(capsys):
    assert "es-regress" not in cli.run_suites(cli.parse_args([]))
    assert cli.run_suites(cli.parse_args(["--suite", "es-regress"])) == ["es-regress"]
    assert cli.run_suites(cli.parse_args(["--suite", "drivers", "--es-regress"])) == ["drivers", "es-regress"]
    ci.cmd_select_suites(SimpleNamespace(corpus=False, pg_regress=False, es_regress=True, everything=True,
                                         postgres=None, duck=None))
    assert capsys.readouterr().out.strip() == "--es-regress"
    with pytest.raises(SystemExit, match="fresh servers"):
        cli.main(["--suite", "es-regress", "--server", "localhost:9200"])


def test_reference_uses_the_pinned_release_and_private_serving_port(monkeypatch):
    seen = []
    docker = SimpleNamespace(volatile_volume=lambda *args: ["--mount", "test"],
                             run=lambda name, image, ports, extra: seen.append((image, ports, extra)) or name,
                             health=lambda: [], address=lambda *args: ("127.0.0.1", "57321"))
    monkeypatch.setattr(es_regress.subprocess, "run", lambda *args, **kwargs: SimpleNamespace(returncode=0))
    assert es_regress.start_reference(docker, "temporary") == "http://127.0.0.1:57321"
    [(image, ports, extra)] = seen
    assert image.endswith(":" + es_regress.VERSION) and ports == (9200,)
    assert "ELASTIC_PASSWORD=temporary" in extra and "discovery.type=single-node" in extra
    docker.health = lambda: ["exited"]
    with pytest.raises(RuntimeError, match="failed to start"):
        es_regress.start_reference(docker, "temporary")


def test_pinned_input_is_cached_and_verified_on_every_use(monkeypatch, tmp_path):
    data = b"test"
    entry = f"{hashlib.sha256(data).hexdigest()}  bulk/10_basic.yml"
    urls = []
    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.setattr(compare.urllib.request, "urlopen", lambda url, timeout: urls.append(url) or io.BytesIO(data))
    assert compare.fetch(entry) == compare.fetch(entry) == ("bulk.10_basic", data)
    assert urls == [f"{compare.UPSTREAM}/bulk/10_basic.yml"]
    next(tmp_path.rglob("10_basic.yml")).write_bytes(b"edited")
    with pytest.raises(ValueError, match="checksum"):
        compare.fetch(entry)


@pytest.mark.parametrize("spec", [
    {"requires": {"cluster_features": ["gte_v9.6.1"]}}, {"requires": {"test_runner_features": ["unknown"]}},
    {"requires": {"unknown": []}}, {"skip": {"features": "unknown"}}, {"skip": {"capabilities": []}},
    {"do": {"unsupported": {}}}, {"unsupported": {"field": 0}},
])
def test_unhandled_steps_are_never_skipped(spec):
    with pytest.raises(ValueError):
        compare.requests([spec, COUNT], VERSION)


def test_headers_requirements_and_assertions_keep_their_request():
    params = {"body": "{}\n"}
    headers = {"Content-Type": "application/json"}
    commands = compare.requests([
        {"skip": {"features": "headers"}},
        {"requires": {"cluster_features": ["gte_v9.6.0"], "test_runner_features": ["contains"]}},
        {"do": {"catch": "bad_request", "headers": headers, "bulk": params}},
        {"contains": {"error.reason": "bad"}}, COUNT], VERSION)
    assert commands == [("bulk", params, headers, "bad_request", [("contains", {"error.reason": "bad"})]),
                        ("count", {"index": "test"}, {}, None, [])]


@pytest.mark.parametrize("method", ["POST", "PUT"])
@pytest.mark.parametrize("index,path", [(None, "/_bulk"), ("spec_bulk", "/spec_bulk/_bulk")])
def test_raw_bulk_sends_the_selected_verb_scope_and_query(method, index, path):
    client = SimpleNamespace(perform_request=lambda verb, url, **kwargs: (verb, url, kwargs))
    body = [{"delete": {"_id": "missing"}}]
    query = {"refresh": "invalid", "require_data_stream": True}
    request = compare.raw_bulk(client, {}, body, method=method, index=index, **query)
    assert request == (method, path, {"body": body, "params": query, "headers": {
        "Accept": "application/json", "Content-Type": "application/x-ndjson"}})


def test_raw_bulk_keeps_the_requested_content_type_and_rejects_unknown_methods():
    client = SimpleNamespace(perform_request=lambda *args, **kwargs: kwargs)
    body = "{}\n"
    actual = compare.raw_bulk(client, {"Content-Type": "application/json"}, body)
    assert actual["headers"]["Content-Type"] == "application/json" and actual["body"] == body
    with pytest.raises(ValueError, match="unsupported bulk method"):
        compare.raw_bulk(client, {}, body, method="DELETE")


def test_successful_bulk_needs_http_200_and_requested_empty_lists_must_be_present():
    params = {"body": [{"index": {"_id": "x"}}, {"size": 1}]}
    [request] = compare.requests([{"do": {"bulk": params}}, {"match": {"items.0.index.executed_pipelines": []}}], VERSION)
    response = {"items": [{"index": {"status": 201, "executed_pipelines": []}}]}
    assert not compare.validate(200, response, request.catch, request.checks, {})
    assert set(compare.validate(201, response, request.catch, request.checks, {})) == {0}
    expected = compare.project(200, response, "bulk", params, {})
    del response["items"][0]["index"]["executed_pipelines"]
    assert set(compare.validate(200, response, request.catch, request.checks, {})) == {1}
    assert compare.project(200, response, "bulk", params, {}) != expected


@pytest.mark.parametrize("status,catch,passes", [
    (400, "bad_request", True), (404, "bad_request", False), (404, "missing", True),
    (200, "/line/", False), (400, r"/line \[3\]/", True), (400, r"/line \[4\]/", False),
    (200, None, True), (404, None, False), (400, "/syntax: bad/", True), (400, "/nested: deep/", True),
    (409, "conflict", True)])
def test_catch_checks_the_status_and_error_reason(status, catch, passes):
    error = {"type": "syntax", "reason": "bad line [3]", "root_cause": [{"type": "nested", "reason": "deep"}]}
    errors = compare.validate(status, {"error": error}, catch, [], {})
    assert (not errors) == passes


def test_assertions_distinguish_missing_null_false_and_zero():
    body = {"items": [{"error": {"reason": "bad line"}}], "nil": None, "took": 0, "errors": False}
    checks = [("match", {"nil": None}), ("match", {"absent": None}), ("match", {"took": False}),
              ("gte", {"took": 0}), ("lte", {"took": -1}), ("gte", {"errors": 0}),
              ("contains", {"items.0.error.reason": "line"}), ("is_false", "items.0.missing"),
              ("is_false", "items.0.error"), ("match", {"items.1.error": None})]
    assert set(compare.validate(200, body, None, checks, {})) == {2, 3, 5, 6, 9, 10}


def test_set_reuses_each_servers_own_sequence_number_or_reports_a_blocked_step(monkeypatch):
    commands = compare.requests([
        {"do": {"index": {}}}, {"set": {"_seq_no": "seq"}},
        {"do": {"bulk": {"body": [{"index": {"if_seq_no": "$seq"}}, {"x": 1}]}}}], VERSION)
    calls = []

    def call(client, api, params, headers):
        calls.append(params)
        return 200, client

    monkeypatch.setattr(compare, "call", call)
    for seq in (0, 3):
        list(compare.execute({"_seq_no": seq}, commands))
        assert calls[-1]["body"][0]["index"]["if_seq_no"] == seq
    _, blocked = compare.execute({}, commands)
    assert blocked[0] == {"blocked": "missing $seq"}
    assert len(calls) == 5


def test_mixed_items_compare_in_order_and_only_generated_ids_vary():
    request = {"body": '{"index":{}}\n{"a":1}\n{"delete":{"_id":"d"}}\n{"create":{}}\n{"b":2}\n'}
    params = {"body": [{"index": {}}, {"a": 1}, {"delete": {"_id": "d"}}, {"create": {}}, {"b": 2}]}

    def response(a, d, b):
        return {"took": 3, "errors": False, "items": [
            {"index": {"_id": a, "status": 201, "_seq_no": 8}},
            {"delete": {"_id": d, "status": 200, "result": "deleted"}},
            {"create": {"_id": b, "status": 201}}]}

    expected = compare.project(200, response("a", "d", "b"), "bulk", request, {})
    body = response("x", "d", "y")
    body["took"] = 22
    assert compare.project(200, body, "bulk", params, {}) == expected
    for changed in (response("a", "d", "a"), response("a", "other", "b"), response("a", "d", "")):
        assert compare.project(200, changed, "bulk", request, {}) != expected
    body["items"].reverse()
    assert compare.project(200, body, "bulk", params, {}) != expected


def test_status_source_and_per_item_errors_are_compared():
    value = {"_index": "x", "_id": "1", "status": 409, "error": {"type": "conflict", "reason": "detail"}}
    actual = compare.project(200, {"errors": True, "items": [{"create": value}]}, "bulk",
                          {"body": ['{"create":{"_id":"1"}}', '{}']}, {})
    assert actual["items"][0]["create"] == {**value, "error": {"type": "conflict"}}
    assert compare.fields({"_source": {"result": 2}}) != compare.fields({"_source": {"result": 3}})
    assert compare.fields({"found": False}) != compare.fields({})
    assert compare.fields({"error": "not_found"}) != compare.fields({"error": {"type": "not_found"}})
    assert compare.fields({"hits": {"total": 0, "hits": []}})["hits"]["total"] == 0


def test_metadata_checks_revision_numbers_and_presence_but_ignores_timing_and_replica_counts():
    expected = {"took": 5, "items": [{"delete": {
        "_version": 2, "_seq_no": 77, "_primary_term": 4, "forced_refresh": True, "_shards": {"total": 2}}}]}
    actual = {"took": 0, "items": [{"delete": {
        "_version": 1, "_seq_no": 0, "_primary_term": 1, "_shards": {"total": 1}}}]}
    assert compare.metadata_diff(expected, actual) == {
        "items.0.delete._version": [2, 1], "items.0.delete.forced_refresh": [True, "missing"]}
    assert compare.metadata_diff({"took": 2}, {"took": False}) == {"took": [True, False]}
    assert compare.metadata_diff({"_shards": {"failed": 0}}, {"_shards": {"failed": 1}}) == {"_shards.failed": [0, 1]}


def test_a_file_yields_its_sections_between_setup_and_teardown():
    text = "setup:\n  - a\n---\nteardown:\n  - z\n---\none:\n  - b\n---\ntwo:\n  - c\n"
    assert list(compare.sections("get.10", text)) == [
        ("get.10.1", "one", ["a", "b", "z"]), ("get.10.2", "two", ["a", "c", "z"])]


@pytest.mark.parametrize("unit", compare.LOCAL_CASES)
def test_every_unit_has_its_inputs_and_only_skips_named_sections(monkeypatch, tmp_path, unit):
    upstream = compare.HERE / f"{unit}.sha256"
    assert upstream.read_text() and (compare.HERE / "failing" / f"{unit}.txt").is_file()
    (tmp_path / f"{unit}.sha256").touch()
    (tmp_path / "skips.txt").touch()
    for name in compare.LOCAL_CASES[unit]:
        (tmp_path / f"{name}.yml").write_text((compare.HERE / f"{name}.yml").read_text())
    monkeypatch.setattr(compare, "HERE", tmp_path)
    found = [name for name, _, steps in compare.cases(unit) if compare.requests(steps, VERSION)]
    (tmp_path / "skips.txt").write_text(f"{unit}:{found[0]}\treason\n")
    assert [name for name, *_ in compare.cases(unit)] == found[1:]
    (tmp_path / "skips.txt").write_text(f"{unit}:gone.1\treason\n")
    with pytest.raises(ValueError, match="gone.1"):
        list(compare.cases(unit))


def test_a_section_upstream_skips_on_this_version_has_no_requests():
    assert compare.requests([{"skip": {"cluster_features": ["gte_v7.2.0"]}}, COUNT], VERSION) == []


def hit(id, score=1.0, **more):
    return {"_index": "x", "_id": id, "_score": score, "_source": {"n": id}, **more}


def test_hits_keep_their_order_except_ties_without_a_sort():
    def seen(*hits):
        return compare.fields({"hits": {"total": {"value": 2}, "max_score": 1.0, "hits": list(hits)}})

    assert seen(hit("a"), hit("b")) == seen(hit("b"), hit("a"))
    assert seen(hit("a", 2.0), hit("b")) != seen(hit("b"), hit("a", 2.0))
    assert seen(hit("a", None, sort=[1]), hit("b", None, sort=[1])) != seen(
        hit("b", None, sort=[1]), hit("a", None, sort=[1]))
    assert seen(hit("a")) != seen(hit("a"), hit("b"))


def test_scores_are_compared_to_four_digits():
    def body(score):
        return {"hits": {"max_score": score, "hits": [hit("a", score)]}}

    assert compare.metadata_diff(body(0.123412), body(0.123408)) == {}
    assert compare.metadata_diff(body(0.1234), body(0.1235)) == {
        "hits.hits.0._score": [0.1234, 0.1235], "hits.max_score": [0.1234, 0.1235]}


def test_index_settings_and_cat_tables_ignore_only_what_two_runs_differ_in():
    def index(uuid, shards):
        return compare.fields({"x": {"mappings": {}, "settings": {"index": {"uuid": uuid, "number_of_shards": shards}}}})

    assert index("a", "1") == index("b", "1") != index("a", "2")
    text = "green open {} aW5kZXgtdXVpZC1pbi0yMg 1 0 3 0 {} {}\n"
    assert compare.table(text.format("x", "4.1kb", "4.1kb"), {}) == compare.table(text.format("x", "227b", "1mb"), {})
    assert compare.table(text.format("x", "1b", "1b"), {}) != compare.table(text.format("y", "1b", "1b"), {})
    rows = [{"index": "b", "uuid": "1", "docs.count": "2"}, {"index": "a", "uuid": "2", "docs.count": "0"}]
    assert compare.table(rows, {}) == [{"index": "a", "docs.count": "0"}, {"index": "b", "docs.count": "2"}]
    assert [row["index"] for row in compare.table(rows, {"s": "index:desc"})] == ["b", "a"]


def test_missing_answers_of_an_existence_check_are_answers():
    checks = [("is_false", "")]
    assert not compare.validate(404, False, None, checks, {})
    assert set(compare.validate(200, True, None, checks, {})) == {1}
    assert set(compare.validate(403, False, None, checks, {})) == {0}


def test_patterns_and_escaped_paths():
    checks = [("match", {"$body": "/^ a \\s+ b $/"}), ("match", {"$body": "/c/"})]
    assert set(compare.validate(200, "a  b", None, checks, {})) == {2}
    assert compare.lookup({"docs.count": [1]}, "docs\\.count.0") == 1


def replay(monkeypatch, out, known, reference, actual, checks=None):
    steps = [COUNT, *(checks or [{"match": {"count": 2}}])]
    monkeypatch.setattr(compare, "cases", lambda unit: [("basic.1", "Count", steps)])
    monkeypatch.setattr(compare, "call", lambda client, *args: client)
    monkeypatch.setattr(compare, "indices", lambda client: [])
    return compare.compare("bulk", reference, actual, VERSION, out, known)


def test_reference_must_satisfy_yaml_before_any_differences_are_recorded(monkeypatch, tmp_path):
    wrong = (200, {"count": 1})
    with pytest.raises(RuntimeError, match="Elasticsearch failed"):
        replay(monkeypatch, tmp_path, {}, wrong, wrong)
    assert not (tmp_path / "failing.txt").exists()


@pytest.mark.parametrize("status", [401, 403, 500, 503])
def test_authentication_and_server_failures_cannot_be_recorded(monkeypatch, tmp_path, status):
    with pytest.raises(RuntimeError, match=f"HTTP {status}"):
        replay(monkeypatch, tmp_path, {}, (200, {"count": 2}), (status, {}))


def test_invalid_responses_and_item_server_errors_cannot_be_recorded(monkeypatch, tmp_path):
    with pytest.raises(ValueError, match="not the expected JSON object"):
        replay(monkeypatch, tmp_path, {}, (200, {"count": 2}), (200, "bad body"))
    with pytest.raises(RuntimeError, match="index item failed"):
        compare.project(200, {"items": [{"index": {"status": 503}}]}, "bulk", {"body": []}, {})


def test_new_and_changed_failures_fail_and_known_and_fixed_ones_pass(monkeypatch, tmp_path):
    key = "basic.1.1 count"
    correct = (200, {"count": 2})
    wrong = (200, {"count": 1})
    assert replay(monkeypatch, tmp_path, {}, correct, wrong)
    [line] = (tmp_path / "failing.txt").read_text().splitlines()
    name, details = line.split("\t")
    assert name == key
    known = {key: json.loads(details)}
    assert not replay(monkeypatch, tmp_path, known, correct, wrong)
    assert replay(monkeypatch, tmp_path, known, correct, (200, {"count": 0}))
    assert replay(monkeypatch, tmp_path, known, correct, (201, {"count": 1}))
    assert not replay(monkeypatch, tmp_path, known, correct, correct)
    assert (tmp_path / "failing.txt").read_text() == ""
    assert f"FIXED {key}" in (tmp_path / "summary.txt").read_text()
    assert replay(monkeypatch, tmp_path, {"old.1.1 count": {}}, correct, correct)
    assert "MISSING old.1.1 count" in (tmp_path / "summary.txt").read_text()


def test_missing_new_metadata_fails_even_with_a_known_version_difference(monkeypatch, tmp_path):
    correct = (200, {"count": 2, "_version": 2, "_seq_no": 3})
    known = {"basic.1.1 count": {"response": {"http": 200, "count": 2}, "failed": [],
                                 "metadata": {"_version": [2, 1]}}}
    assert not replay(monkeypatch, tmp_path, known, correct, (200, {"count": 2, "_version": 1, "_seq_no": 0}))
    assert replay(monkeypatch, tmp_path, known, correct, (200, {"count": 2, "_version": 1}))
    assert "CHANGED basic.1.1 count" in (tmp_path / "summary.txt").read_text()


def test_extra_failed_assertion_on_the_same_http_response_is_a_regression(monkeypatch, tmp_path):
    checks = [{"gte": {"took": 0}}, {"lte": {"took": 1000}}]
    known = {"basic.1.1 count": {"response": {"http": 200}, "failed": [2]}}
    correct = (200, {"took": 80})
    assert not replay(monkeypatch, tmp_path, known, correct, (200, {"took": 3000}), checks)
    assert replay(monkeypatch, tmp_path, known, correct, (200, {}), checks)
    diff = json.loads((tmp_path / "basic.1.1.json").read_text())
    assert diff["expected"] == diff["actual"] and diff["elasticsearch"] != diff["serenedb"]
    assert set(diff["assertions"]) == {"1", "2"}


def test_missing_captured_variables_never_count_as_an_executed_pass(monkeypatch, tmp_path):
    steps = [COUNT, {"set": {"count": "n"}}, {"do": {"get": {"id": "$n"}}}]
    monkeypatch.setattr(compare, "cases", lambda unit: [("capture.1", "Captured", steps)])
    monkeypatch.setattr(compare, "call", lambda client, *args: (200, client))
    monkeypatch.setattr(compare, "indices", lambda client: [])
    assert compare.compare("bulk", {"count": 1}, {}, VERSION, tmp_path, {})
    summary = (tmp_path / "summary.txt").read_text()
    assert "0/2 steps" in summary and "BLOCKED capture.1.2 get" in summary


@pytest.mark.parametrize("stop,status", [(("exit", 0), PASSED), (("exit", -11), CRASHED),
                                         (("stuck", -9), STUCK)])
def test_private_servers_stop_and_only_a_clean_record_updates_the_baseline(monkeypatch, tmp_path, stop, status):
    home = tmp_path / "tests" / "es_regress"
    (home / "failing").mkdir(parents=True)
    (home / "bulk.sha256").touch()
    baseline = home / "failing" / "bulk.txt"
    baseline.write_text("before")
    ctx = SimpleNamespace(root=tmp_path, out_dir=tmp_path / "out", timing=Timing(),
                          config=SimpleNamespace(slowdown=1), timeout_floor=180, skips=[])
    events = []
    docker = SimpleNamespace(stop=lambda: events.append("stop ES"))
    server = SimpleNamespace(host="127.0.0.1", http_port=lambda api: 9876 if api == "es" else None,
                             san_dir=tmp_path, crash_signature=lambda: "crash",
                             stop=lambda: events.append("stop serened") or stop)
    monkeypatch.setattr(es_regress, "Server", lambda *args, **kwargs: SimpleNamespace(start=lambda: server))
    monkeypatch.setattr(es_regress.services, "ServiceSet", lambda **kwargs: docker)
    monkeypatch.setattr(es_regress, "start_reference", lambda docker, pw: "http://localhost:9200")

    def execute(argv, env):
        assert "--record" in argv and env["ES_REGRESS_PASSWORD"]
        assert "http://127.0.0.1:9876" in argv and "http://localhost:9200" in argv
        out = Path(argv[argv.index("--out") + 1])
        out.mkdir(parents=True)
        (out / "failing.txt").write_text("after")
        (out / "summary.txt").write_text("1/1\n")

    args = cli.parse_args(["--suite", "es-regress", "--override"])
    [unit] = cli.build_units(ctx, args, cli.run_suites(args), [])
    assert unit.id == "es-regress:bulk"
    run = SimpleNamespace(dir=tmp_path / "unit", tmp=tmp_path, profile_dir=None, exec=execute,
                          outcome=lambda res, san_dirs: Outcome(PASSED))
    assert unit.run(run).status == status
    assert events == ["stop serened", "stop ES"]
    assert baseline.read_text() == ("after" if status == PASSED else "before")
    assert (ctx.out_dir / "es-regress" / "bulk" / "summary.txt").is_file()
