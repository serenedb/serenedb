import json
import math
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "scripts" / "ci"), str(ROOT / "tests" / "drivers" / "harness")]

import bench_cloud  # noqa: E402
import bench_report  # noqa: E402
from testlib.bench import our_format  # noqa: E402

BENCHES = bench_cloud.benchmarks()


def module(name):
    return SimpleNamespace(**type(BENCHES[name]).compare.__globals__)


def checkout_of(root, files):
    def checkout(repo, *patterns):
        path = Path(root) / repo
        for name, text in files.items():
            (path / name).parent.mkdir(parents=True, exist_ok=True)
            (path / name).write_text(text)
        return bench_report.Checkout(path, "abc1234 (2026-12-24)")
    return checkout


def entry(system, result, load=100, size=2e9, machine="m.large", **extra):
    return {"system": system, "machine": machine, "tuned": "no", "category": "production", "tags": [],
            "load_time": load, "data_size": size, "result": result,
            "source": f"{system.lower()}/results/{machine}.json", **extra}


def values_of(data, system):
    return {(r["query"], r["part"]): r["value"] for r in data["rows"] if r["system"] == system}


CLICKBENCH = [entry("Fast", [[1.0, 0.5, 0.5], [2.0, 1.0, 1.0]]),
              entry("Slow", [[4.0, 2.0, 2.0], [8.0, 4.0, 4.0]], load=400, size=8e9),
              entry("Memory", [[0.1, 0.1, 0.1], [0.1, 0.1, 0.1]], tags=["in-memory"]),
              entry("Elsewhere", [[0.1, 0.1, 0.1], [0.1, 0.1, 0.1]], machine="m.small"),
              entry("Tuned", [[0.1, 0.1, 0.1], [0.1, 0.1, 0.1]], tuned="yes"),
              entry("Joke", [[0.1, 0.1, 0.1], [0.1, 0.1, 0.1]], category="joke")]
OURS_CLICKBENCH = entry("SereneDB", [[1.9, 1.0, 1.2], [4.0, 2.0, 2.5]], load=200, size=4e9, startup_time=0.1)


def smoothed(*pairs):
    return math.exp(sum(math.log((0.01 + a) / (0.01 + b)) for a, b in pairs) / len(pairs))


def test_clickbench_ranks_by_its_site_rules_among_the_systems_of_the_same_machine():
    c = module("clickbench").comparison(CLICKBENCH, OURS_CLICKBENCH, "m.large")
    parts = {p["part"]: p for p in c["parts"]}
    assert (c["place"], c["systems"], c["leader"]) == (2, 3, "Fast")
    assert parts["hot"]["ours"] == pytest.approx(smoothed((1.0, 0.5), (2.0, 1.0)))
    assert parts["cold"]["ours"] == pytest.approx(smoothed((2.0, 1.0), (4.1, 2.0)))
    assert (parts["load"]["ours"], parts["load"]["leader_score"], parts["size"]["place"]) == (200, 100, 2)
    hot = {q["query"]: q for q in c["queries"] if q["part"] == "hot"}
    assert list(hot) == ["Q0", "Q1"] and {q["best_system"] for q in hot.values()} == {"Fast"}
    assert c["ours"] == pytest.approx(math.exp(0.6 * math.log(parts["hot"]["ours"]) + 0.2 * math.log(
        parts["cold"]["ours"]) + 0.1 * math.log(2) + 0.1 * math.log(2)))
    assert module("clickbench").comparison(CLICKBENCH, OURS_CLICKBENCH, "m.xlarge") is None
    missing = module("clickbench").comparison(CLICKBENCH, {**OURS_CLICKBENCH, "result": [[1.9, 1.0, 1.2],
                                                                                         [4.0, 2.0, None]]}, "m.large")
    assert missing["parts"][0]["ours"] == pytest.approx(smoothed((1.0, 0.5), (600.0, 1.0)))
    assert missing["parts"][0]["place"] == 3


def test_clickbench_compares_with_the_results_upstream_publishes(tmp_path):
    published = checkout_of(tmp_path, {"data.generated.js": "const data = " + json.dumps(CLICKBENCH) + ";\n"})
    c, data = BENCHES["clickbench"].compare(OURS_CLICKBENCH, "m.large", published)
    assert (c["source"], c["score"], c["place"]) == ("ClickHouse/ClickBench@abc1234 (2026-12-24)",
                                                     "ClickBench combined", 2)
    assert sorted(data["systems"]) == ["SereneDB (this run)", "fast/results/m.large.json", "joke/results/m.large.json",
                                       "memory/results/m.large.json", "slow/results/m.large.json",
                                       "tuned/results/m.large.json"]
    assert data["systems"]["tuned/results/m.large.json"]["tuned"] == "yes"
    assert values_of(data, "fast/results/m.large.json") == {("Q0", "hot"): 0.5, ("Q0", "cold"): 1.0,
                                                            ("Q1", "hot"): 1.0, ("Q1", "cold"): 2.0,
                                                            ("", "load"): 100, ("", "size"): 2e9}
    assert values_of(data, "SereneDB (this run)")[("Q0", "cold")] == pytest.approx(2.0)
    c, data = BENCHES["clickbench"].compare(OURS_CLICKBENCH, "m.xlarge", published)
    assert c is None and list(data["systems"]) == ["SereneDB (this run)"] and len(data["rows"]) == 6


def search(system, hot, timeout=None, dataset="otel_logs_100m"):
    return {"system": system, "dataset": dataset, "query_timeout": timeout, "result": [[t, t, t] for t in hot],
            "query_tags": [{"id": f"Q{i}"} for i in range(len(hot))]}


def test_searchbench_ranks_coverage_first_like_its_page(tmp_path):
    published = [search("All", [1.0, 1.0]), search("Partial", [0.1, None]), search("Timeout", [0.5, 5.0], timeout=5),
                 search("Bigger", [0.1, 0.1], dataset="otel_logs_1b")]
    files = {f"{e['system'].lower()}/results/r.json": json.dumps(e) for e in published}
    c, _ = BENCHES["searchbench"].compare(search("SereneDB", [0.5, 1.5]), "m7i.8xlarge", checkout_of(tmp_path, files))
    hot = c["parts"][0]
    assert (hot["part"], hot["place"], hot["systems"], hot["leader"]) == ("hot", 1, 4, "All")
    assert hot["ours"] == pytest.approx(smoothed((0.5, 0.1), (1.5, 1.0)))
    assert c["note"] == "The published results are from GCP n2-standard-32, not m7i.8xlarge."
    assert {q["query"]: q["best_system"] for q in c["queries"] if q["part"] == "hot"} == {"Q0": "Partial",
                                                                                         "Q1": "All"}


def test_searchbench_compares_with_the_results_of_its_repository(tmp_path):
    files = {"elastic/results/elastic_otel_logs_100m.json": json.dumps(search("Elastic", [1.0, 1.0]))}
    c, data = BENCHES["searchbench"].compare(search("SereneDB", [0.5, 0.5]), "m7i.8xlarge",
                                             checkout_of(tmp_path, files))
    assert (c["source"], c["place"], c["leader"]) == ("serenedb/searchbench@abc1234 (2026-12-24)", 1, "Elastic")
    assert data["systems"]["elastic/results/elastic_otel_logs_100m.json"]["system"] == "Elastic"
    assert values_of(data, "elastic/results/elastic_otel_logs_100m.json") == {
        ("Q0", "hot"): 1.0, ("Q0", "cold"): 1.0, ("Q1", "hot"): 1.0, ("Q1", "cold"): 1.0}
    c, data = BENCHES["searchbench"].compare(search("SereneDB", [0.5], dataset="otel_logs_1b"), "m7i.8xlarge",
                                             checkout_of(tmp_path, files))
    assert c is None and list(data["systems"]) == ["SereneDB (this run)"]
    assert our_format.values({**search("Slow", [5.0], timeout=5), "load_time": 9}, 60) == [
        {"query": "Q0", "part": "hot", "value": 5.0, "unit": "s", "better": "lower", "status": "timeout"},
        {"query": "Q0", "part": "cold", "value": 5.0, "unit": "s", "better": "lower", "status": "timeout"},
        {"query": "", "part": "load", "value": 9, "unit": "s", "better": "lower"}]


def game(*durations):
    return [{"query": f"q{i}", "count": 1, "duration": d} for i, d in enumerate(durations)]


def test_the_search_game_ranks_each_mode_by_its_average_of_the_fastest_tries(tmp_path):
    published = {"COUNT": {"lucene": game([10, 12], [20]), "broken": game([1], [])},
                 "TOP_100": {"lucene": game([10], [10])}}
    files = {"results.json": json.dumps({"results": published})}
    c, data = BENCHES["search-benchmark-game"].compare({"results": {"COUNT": {"iresearch": game([5, 6], [30])}}},
                                                       "c7i.4xlarge", checkout_of(tmp_path, files))
    assert list(data["systems"]) == ["SereneDB (this run)", "broken", "lucene"]
    assert values_of(data, "lucene") == {("q0", "COUNT"): 10e-6, ("q1", "COUNT"): 20e-6, ("q0", "TOP_100"): 10e-6,
                                         ("q1", "TOP_100"): 10e-6}
    assert values_of(data, "broken") == {("q0", "COUNT"): 1e-6}
    assert values_of(data, "SereneDB (this run)") == {("q0", "COUNT"): 5e-6, ("q1", "COUNT"): 30e-6}
    assert [p["part"] for p in c["parts"]] == ["COUNT"]
    assert (c["place"], c["systems"], c["leader"]) == (2, 2, "lucene")
    assert (c["ours"], c["leader_score"]) == (pytest.approx(17.5e-6), pytest.approx(15e-6))
    assert [(q["best_system"], round(q["ratio"], 2)) for q in c["queries"]] == [("broken", 5.0), ("lucene", 1.5)]
    assert c["note"] == "The published results are from c7i.2xlarge."
    assert "note" not in module("search-benchmark-game").comparison(published, {"COUNT": {"i": game([5], [5])}},
                                                                    "c7i.2xlarge")


def row(rid, section, key):
    return SimpleNamespace(id=rid, section=section, group_key=key, filter=key.split("/")[0], k=10, recall=0.9)


def doc(name, **qps):
    return {"name": name, "dataset": "wiki-1m", "groups": [{"key": k.replace("_", "/"), "view": "throughput",
                                                            "qps": v} for k, v in qps.items()]}


def cell(group, metric, recall):
    return {"status": "point", "value": group["qps"]} if group else {"status": "unsupported"}


def test_vectorbench_scores_throughput_at_the_recall_targets_coverage_first():
    rows = [row("V1", "unfiltered", "none/10"), row("V2", "unfiltered", "none/100"), row("V3", "filtered", "eq/10")]
    docs = {"q": doc("Qdrant", none_10=100, none_100=50), "e": doc("Elastic", none_10=400)}
    c = module("vectorbench").comparison(docs, doc("SereneDB", none_10=200, none_100=100, eq_10=10), rows, cell,
                                         "c7i.24xlarge")
    assert [p["part"] for p in c["parts"]] == ["unfiltered"]
    assert (c["place"], c["systems"], c["leader"]) == (1, 3, "Qdrant")
    assert c["ours"] == pytest.approx(math.sqrt(2.0))
    assert [(q["query"], q["best_system"], q["ratio"], q["unit"]) for q in c["queries"]] == [
        ("V1 none k=10 recall 0.9", "Elastic", 2.0, "qps"), ("V2 none k=10 recall 0.9", "Qdrant", 0.5, "qps")]
    assert module("vectorbench").comparison({}, doc("SereneDB"), rows, cell, "c7i.24xlarge") is None


def test_vectorbench_reads_its_rows_and_curves_with_its_own_code(tmp_path):
    lib = {"lib/vectorbench/__init__.py": "",
           "lib/vectorbench/families.py": (
               "from types import SimpleNamespace\n"
               "def split_dataset_id(d):\n    return d.rsplit('-', 1)\n"
               "def load_family(name, root):\n"
               "    return SimpleNamespace(queries_for=lambda size: [SimpleNamespace(id='V1', section='unfiltered', "
               "group_key='none/10', filter='none', k=10, recall=0.9)])\n"),
           "lib/vectorbench/frontier.py": ("def cell(group, metric, recall):\n"
                                           "    return {'status': 'point', 'value': group['qps']}\n"),
           "lib/vectorbench/targets.py": ("import json\n"
                                          "def load_dataset_results(dataset, root, include_partial):\n"
                                          "    return {p.parent.parent.name: json.loads(p.read_text()) "
                                          "for p in root.glob('*/results/*.json')}\n"),
           "qdrant/results/qdrant_wiki-1m.json": json.dumps(doc("Qdrant", none_10=100))}
    c, data = BENCHES["vectorbench"].compare({**doc("SereneDB", none_10=200), "load_time": 44}, "c7i.24xlarge",
                                             checkout_of(tmp_path, lib))
    assert (c["source"], c["place"], c["leader"]) == ("serenedb/vectorbench@abc1234 (2026-12-24)", 1, "Qdrant")
    assert data["systems"]["qdrant"]["system"] == "Qdrant"
    assert [r for r in data["rows"] if r["system"] == "SereneDB (this run)"] == [
        {"system": "SereneDB (this run)", "query": "V1", "part": "unfiltered", "value": 200, "unit": "qps",
         "better": "higher", "filter": "none", "k": 10, "recall": 0.9},
        {"system": "SereneDB (this run)", "query": "", "part": "load", "value": 44, "unit": "s", "better": "lower"}]
    assert values_of(data, "qdrant") == {("V1", "unfiltered"): 100}
    assert str(tmp_path) not in " ".join(sys.path)


def test_the_page_of_a_comparison_names_the_place_the_parts_and_the_worst_queries_of_each_part():
    c = {"benchmark": "clickbench", "label": "serenedb", "machine": "m.large",
         **module("clickbench").comparison(CLICKBENCH, OURS_CLICKBENCH, "m.large"),
         "source": "ClickHouse/ClickBench@abc", "score": "ClickBench combined"}
    page = bench_report.markdown(c)
    assert page.startswith("#### clickbench serenedb on m.large\n\n**2 of 3** by ClickBench combined: this run x")
    assert ", leader Fast x1.00. Published results: ClickHouse/ClickBench@abc." in page
    assert "| hot | 2 of 3 | x" in page and "| load | 2 of 3 | 200 s | Fast 100 s |" in page
    assert "| size | 2 of 3 | 4.0 GB | Fast 2.0 GB |" in page
    assert "| Q0 | hot | 1 s | Fast 500 ms | x1.98 |" in page and "| Q1 | cold | 4.1 s | Fast 2 s | x2.04 |" in page
    first = bench_report.markdown({**c, "place": 1, "leader": "Slow"})
    assert ", next Slow x" in first
    assert "Failed" not in page
    assert "\n\nFailed: Q01, Q12.\n\n| | place |" in bench_report.markdown({**c, "failed": ["Q1", "Q12"]})
    assert bench_report.markdown({"benchmark": "tpch", "label": "ci", "machine": "m", "note": "Nothing."}) == (
        "#### tpch ci on m\n\nNothing.\n")


@pytest.mark.parametrize("value, unit, text", [(0.0000004, "s", "<1 µs"), (0.000342, "s", "342 µs"),
                                               (0.0108, "s", "10.8 ms"), (2.5, "s", "2.5 s"), (997.0, "s", "997 s"),
                                               (12.3456, "x", "x12"), (1.5349, "x", "x1.53"),
                                               (10942258169, "B", "10.9 GB"), (812.6, "qps", "813 q/s"),
                                               (31415.9, "qps", "31,416 q/s")])
def test_numbers_read_in_their_units(value, unit, text):
    assert bench_report.number(value, unit) == text


def test_the_compare_command_writes_the_comparison_and_the_rows_of_a_result(tmp_path, monkeypatch, capsys):
    published = "var data = " + json.dumps(CLICKBENCH) + ";"
    monkeypatch.setattr(bench_report, "checkouts", lambda work: checkout_of(work, {"data.generated.js": published}))
    monkeypatch.setattr(bench_report.time, "strftime", lambda fmt, t: "2026-12-24")
    for variable, value in (("SDB_RUN_ID", "51565901234-1"), ("SDB_SHA", "2bda391"), ("SDB_PR", ""),
                            ("SDB_BRANCH", "main")):
        monkeypatch.setenv(variable, value)
    (tmp_path / "result.json").write_text(json.dumps(OURS_CLICKBENCH))
    path = "serenedb/queries.sql"
    (tmp_path / "source.json").write_text(json.dumps({"repo": "serenedb/ClickBench", "commit": "c0ffee", "queries": {
        "Q0": {"path": path, "line": 1, "sql": "SELECT COUNT(*) FROM hits;"},
        "Q1": {"path": path, "line": 3, "sql": "SELECT a || 'b', \"c\" FROM hits;"}}}))
    monkeypatch.setattr(bench_report.bench_cloud, "benchmarks", lambda: {**BENCHES, "tpch": SimpleNamespace(compare=None)})
    for name, machine in (("clickbench", "m.large"), ("clickbench", "m.xlarge"), ("tpch", "m.large")):
        out = tmp_path / f"{name}-{machine}"
        assert bench_report.main(["compare", "--benchmark", name, "--result", str(tmp_path / "result.json"),
                                  "--machine", machine, "--label", "serenedb", "--work", str(tmp_path / "work"),
                                  "--out", str(out)]) == 0
    first = json.loads((tmp_path / "clickbench-m.large" / "comparison.json").read_text())
    assert (first["benchmark"], first["label"], first["machine"], first["place"]) == ("clickbench", "serenedb",
                                                                                      "m.large", 2)
    assert (tmp_path / "clickbench-m.large" / "comparison.md").read_text() == bench_report.markdown(first)
    assert {(q["query"], q["url"]) for q in first["queries"]} == {
        ("Q0", "https://github.com/serenedb/ClickBench/blob/c0ffee/serenedb/queries.sql#L1"),
        ("Q1", "https://github.com/serenedb/ClickBench/blob/c0ffee/serenedb/queries.sql#L3")}
    assert ('| [Q1](https://github.com/serenedb/ClickBench/blob/c0ffee/serenedb/queries.sql#L3 '
            '"SELECT a \\|\\| \'b\', \\"c\\" FROM hits;") | hot |') in bench_report.markdown(first)
    run = {"date": "2026-12-24", "id": "51565901234-1", "sha": "2bda391", "branch": "main"}
    assert first["run"] == run
    rows = json.loads((tmp_path / "clickbench-m.large" / "rows.json").read_text())
    assert (rows["benchmark"], rows["label"], rows["machine"], rows["run"]) == ("clickbench", "serenedb", "m.large",
                                                                                run)
    assert len(rows["systems"]) == 6 and len(rows["rows"]) == 6 * 6
    alone = json.loads((tmp_path / "clickbench-m.xlarge" / "comparison.json").read_text())
    assert (alone["note"], alone["failed"]) == ("No published results of other systems.", [])
    assert alone["times"] == first["times"] == pytest.approx({"hot": 3.0, "cold": 6.1})
    assert list(json.loads((tmp_path / "clickbench-m.xlarge" / "rows.json").read_text())["systems"]) == [
        "SereneDB (this run)"]
    assert json.loads((tmp_path / "tpch-m.large" / "comparison.json").read_text())["note"] == (
        "tpch publishes no results of other systems to compare with.")
    assert not (tmp_path / "tpch-m.large" / "rows.json").exists()
    assert "**2 of 3**" in capsys.readouterr().out


def tpc(system, hot, machine="c6a.metal", dataset="tpch_sf10"):
    return {**search(system, hot, timeout=600, dataset=dataset), "machine": machine}


def test_a_dataset_of_analyticsbench_compares_with_its_results_on_the_same_machine_and_dataset(tmp_path):
    files = {"duckdb/results/duckdb_tpch_sf10_c6a.metal.json": json.dumps(tpc("DuckDB", [1.0, 4.0])),
             "duckdb/results/duckdb_tpch_sf10_c6a.4xlarge.json": json.dumps(tpc("DuckDB", [0.1, 0.1], "c6a.4xlarge")),
             "duckdb/results/duckdb_tpch_sf1_c6a.metal.json": json.dumps(tpc("DuckDB", [0.1, 0.1], dataset="tpch_sf1")),
             "serenedb/queries/tpch.sql": "-- Q0\nSELECT 1;\n-- Q1\nSELECT\n  2;\n",
             "serenedb/queries/ssb.sql": "-- Q01 ssb=1.1\nSELECT 11;\n"}
    c, data = BENCHES["tpch"].compare(tpc("SereneDB", [2.0, 2.0]), "c6a.metal", checkout_of(tmp_path, files))
    assert (c["source"], c["score"], c["place"], c["systems"], c["leader"]) == (
        "serenedb/analyticsbench@abc1234 (2026-12-24)", "tpch hot (tpch_sf10)", 1, 2, "DuckDB")
    assert "note" not in c
    assert [(q["query"], q["part"], q["best_system"]) for q in c["queries"] if q["ratio"] > 1] == [
        ("Q0", "hot", "DuckDB"), ("Q0", "cold", "DuckDB")]
    assert list(data["systems"]) == ["SereneDB (this run)", "duckdb/results/duckdb_tpch_sf10_c6a.metal.json"]
    c, data = BENCHES["tpch"].compare(tpc("SereneDB", [2.0, 2.0], "c6a.large"), "c6a.large",
                                      checkout_of(tmp_path, files))
    assert c is None and list(data["systems"]) == ["SereneDB (this run)"]
    checkout = tmp_path / "serenedb/analyticsbench"
    assert BENCHES["tpch"].query_sources(checkout) == {
        "Q0": {"path": "serenedb/queries/tpch.sql", "line": 1, "sql": "SELECT 1;"},
        "Q1": {"path": "serenedb/queries/tpch.sql", "line": 3, "sql": "SELECT 2;"}}
    assert BENCHES["ssb"].query_sources(checkout) == {
        "Q01": {"path": "serenedb/queries/ssb.sql", "line": 1, "sql": "SELECT 11;"}}
    c, _ = BENCHES["ssb"].compare({**tpc("SereneDB", [2.0]), "dataset": "ssb_sf10"}, "c6a.metal", checkout_of(tmp_path, files))
    assert c is None


def test_a_job_with_nobody_to_compare_with_shows_its_times_and_names_the_queries_that_failed(tmp_path, monkeypatch,
                                                                                           capsys):
    monkeypatch.setattr(bench_report, "checkouts", lambda work: checkout_of(work, {}))
    (tmp_path / "work" / "serenedb" / "analyticsbench").mkdir(parents=True)
    ours = tpc("SereneDB", [0.5, 1.0, 600, None], "c6a.large", "ssb_sf10")
    ours["result"][:2] = [[2.0, 0.5, 0.25], [1.0, 1.0, None]]
    (tmp_path / "result.json").write_text(json.dumps(ours))
    assert bench_report.main(["compare", "--benchmark", "ssb", "--result", str(tmp_path / "result.json"), "--machine",
                              "c6a.large", "--label", "sf10", "--work", str(tmp_path / "work"),
                              "--out", str(tmp_path / "out")]) == 0
    hot, cold = "\N{FIRE}", "\N{SNOWFLAKE}\N{VARIATION SELECTOR-16}"
    assert (tmp_path / "out" / "comparison.md").read_text() == (
        f"#### ssb sf10 on c6a.large\n\nAll queries together: {hot} 601 s, {cold} 603 s. "
        "No published results of other systems.\n\nFailed: Q1, Q2, Q3.\n")
    capsys.readouterr()
    assert bench_report.main(["table", "--dir", str(tmp_path / "out")]) == 0
    assert capsys.readouterr().out.splitlines()[4:] == [
        f"| c6a.large | | {hot} 601 s, {cold} 603 s, 3 failed | No published results of other systems. | |", "",
        f"{hot} and {cold}: the hot and the cold times of all queries together."]
    clickbench = {**OURS_CLICKBENCH, "result": [[1.9, 1.0, 1.2], [4.0, 2.0, None]]}
    assert bench_report.measured(clickbench, None) == {"times": {}, "failed": ["Q1"]}


def job_cost(benchmark, label, machine, total):
    return {"benchmark": benchmark, "label": label, "machine": machine, "usd": {"total": total}}


def test_the_table_of_a_run_has_a_row_per_job_with_its_cost(tmp_path, capsys):
    rows = [{"benchmark": "tpch", "label": "10", "machine": "c6a.metal", "place": 1, "systems": 2,
             "ours": 0.97, "unit": "x", "leader": "DuckDB", "leader_score": 1.2},
            {"benchmark": "clickbench", "label": "serenedb", "machine": "m.large", "place": 2, "systems": 3,
             "ours": 1.5, "unit": "x", "leader": "Fast", "leader_score": 1.0, "times": {"hot": 3.0}, "failed": ["Q7"]},
            {"benchmark": "vectorbench", "label": "ci", "machine": "c7i.24xlarge", "note": "No published results."}]
    for i, c in enumerate(rows):
        (tmp_path / str(i)).mkdir()
        (tmp_path / str(i) / "comparison.json").write_text(json.dumps(c))
    def block(name, *jobs):
        return [f"#### {name}", "", "| on | place | this run | best other | cost |",
                "| --- | ---: | ---: | --- | ---: |", *jobs, ""]

    assert bench_report.main(["table", "--dir", str(tmp_path)]) == 0
    assert capsys.readouterr().out.splitlines() == [
        *block("clickbench serenedb", "| m.large | 2 of 3 | x1.50, 1 failed | Fast x1.00 | |"),
        *block("tpch 10", "| c6a.metal | 1 of 2 | x0.97 | DuckDB x1.20 | |"),
        *block("vectorbench ci", "| c7i.24xlarge | | | No published results. | |")][:-1]
    for name, cost in (("0", job_cost("tpch", "10", "c6a.metal", 1.234)),
                       ("3", job_cost("searchbench", "ci", "m7i.8xlarge", 0.5))):
        (tmp_path / name).mkdir(exist_ok=True)
        (tmp_path / name / "cost.json").write_text(json.dumps(cost))
    assert bench_report.main(["table", "--dir", str(tmp_path)]) == 0
    assert capsys.readouterr().out.splitlines() == [
        *block("clickbench serenedb", "| m.large | 2 of 3 | x1.50, 1 failed | Fast x1.00 | |"),
        *block("searchbench ci", "| m7i.8xlarge | | | no result | $0.50 |"),
        *block("tpch 10", "| c6a.metal | 1 of 2 | x0.97 | DuckDB x1.20 | $1.23 |"),
        *block("vectorbench ci", "| c7i.24xlarge | | | No published results. | |"),
        "Cost: $1.73 for the VMs of 2 jobs, from the boot of each VM to the end of its benchmark."]
    assert bench_report.main(["table", "--dir", str(tmp_path / "none")]) == 0
    assert capsys.readouterr().out == ""


def slow(query, part, ratio):
    return {"query": query, "part": part, "ours": ratio, "best": 1.0, "best_system": "Fast", "ratio": ratio}


def test_the_queries_slower_than_the_threshold_are_a_collapsed_table_by_machine_per_benchmark(tmp_path, capsys,
                                                                                             monkeypatch):
    found = [{"benchmark": "clickbench", "label": "serenedb", "machine": "m.large", "place": 2, "systems": 3,
              "ours": 1.5, "unit": "x", "leader": "Fast", "leader_score": 1.0,
              "queries": [slow("Q33", "hot", 75.0), slow("Q1", "hot", 1.1),
                          {**slow("Q5", "cold", 2.0), "url": "https://github.com/o/r/blob/abc1234/q.sql#L6",
                           "sql": "SELECT\n  1;"},
                          slow("Q2", "hot", 1.3), slow("Q9", "hot", 1.2)]},
             {"benchmark": "clickbench", "label": "serenedb", "machine": "m.small", "place": 1, "systems": 3,
              "ours": 1.2, "unit": "x", "leader": "Slow", "leader_score": 1.4, "queries": [slow("Q33", "hot", 60.0)]},
             {"benchmark": "tpch", "label": "10", "machine": "m.large", "place": 2, "systems": 2, "ours": 1.2,
              "unit": "x", "leader": "DuckDB", "leader_score": 1.0,
              "queries": [{**slow("Q7", "cold", 1.25), "best_system": "DuckDB"}, slow("Q100", "hot", 1.05)]},
             {"benchmark": "vectorbench", "label": "ci", "machine": "c7i.24xlarge", "note": "No published results."}]
    for i, c in enumerate(found):
        (tmp_path / str(i)).mkdir()
        (tmp_path / str(i) / "comparison.json").write_text(json.dumps(c))
    (tmp_path / "4").mkdir()
    (tmp_path / "4" / "cost.json").write_text(json.dumps(job_cost("searchbench", "ci", "m7i.8xlarge", 0.5)))
    hot, cold = "\N{FIRE}", "\N{SNOWFLAKE}\N{VARIATION SELECTOR-16}"
    clickbench = ["| query | m.large | m.small |", "| --- | ---: | ---: |",
                  f"| Q33 {hot} | x75 Fast | x60 Fast |",
                  f'| [Q05](https://github.com/o/r/blob/abc1234/q.sql#L6 "SELECT 1;") {cold} | x2.00 Fast | |',
                  f"| Q02 {hot} | x1.30 Fast | |", f"| Q09 {hot} | x1.20 Fast | |"]
    tpch = ["<details><summary>tpch 10: 1 query slower than x1.15 against the fastest other system</summary>", "",
            "| query | m.large |", "| --- | ---: |", f"| Q007 {cold} | x1.25 DuckDB |", "", "</details>"]
    summary = "<details><summary>clickbench serenedb: 4 queries slower than x1.15 against the fastest other system"
    assert bench_report.main(["slower", "--dir", str(tmp_path)]) == 0
    assert capsys.readouterr().out.splitlines() == [summary + "</summary>", "", *clickbench, "", "</details>", "",
                                                    *tpch]
    monkeypatch.setattr(bench_report, "SLOWER_ROWS", 4)
    monkeypatch.setattr(bench_report, "SLOWER_MIN_ROWS", 1)
    assert bench_report.main(["slower", "--dir", str(tmp_path)]) == 0
    assert capsys.readouterr().out.splitlines() == [summary + ", the 2 slowest below</summary>", "", *clickbench[:4],
                                                    "", "</details>", "", *tpch]
    assert bench_report.main(["slower", "--dir", str(tmp_path), "--threshold", "100"]) == 0
    assert capsys.readouterr().out == ""


def test_a_refused_aws_call_says_what_aws_answered(monkeypatch):
    monkeypatch.setattr(bench_report.subprocess, "run", lambda argv, **kw: subprocess.CompletedProcess(
        argv, 254, "", "An error occurred (UnauthorizedOperation) when calling the DescribeSpotPriceHistory operation\n"))
    with pytest.raises(RuntimeError, match=r"aws ec2 describe-spot-price-history failed: An error occurred "
                                           r"\(UnauthorizedOperation\)"):
        bench_report.aws("eu-central-1", "ec2", "describe-spot-price-history", "--instance-types", "c6a.large")


def product(service, family, unit, usd, **attributes):
    return {"service": service, "attributes": {"regionCode": "eu-central-1", "productFamily": family, **attributes},
            "terms": {"OnDemand": {"T": {"priceDimensions": {"D": {"unit": unit, "pricePerUnit": {"USD": usd}}}}}}}


def box(itype, usd, **extra):
    return product("AmazonEC2", "Compute Instance", "Hrs", usd, **{
        "instanceType": itype, "operatingSystem": "Linux", "tenancy": "Shared", "preInstalledSw": "NA",
        "capacitystatus": "Used", "usagetype": f"EUC1-BoxUsage:{itype}", **extra})


PRICE_LIST = [
    box("c7i.24xlarge", "4.8888000000"), box("t3a.small", "0.0216000000"),
    box("c7i.24xlarge", "5.3800000000", tenancy="Dedicated", usagetype="EUC1-DedicatedUsage:c7i.24xlarge"),
    box("c7i.24xlarge", "4.8888000000", capacitystatus="UnusedCapacityReservation"),
    box("c7i.24xlarge", "6.1000000000", preInstalledSw="SQL Web"),
    box("c7i.24xlarge", "4.9000000000", regionCode="eu-west-1", usagetype="EU-BoxUsage:c7i.24xlarge"),
    product("AmazonEC2", "Storage", "GB-Mo", "0.1190000000", volumeApiName="gp2", usagetype="EUC1-EBS:VolumeUsage.gp2"),
    product("AmazonEC2", "Storage", "GB-Mo", "0.0952000000", volumeApiName="gp3", usagetype="EUC1-EBS:VolumeUsage.gp3"),
    product("AmazonEC2", "System Operation", "IOPS-Mo", "0.0060000000", volumeApiName="gp3", group="EBS IOPS",
            usagetype="EUC1-EBS:VolumeP-IOPS.gp3"),
    product("AmazonEC2", "Provisioned Throughput", "GiBps-mo", "48.7424000000", volumeApiName="gp3",
            group="EBS Throughput", usagetype="EUC1-EBS:VolumeP-Throughput.gp3"),
    product("AmazonEC2", "CPU Credits", "vCPU-Hours", "0.0500000000", operatingSystem="Linux",
            usagetype="EUC1-CPUCredits:t3a"),
    product("AmazonEC2", "CPU Credits", "vCPU-Hours", "0.0960000000", operatingSystem="Windows",
            usagetype="EUC1-CPUCredits:t3a"),
    product("AmazonEC2", "CPU Credits", "vCPU-Hours", "0.0400000000", operatingSystem="Linux",
            usagetype="EUC1-CPUCredits:t3"),
    product("AmazonVPC", None, "Hrs", "0.0050000000", group="VPCPublicIPv4Address",
            usagetype="EUC1-PublicIPv4:InUseAddress"),
    product("AmazonVPC", None, "Hrs", "0.0060000000", group="VPCPublicIPv4Address",
            usagetype="EUC1-PublicIPv4:IdleAddress"),
    product("AmazonVPC", None, "Hrs", "0.0080000000", group="VPCIPv4ContiguousBlocks",
            usagetype="EUC1-PublicIPv4:ContiguousBlock")]

START = 1_766_620_800.0
HOUR = 3600.0


class Aws:
    def __init__(self, vm):
        self.vm, self.calls = vm, []

    def __call__(self, region, *argv):
        self.calls.append(argv[:2])
        args = dict(zip(argv[2::2], argv[3::2]))
        if argv[:2] == ("pricing", "get-products"):
            assert region == "us-east-1"
            filters = dict(f.split(",Field=")[1].split(",Value=") for f in argv[argv.index("--filters") + 1:])
            assert all(f.startswith("Type=TERM_MATCH,") for f in argv[argv.index("--filters") + 1:])
            return {"PriceList": [json.dumps({"product": {"attributes": p["attributes"]}, "terms": p["terms"]})
                                  for p in PRICE_LIST if p["service"] == args["--service-code"]
                                  and all(p["attributes"].get(k) == v for k, v in filters.items())]}
        assert region == "eu-central-1"
        if argv[:2] == ("ec2", "describe-spot-price-history"):
            assert (args["--instance-types"], args["--availability-zone"], args["--product-descriptions"]) == (
                self.vm["type"], self.vm["zone"], "Linux/UNIX")
            assert bench_report.datetime.fromisoformat(args["--start-time"]).timestamp() <= START
            return {"SpotPriceHistory": [
                {"Timestamp": bench_report.iso(START + HOUR), "SpotPrice": "0.300000"},
                {"Timestamp": bench_report.iso(START - 2 * HOUR), "SpotPrice": "0.250000"}]}
        assert argv[:2] == ("cloudwatch", "get-metric-statistics") and args["--dimensions"] == (
            f"Name=InstanceId,Value={self.vm['id']}")
        statistic = args["--statistics"]
        values = {"CPUSurplusCreditsCharged": [(START + HOUR, 20.0), (START, 10.0)],
                  "CPUSurplusCreditBalance": [(START + HOUR, 30.0), (START, 5.0)]}[args["--metric-name"]]
        return {"Datapoints": [{"Timestamp": bench_report.iso(t), statistic: v} for t, v in values]}


@pytest.mark.parametrize("vm, machine, usd, parts", [
    ({"id": "i-1", "type": "c7i.24xlarge", "zone": "eu-central-1a", "region": "eu-central-1", "market": "on-demand"},
     "c7i.24xlarge", {"vm": 2 * 4.8888, "cpu_credits": 0.0, "ipv4": 0.01,
                      "disk": 2 * (2000 * 0.0952 + 7000 * 0.006 + 435 / 1024 * 48.7424) / 730},
     "VM $9.78, disk $0.69, public IPv4 $0.01"),
    ({"id": "i-2", "type": "c6a.4xlarge", "zone": "eu-central-1b", "region": "eu-central-1", "market": "spot"},
     "c6a.4xlarge", {"vm": 0.25 + 0.3, "cpu_credits": 0.0, "disk": 2 * 500 * 0.119 / 730, "ipv4": 0.01},
     "VM $0.55, disk $0.16, public IPv4 $0.01"),
    ({"id": "i-3", "type": "t3a.small", "zone": "eu-central-1c", "region": "eu-central-1", "market": "on-demand"},
     "t3a.small", {"vm": 2 * 0.0216, "cpu_credits": (10 + 20 + 30) / 60 * 0.05, "disk": 2 * 500 * 0.119 / 730,
                   "ipv4": 0.01},
     "VM $0.04, CPU credits $0.05, disk $0.16, public IPv4 $0.01")])
def test_a_job_prices_its_vm_from_its_boot_at_the_prices_of_its_market(tmp_path, monkeypatch, capsys, vm, machine,
                                                                        usd, parts):
    fake = Aws(vm)
    monkeypatch.setattr(bench_report, "metadata", lambda: vm)
    monkeypatch.setattr(bench_report, "aws", fake)
    monkeypatch.setattr(bench_report.time, "time", lambda: START + 2 * HOUR)
    monkeypatch.setattr(bench_report, "UPTIME", tmp_path / "uptime")
    (tmp_path / "uptime").write_text(f"{2 * HOUR} 1234.5\n")
    for variable, value in (("SDB_RUN_ID", "9-1"), ("SDB_SHA", "2bda391"), ("SDB_BRANCH", "main")):
        monkeypatch.setenv(variable, value)
    assert bench_report.main(["cost", "--benchmark", "clickbench", "--label", "serenedb", "--machine", machine,
                              "--out", str(tmp_path / "out")]) == 0
    c = json.loads((tmp_path / "out" / "cost.json").read_text())
    assert (c["benchmark"], c["label"], c["machine"], c["instance"], c["hours"]) == (
        "clickbench", "serenedb", machine, vm, 2.0)
    assert (c["run"]["id"], c["run"]["sha"], c["run"]["branch"]) == ("9-1", "2bda391", "main")
    assert c["usd"] == pytest.approx({**usd, "total": sum(usd.values())}, abs=1e-4)
    assert (tmp_path / "out" / "cost.md").read_text() == (
        f"**{bench_report.dollars(sum(usd.values()))}** for 2.00 h of {vm['market']} {vm['type']} in {vm['zone']}, "
        f"from its boot to the end of the benchmark: {parts}.\n")
    assert ("cloudwatch", "get-metric-statistics") in fake.calls if vm["type"] == "t3a.small" else (
        "cloudwatch", "get-metric-statistics") not in fake.calls
    assert capsys.readouterr().out.startswith(f"**{bench_report.dollars(sum(usd.values()))}**")


def test_a_price_the_price_list_does_not_give_once_fails_the_cost(tmp_path, monkeypatch):
    vm = {"id": "i-4", "type": "c6a.large", "zone": "eu-central-1a", "region": "eu-central-1", "market": "on-demand"}
    monkeypatch.setattr(bench_report, "metadata", lambda: vm)
    monkeypatch.setattr(bench_report, "aws", Aws(vm))
    monkeypatch.setattr(bench_report, "UPTIME", tmp_path / "uptime")
    (tmp_path / "uptime").write_text("60.0 1.0\n")
    with pytest.raises(ValueError, match="AmazonEC2 BoxUsage:c6a.large in eu-central-1: 0 prices per Hrs"):
        bench_report.main(["cost", "--benchmark", "clickbench", "--machine", "c6a.large", "--out", str(tmp_path)])
    assert not (tmp_path / "cost.json").exists()
