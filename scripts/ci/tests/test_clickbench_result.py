import json
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "scripts" / "ci")]

import clickbench_result  # noqa: E402

TEMPLATE = {"system": "SereneDB", "proprietary": "no", "hardware": "cpu", "tuned": "no", "tags": ["C++"]}
LOG = """\
bench: starting serened
Load time: 123.456
Startup time: 0.512
[0.120,0.020,0.019],
[1.5,null,0.9],
bench: a line about a retry
[0.3,0.2,0.25],
Concurrent QPS: 17.25
Concurrent error ratio: 0.000
Data size: 15012345678
"""


def test_a_log_turns_into_the_result_clickbench_keeps_per_machine():
    result = clickbench_result.parse(LOG, TEMPLATE, "c6a.4xlarge", "2026-12-21", 3)
    assert list(result) == ["system", "date", "machine", "cluster_size", "proprietary", "hardware", "tuned", "tags",
                            "load_time", "data_size", "concurrent_qps", "concurrent_error_ratio", "startup_time",
                            "result"]
    assert result["result"] == [[0.12, 0.02, 0.019], [1.5, None, 0.9], [0.3, 0.2, 0.25]]
    assert (result["load_time"], result["data_size"], result["startup_time"]) == (123.456, 15012345678, 0.512)
    assert (result["concurrent_qps"], result["concurrent_error_ratio"]) == (17.25, 0.0)
    assert (result["system"], result["machine"], result["date"]) == ("SereneDB", "c6a.4xlarge", "2026-12-21")


def test_a_run_that_did_not_finish_has_no_result():
    with pytest.raises(ValueError, match="the log has 3 of 43 queries: the run did not finish"):
        clickbench_result.parse(LOG, TEMPLATE, "c6a.4xlarge", "2026-12-21", 43)
    with pytest.raises(ValueError, match="and no data_size"):
        clickbench_result.parse(LOG.replace("Data size: 15012345678\n", ""), TEMPLATE, "c6a.4xlarge", "d", 3)


def test_the_command_writes_the_result_and_summarizes_it(tmp_path, capsys):
    entry = tmp_path / "serenedb"
    entry.mkdir()
    (entry / "template.json").write_text(json.dumps(TEMPLATE))
    (entry / "queries.sql").write_text("SELECT 1;\nSELECT 2;\n\nSELECT 3;\n")
    (tmp_path / "run.log").write_text(LOG)
    out = tmp_path / "out" / "result.json"
    assert clickbench_result.main(["make", "--log", str(tmp_path / "run.log"), "--entry", str(entry),
                                   "--machine", "c6a.metal", "--out", str(out)]) == 0
    assert json.loads(out.read_text())["machine"] == "c6a.metal"
    capsys.readouterr()
    assert clickbench_result.main(["summary", str(out)]) == 0
    assert capsys.readouterr().out == ("- SereneDB on c6a.metal: load 123 s, 15.0 GB, cold 1.92 s, hot 1.12 s, "
                                       "1 queries with a failed try\n")
    with pytest.raises(SystemExit, match="usage"):
        clickbench_result.main([])


def test_a_vectorbench_result_is_summarized_by_its_groups():
    result = {"system": "SereneDB", "machine": "c7i.24xlarge", "load_time": 812.4, "disk_bytes": 22_000_000_000,
              "groups": [{"key": "none/10", "status": "ok"}, {"key": "eq-1/10", "status": "ok"},
                         {"key": "range-1/10", "status": "unsupported"}]}
    assert clickbench_result.summary(result) == "- SereneDB on c7i.24xlarge: load 812 s, 22.0 GB, 2 of 3 groups measured"


def test_a_search_game_result_is_summarized_by_its_commands():
    queries = [{"query": "the", "count": 9, "duration": [1500, 2000]}, {"query": "a b", "count": 0, "duration": []},
               {"query": "c", "count": 3, "duration": [500]}]
    result = {"details": {}, "machine": "c7i.2xlarge", "results": {"TOP_100": {"iresearch": queries},
                                                                    "COUNT": {"iresearch": queries[:1]}}}
    assert clickbench_result.summary(result) == ("- on c7i.2xlarge: iresearch COUNT 0.00 s over 1 of 1 queries, "
                                                 "iresearch TOP_100 0.00 s over 2 of 3 queries")
