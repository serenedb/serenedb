import json
import subprocess
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[3]
SCRIPT = ROOT / "scripts" / "send_notification.bash"
OK = '{"ok":true,"result":{"message_id":1}}'
FAKE_CURL = """#!/usr/bin/env python3
import json, os, sys
with open(os.environ["FAKE_CURL_LOG"], "a") as f:
    f.write(json.dumps(sys.argv[1:]) + "\\n")
sys.stdout.write(os.environ["FAKE_RESPONSE"])
"""


def notify(tmp_path, response=OK, **env):
    (tmp_path / "bin").mkdir(exist_ok=True)
    (tmp_path / "bin" / "curl").write_text(FAKE_CURL)
    (tmp_path / "bin" / "curl").chmod(0o755)
    log = tmp_path / "curl.jsonl"
    log.unlink(missing_ok=True)
    environ = {"PATH": f"{tmp_path / 'bin'}:/usr/bin:/bin", "FAKE_CURL_LOG": str(log), "FAKE_RESPONSE": response,
               "TG_TOKEN": "123:abc", "TG_CHAT_ID": "-100", "TG_THREAD_ID_MAIN": "51", "TG_THREAD_ID_BUILD": "53",
               "JOB_STATUS": "success", "BRANCH": "main", "ACTOR": "someone", "RUN_NAME": "serenedb | benchmarks on AWS",
               "RUN_NUMBER": "7", "RUN_URL": "https://github.com/o/r/actions/runs/9", **env}
    res = subprocess.run(["bash", str(SCRIPT)], env=environ, capture_output=True, text=True, timeout=60)
    assert res.returncode == 0, res.stderr
    calls = [json.loads(line) for line in log.read_text().splitlines()]
    assert len(calls) == 1
    return calls[0], res.stdout


def form(argv):
    return dict(argv[i + 1].split("=", 1) for i, a in enumerate(argv) if a == "--form-string")


def test_a_notification_is_plain_text_without_a_markdown_report(tmp_path):
    argv, out = notify(tmp_path)
    assert argv[-1] == "https://api.telegram.org/bot123:abc/sendMessage"
    assert form(argv) == {"text": "✅ @someone SUCCESS: BRANCH=main serenedb | benchmarks on AWS #7 "
                                  "https://github.com/o/r/actions/runs/9",
                          "chat_id": "-100", "message_thread_id": "51",
                          "link_preview_options": '{"is_disabled":true}'}
    assert "WARNING" not in out
    (tmp_path / "empty.md").write_text("")
    argv, _ = notify(tmp_path, BENCH_MARKDOWN_FILE=str(tmp_path / "empty.md"))
    assert argv[-1].endswith("/sendMessage")


def test_each_kind_of_warning_has_its_own_lines(tmp_path):
    argv, _ = notify(tmp_path, COVERAGE_WARNINGS="⚠ all: lines 80.0%", BENCH_WARNINGS="tpch: 1 worse",
                     HEADER_WARNINGS="⚠ server/CMakeLists.txt: remove server/a.hpp")
    assert form(argv)["text"].endswith("/runs/9\nCoverage:\n⚠ all: lines 80.0%\nBenchmarks:\ntpch: 1 worse\n"
                                       "Precompiled headers:\n⚠ server/CMakeLists.txt: remove server/a.hpp")


def test_a_markdown_report_goes_below_the_escaped_lines_as_a_rich_message(tmp_path):
    report = "| benchmark | on | cost |\n| --- | --- | ---: |\n| tpch 10 | c6a.metal | $0.42 |\n"
    (tmp_path / "report.md").write_text(report)
    argv, out = notify(tmp_path, BRANCH="pashandor789/bench_report", JOB_STATUS="failure", JOB_STATUS_BENCH="failure",
                       BENCH_MARKDOWN_FILE=str(tmp_path / "report.md"))
    assert argv[-1] == "https://api.telegram.org/bot123:abc/sendRichMessage"
    assert argv[argv.index("--header") + 1] == "Content-Type: application/json"
    body = json.loads(argv[argv.index("--data-binary") + 1])
    assert (body["chat_id"], body["message_thread_id"]) == ("-100", 53)
    assert body["rich_message"]["markdown"] == (
        "💥 @someone FAILURE: BRANCH\\=pashandor789/bench\\_report serenedb \\| benchmarks on AWS \\#7 "
        "https://github.com/o/r/actions/runs/9\\\nJobs:\\\n  💥 BENCH: failure\n\n" + report.rstrip("\n"))
    assert "WARNING" not in out


@pytest.mark.parametrize("response", ['{"ok":false,"error_code":400,"description":"Bad Request: can\'t parse"}', ""])
def test_a_refused_notification_says_why_and_the_job_goes_on(tmp_path, response):
    _, out = notify(tmp_path, response=response)
    assert out.splitlines()[-1] == f"WARNING: Failed to send notification: {response}"
