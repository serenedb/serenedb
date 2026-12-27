"""Forbid hardcoded /tmp paths in sqllogic tests.

Tests that write to a literal /tmp pollute a shared, non-isolated directory and
race across concurrent runs. Use ${__TEST_DIR__} instead -- the harness gives
each test file its own auto-cleaned temp dir (see sqllogictest-rs README).

A /tmp reference is allowed only if it appears in EXCEPTIONS below: doc-comment
examples and raw-doc display lines that illustrate behavior but never run.
"""
import re

# /tmp as a path token: matches /tmp, /tmp/, /tmp', "/tmp" ... but not /tmpfoo.
TMP_RE = re.compile(r"/tmp(?=$|[/'\"\s,);])")

# relpath -> substrings that may legitimately contain /tmp on a single line.
EXCEPTIONS = {
    # Doc comments illustrating read_*/glob PK-shape behavior; never executed.
    "tests/sqllogic/sdb/pg/index/inverted_index_read_text.test": (
        "read_text('/tmp/x.md')",
        "read_text('/tmp/*.md')",
        "don't share /tmp",
    ),
    "tests/sqllogic/sdb/pg/index/inverted_index_view_glob.test": (
        "read_parquet('/tmp/*.parquet')",
        "read_csv('/tmp/*.csv')",
        "read_json('/tmp/*.jsonl')",
    ),
    "tests/sqllogic/sdb/pg/site_docs/search/files-and-data-lakes.test": (
        "TO '/tmp/logs.parquet'",
        "TO '/tmp/logs.csv'",
        "read_parquet('/tmp/logs.parquet')",
        "read_csv('/tmp/logs.csv')",
    ),
    "tests/sqllogic/any/duck/copy/csv/unquoted_escape/human_eval_internet.test_slow": (
        "mysqld --secure-file-priv=/tmp",
        "INTO OUTFILE '/tmp/human_eval.",
        "docker cp tmp-gen-csv:/tmp/human_eval.",
    ),
}


def check(source):
    if "/tmp" not in source.text:
        return
    allowed = EXCEPTIONS.get(source.path, ())
    for number, line in enumerate(source.lines, start=1):
        if TMP_RE.search(line) and not any(needle in line for needle in allowed):
            yield number, "hardcoded /tmp path: ${__TEST_DIR__}/... is a directory of the test's own, cleaned up after it"
