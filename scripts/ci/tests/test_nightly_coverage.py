import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "scripts" / "ci"), str(ROOT / "scripts" / "coverage")]

import nightly  # noqa: E402
import report  # noqa: E402


@pytest.mark.parametrize("path, where", [
    ("server/connector/functions/string.cpp", ("server", "server/connector", "functions")),
    ("server/auth/auth.cpp", ("server", "server/auth", "")),
    ("server/serened_static_extension_loader.c", ("server", "server", "")),
    ("iresearch/search/top/top_scorer.cpp", ("iresearch", "iresearch/search", "top")),
    ("iresearch/common/types/vector.cpp", ("iresearch", "iresearch/common", "types")),
    ("iresearch/common/helper.hpp", ("iresearch", "iresearch/common", "")),
    ("iresearch/duckdb.h", ("iresearch", "iresearch", "")),
    ("iresearch/parquet/writer/primitive_column_writer.hpp", ("iresearch", "iresearch/parquet", "writer")),
    ("third_party/re2/re2/re2.cc", ("re2", "re2", "re2")),
    ("third_party/croaring/src/roaring.c", ("croaring", "croaring", "")),
    ("third_party/croaring/include/roaring/roaring.h", ("croaring", "croaring", "roaring")),
    ("third_party/re2/third_party/fmt/format.cc", None),
    ("generated/server/serialization/nodes.cpp", ("generated", "generated", "server")),
])
def test_components_follow_each_projects_layout(path, where):
    assert nightly.locate(path) == where


def record(path, hit, found):
    return (f"SF:{path}\nFNF:2\nFNH:1\nDA:1,{int(hit > 0)}\nDA:2,0\nBRF:2\nBRH:1\nLF:{found}\nLH:{hit}\n"
            "end_of_record\n")


def source_tree(root, *paths):
    for path in paths:
        (root / path).parent.mkdir(parents=True, exist_ok=True)
        (root / path).touch()
    return root


def test_the_report_counts_the_projects_built_with_coverage_without_what_they_vendor(tmp_path):
    root = source_tree(tmp_path, "server/connector/scan/scan.cpp", "iresearch/common/types/vector.cpp",
                       "iresearch/common/types/vector.hpp")
    text = "".join([
        record("server/connector/scan/scan.cpp", 3, 4),
        record("iresearch/common/types/vector.cpp", 1, 2),
        record("iresearch/common/types/vector.hpp", 2, 2),
        record("third_party/re2/third_party/fmt/format.cc", 0, 9),
        record("third_party/curl/include/curl/curl.h", 0, 5),
        record("third_party/re2/re2/re2.cc", 5, 10),
    ])
    written = []
    components = nightly.collect(text, written.append, root)
    assert sorted(components) == ["iresearch/common", "re2", "server/connector"]
    common = components["iresearch/common"]
    assert common["lines"] == [3, 4]
    assert common["subdirs"]["types"]["lines"] == [3, 4]
    assert common["functions"] == [2, 4]
    assert common["branches"] == [2, 4]
    files = [line[3:].strip() for line in written if line.startswith("SF:")]
    assert files == ["server/connector/scan/scan.cpp", "iresearch/common/types/vector.cpp",
                     "iresearch/common/types/vector.hpp", "third_party/re2/re2/re2.cc"]
    assert written.count("end_of_record\n") == 4


def test_code_that_is_not_in_the_repository_is_generated_and_counts_as_other(tmp_path):
    root = source_tree(tmp_path, "server/parser/parser.cpp", "iresearch/index/reader.cpp")
    text = "".join([
        record("server/parser/parser.cpp", 3, 4),
        record("server/parser/peg/transformer/generated.cpp", 1, 8),
        record("server/session/settings/config_options.gen.inc", 2, 4),
        record("iresearch/index/reader.cpp", 2, 2),
        record("iresearch/serialization/nodes.cpp", 1, 2),
        record("third_party/re2/re2/re2.cc", 5, 10),
    ])
    written = []
    components = nightly.collect(text, written.append, root)
    assert sorted(components) == ["generated", "iresearch/index", "re2", "server/parser"]
    assert components["server/parser"]["lines"] == [3, 4]
    assert components["generated"]["lines"] == [4, 14]
    assert components["generated"]["subdirs"]["server"]["lines"] == [3, 12]
    table = {key: c["lines"] for key, _, c, _ in nightly.rows(meta(components))}
    assert table["[server]"] == [3, 4]
    assert table["[iresearch]"] == [2, 2]
    assert table["[other]"] == [9, 24]
    lines = "".join(written).splitlines(keepends=True)
    assert sorted(nightly.gaps(lines, "generated/server")) == [
        "generated/server/parser/peg/transformer/generated.cpp",
        "generated/server/session/settings/config_options.gen.inc"]


def counts(hit, found):
    return {"lines": [hit, found], "functions": [1, 1], "branches": [1, 2]}


def meta(components, date="2026-10-30", sha="0123456789abcdef"):
    return {"run": "1-1", "sha": sha, "label": "dev/x86_64, 4 shards", "date": date,
            "components": components}


def test_a_large_component_lists_its_large_subdirectories_and_the_rest_together():
    big = nightly.SPLIT_LINES
    part = nightly.SUBDIR_LINES
    components = {
        "iresearch/common": {**counts(big - 100, big), "subdirs": {
            "types": counts(part - 50, part), "adbc": counts(0, big - part - 10), "enums": counts(5, 9),
            "": counts(1, 1)}},
        "iresearch/storage": {**counts(big - 1, big), "subdirs": {
            "": counts(big - 1, big)}},
        "re2": {**counts(5, 10), "subdirs": {"re2": counts(5, 10)}},
    }
    keys = [key for key, _, _, _ in nightly.rows(meta(components))]
    assert keys == ["*", "[iresearch]", "iresearch/common", "iresearch/common/adbc", "iresearch/common/types",
                    "iresearch/common (rest)", "iresearch/storage", "[other]", "re2"]
    rest = {key: c for key, _, c, _ in nightly.rows(meta(components))}["iresearch/common (rest)"]
    assert rest["lines"] == [6, 10]


def test_the_report_compares_with_the_last_nightly_and_warns_when_coverage_drops():
    before = meta({
        "server/network": {**counts(900, 1000), "subdirs": {}},
        "server/utils": {**counts(95, 100), "subdirs": {}},
        "iresearch/index": {**counts(500, 1000), "subdirs": {}},
    }, date="2026-10-29", sha="fedcba9876543210")
    after = meta({
        "server/network": {**counts(870, 1000), "subdirs": {}},
        "server/utils": {**counts(90, 100), "subdirs": {}},
        "iresearch/index": {**counts(510, 1000), "subdirs": {}},
        "iresearch/store": {**counts(1, 2), "subdirs": {}},
    })
    body, warnings = nightly.render(after, before)
    assert warnings == ["all: lines 70.0% (-1.2 since 2026-10-29), 26 more uncovered lines",
                        "server/network: lines 87.0% (-3.0 since 2026-10-29), 30 more uncovered lines"]
    assert "against the nightly of 2026-10-29 (`fedcba987`)" in body
    assert "| server/utils | 90.0% | -5.0 | 100.0% | 50.0% | 10 |" in body
    assert "| iresearch/index | 51.0% | +1.0 | 100.0% | 50.0% | 490 |" in body
    assert "| iresearch/store | 50.0% |  | 100.0% | 50.0% | 1 |" in body
    assert "<details><summary>server: 2 components</summary>" in body
    first, _ = nightly.render(after, None)
    assert "no earlier nightly coverage to compare with" in first
    assert "⚠" not in first


def test_the_last_nightly_is_the_newest_run_of_main_but_this_one():
    found = [["7", "main", "2026-10-28T05:00:00Z"], ["9", "main", "2026-10-30T05:00:00Z"],
             ["8", "mbkkt/ci", "2026-10-29T09:00:00Z"], ["6", "main", "2026-10-27T05:00:00Z"]]
    assert nightly.latest_run(found) == "9"
    assert nightly.latest_run(found, 9) == "7"
    assert nightly.latest_run([], 9) is None


def test_show_finds_a_component_its_subdirectory_or_a_path():
    text = "".join([
        record("iresearch/common/types/vector.cpp", 1, 2),
        record("iresearch/common/types/vector.hpp", 2, 2),
        record("iresearch/execution/operator/join/physical_hash_join.cpp", 0, 2),
    ])
    lines = text.splitlines(keepends=True)
    assert sorted(nightly.gaps(lines, "iresearch/common")) == [
        "iresearch/common/types/vector.cpp", "iresearch/common/types/vector.hpp"]
    assert sorted(nightly.gaps(lines, "iresearch/common/types")) == sorted(nightly.gaps(lines, "iresearch/common"))
    found = nightly.gaps(lines, "iresearch/execution/operator/join")
    assert found == {"iresearch/execution/operator/join/physical_hash_join.cpp":
                     {"lines": [0, 2], "missed": [1, 2], "branches": 0}}
    assert nightly.gaps(lines, "iresearch/execution/operator/jo") == {}


def test_the_nightly_coverage_is_part_of_the_report():
    body, _ = report.build_report([], [], {}, "https://example.com/runs/1",
                                  whole_coverage="**Coverage** of `0123456789` (dev/x86_64)\n")
    assert "**Coverage** of `0123456789` (dev/x86_64)" in body
