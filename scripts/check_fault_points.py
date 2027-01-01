#!/usr/bin/env python3
"""Check the scope, definitions and test coverage of fault points."""

import os
import re
import sys

from sources import ROOT, files_with

RECOVERY_DIR = "tests/sqllogic/recovery"
SESSION_DIR = "tests/sqllogic/sdb/faults"
SOURCE_DIRS = ("server", "iresearch", "third_party/dbgen", "third_party/dsdgen", "third_party/linenoise")
TEST_DIR = "tests"

TEST_EXTS = (".test", ".test_slow")
FAULT_WORDS = ("_FAILURE", "FaultPoints::")
SOURCE_EXTS = (".cpp", ".cc", ".hpp", ".hh", ".h", ".ipp", ".tpp")
# Test net for check #3: gtests, header-only test helpers, and the python
# driver tests that drive faults over the wire via `set sdb_faults='...'`.
TESTNET_EXTS = (".cpp", ".cc", ".hpp", ".hh", ".test", ".test_slow", ".py")

# The leading '-' deactivates and is not part of the name. RESET clears all.
SET_FAULT = re.compile(
    r"\bSET\s+(?:(GLOBAL|LOCAL|SESSION)\s+)?sdb_faults\s*(?:=|TO)\s*'-?([^']*)'",
    re.IGNORECASE,
)
SET_FAULT_HEAD = re.compile(r"\b(?:RE)?SET\s+(?:(GLOBAL|LOCAL|SESSION)\s+)?sdb_faults\b", re.IGNORECASE)

# Source-side definitions: SDB_IF_FAILURE("NAME") / SDB_WAIT_ON_FAILURE("NAME")
# / FaultPoints::WaitWhileArmed("NAME").
SOURCE_DEF = re.compile(
    r'(SDB_IF_FAILURE|SDB_WAIT_ON_FAILURE|SDB_PARK_ONCE_ON_FAILURE|SDB_FAILURE_ARMED|SDB_FAILURE_VALUE|'
    r'FaultPoints::WaitWhileArmed|FaultPoints::ParkOnce)'
    r'\s*\(\s*"([^"]+)"'
)
PARK_SUFFIXES = (":parked", ":release")
# Names referenced by C++/python tests (string literal in any of these calls,
# or a SET sdb_faults activation).
TESTNET_LITERAL = re.compile(
    r'(?:SDB_IF_FAILURE|SDB_WAIT_ON_FAILURE|SDB_PARK_ONCE_ON_FAILURE|SDB_FAILURE_ARMED|SDB_FAILURE_VALUE|'
    r'FaultPoints::Arm|FaultPoints::Armed|FaultPoints::ArmedValue|'
    r'FaultPoints::WaitWhileArmed|FaultPoints::ParkOnce)'
    r'\s*\(\s*"([^"]+)"'
)
# Python driver tests activate faults through f-strings (`SET sdb_faults =
# '{name}'`) or, for startup paths, through the SDB_FAULTS environment
# variable, so the activation itself carries no name; the names live in module
# constants by convention: <SOMETHING>_FAULT = "name".
PY_FAULT_CONST = re.compile(r'FAULT\w*\s*=\s*"([^"]+)"')
CPP_NAME_CONST = re.compile(r'constexpr\s+std::string_view\s+(\w+)\s*=\s*"([^"]+)"')

# faults.test is the test of the fault FRAMEWORK itself; its names (some1, some2,
# some3) are synthetic and intentionally have no source definition.
FRAMEWORK_TEST = os.path.join(RECOVERY_DIR, "faults.test")

# Recovery-test fault names whose source definition is a KNOWN pending gap: the
# old code built these dynamically (e.g. StrCat(table->GetName(),
# "_connector_must_one_index")) and the new code has not re-implemented them yet.
# Tracked in https://github.com/serenedb/serenedb/issues/847. Remove entries
# here as the corresponding SDB_IF_FAILURE points land.
KNOWN_MISSING_SOURCE_FAULTS = {
    "idx_update_pk_connector_must_one_index",
    "idx_update_pk_connector_must_two_index",
    "idx_update_nopk_connector_must_one_index",
    "idx_update_nopk_connector_must_two_index",
}

# Source faults that no test exercises yet. Each is a deliberate, documented
# gap rather than a silent skip; remove an entry once a test covers it.
KNOWN_UNTESTED_SOURCE_FAULTS = {
    # Truncate failure injection; no test drives a failed search truncate yet.
    "SereneSearchTruncateFailure",
    # Crash before the drop-task wipes the sequence counter; recovery test pending.
    "crash_before_seq_counter_wipe",
    # Armed only by DuckDB's C++ tests, which wait for their port: #2984 and #2988.
    "async_write_failure_completed",
    "commit_appended",
}


def read(path):
    with open(os.path.join(ROOT, path), encoding="utf-8", errors="replace") as f:
        return f.read()


def lineno(text, pos):
    return text.count("\n", 0, pos) + 1


def may_name_faults(text):
    return any(word in text for word in FAULT_WORDS)


def scan_sources(dirs):
    faults = {}  # name -> "path:line"
    parks = set()
    waits = set()
    for path in files_with(FAULT_WORDS, dirs, SOURCE_EXTS):
        text = read(path)
        for m in SOURCE_DEF.finditer(text):
            kind, name = m.groups()
            faults.setdefault(name, f"{path}:{lineno(text, m.start())}")
            if kind in ("SDB_PARK_ONCE_ON_FAILURE", "FaultPoints::ParkOnce"):
                parks.add(name)
            elif kind in ("SDB_WAIT_ON_FAILURE", "FaultPoints::WaitWhileArmed"):
                waits.add(name)
    return faults, parks, waits


def main():
    errors = []

    # ----- collect source-side definitions -----
    source_faults, park_faults, wait_faults = scan_sources(SOURCE_DIRS)

    # ----- single pass over tests/ (checks #1 and the #3 test net) -----
    test_faults = {}
    exercised = set()  # any test reference, for check #3
    for path in files_with((*FAULT_WORDS, "sdb_faults", "SDB_FAULTS"), (TEST_DIR,), TESTNET_EXTS):
        text = read(path)
        has_set = "sdb_faults" in text or "SDB_FAULTS" in text
        has_lit = may_name_faults(text)
        has_points = "FaultPoints::" in text
        has_env = "SDB_FAULTS" in text
        is_recovery = path.startswith(RECOVERY_DIR + "/")
        is_sqllogic = path.endswith(TEST_EXTS)
        if has_set:
            if is_sqllogic and not is_recovery:
                for m in SET_FAULT_HEAD.finditer(text):
                    if not path.startswith(SESSION_DIR + "/") or (m.group(1) or "").upper() == "GLOBAL":
                        errors.append(f"{path}:{lineno(text, m.start())}: use {SESSION_DIR}/ for session "
                                      f"faults and {RECOVERY_DIR}/ for global faults")
            for m in SET_FAULT.finditer(text):
                name = m.group(2).split("=", 1)[0]
                if not name:  # RESET-like empty activation
                    continue
                exercised.add(name)
                if is_sqllogic:
                    if not is_recovery and (name.startswith("crash_") or "shutdown_on_packet" in name):
                        errors.append(f"{path}:{lineno(text, m.start())}: {name} requires a private server")
                    is_global = (m.group(1) or "").upper() == "GLOBAL"
                    test_faults.setdefault((name, is_global), f"{path}:{lineno(text, m.start())}")
        if has_lit:
            for m in TESTNET_LITERAL.finditer(text):
                exercised.add(m.group(1))
        if path.endswith(".py") and (has_set or has_lit or has_env):
            for m in PY_FAULT_CONST.finditer(text):
                exercised.add(m.group(1))
        if has_points:
            for m in CPP_NAME_CONST.finditer(text):
                if re.search(rf"FaultPoints::\w+\(\s*{m.group(1)}\b", text):
                    exercised.add(m.group(2))

    # ----- check #2: test -> source -----
    for (name, is_global), loc in sorted(test_faults.items()):
        if FRAMEWORK_TEST.replace("\\", "/") in loc:
            continue  # framework test: synthetic names by design
        if name in source_faults:
            continue
        if name.endswith(PARK_SUFFIXES):
            point = name.rsplit(":", 1)[0]
            if point in park_faults or (not is_global and point in wait_faults):
                continue
        if name in KNOWN_MISSING_SOURCE_FAULTS:
            continue  # documented pending gap, issue #847
        errors.append(
            f"{loc}: fault '{name}' is activated by a test but is not defined in "
            "C++ source (no SDB_IF_FAILURE/SDB_WAIT_ON_FAILURE/"
            "SDB_PARK_ONCE_ON_FAILURE/FaultPoints::WaitWhileArmed/"
            "FaultPoints::ParkOnce literal in server/, iresearch/ or third_party/{dbgen,dsdgen,linenoise})"
        )

    # ----- check #3: source -> test -----
    for name, loc in sorted(source_faults.items()):
        if name in exercised:
            continue
        if name in KNOWN_UNTESTED_SOURCE_FAULTS:
            continue
        errors.append(
            f"{loc}: fault '{name}' is defined in C++ source but no test exercises "
            "it (add a recovery .test, a gtest reference, or a python driver-test "
            "*_FAULT constant)"
        )

    for e in errors:
        print(e, file=sys.stderr)
    return 1 if errors else 0


if __name__ == "__main__":
    sys.exit(main())
