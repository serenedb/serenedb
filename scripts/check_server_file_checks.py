"""Check that a server file is checked where it is opened, not by a test of the roles that may open it."""
import re

CAPABILITY_TEST = re.compile(
    r"\bPrivilegeTarget::Role\(\s*(?:duckdb::)?RoleCapability::(?:Read|Write)ServerFiles\b"
)
ALLOWED = {
    "server/planner/binder/tableref/base_table.cpp",
    "server/catalog/catalog_subscription.cpp",
    "server/function/search/tokenizer_functions.cpp",
}


def check(source):
    if "PrivilegeTarget::Role" in source.text and source.path not in ALLOWED:
        for m in CAPABILITY_TEST.finditer(source.code):
            yield source.line(m.start()), (
                "open the file instead: every open asks ClientContext::CheckFileAccess (a place that names a file "
                "without opening it is listed in scripts/check_server_file_checks.py)")
