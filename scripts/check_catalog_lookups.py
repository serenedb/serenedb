#!/usr/bin/env python3
import os
import re
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from fix_enum_trailing_comma import blanked  # noqa: E402

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
PLANNER = "third_party/duckdb/src/planner"
FUNCTIONS = "third_party/duckdb/src/function"
EXTENSIONS = "third_party/duckdb/extension"
ICEBERG = "third_party/duckdb_iceberg/src"
EXECUTION = "third_party/duckdb/src/execution"
SERVER = "server"
DIRECT_LOOKUP = re.compile(r"Catalog::(?:GetEntry(?:<[\w:]+>)?|GetSchema)\(\s*([^,()]*)")
INSTANCE_LOOKUP = re.compile(r"(?:\.|->)\s*(?:GetEntry|GetSchema)(?:<[\w:]+>)?\(\s*([^,()]*(?:\([^()]*\))?)")
INTERNAL_FIRST_ARGUMENT = re.compile(r"context|transaction|Transaction|\bctx\b")
ROUTED_ARGUMENTS = frozenset({"retriever", "entry_retriever"})
ALLOWED = {
    f"{PLANNER}/binder/statement/bind_create.cpp": 3,
    f"{PLANNER}/binder/statement/bind_create_table.cpp": 3,
    f"{PLANNER}/binder/statement/bind_detach.cpp": 1,
    f"{PLANNER}/binder/statement/bind_grant.cpp": 1,
    f"{PLANNER}/binder/tableref/bind_pivot.cpp": 1,
    f"{PLANNER}/operator/logical_create.cpp": 1,
    f"{PLANNER}/operator/logical_create_index.cpp": 2,
    f"{PLANNER}/operator/logical_create_table.cpp": 1,
    f"{PLANNER}/operator/logical_delete.cpp": 1,
    f"{PLANNER}/operator/logical_insert.cpp": 1,
    f"{PLANNER}/operator/logical_merge_into.cpp": 1,
    f"{PLANNER}/operator/logical_update.cpp": 1,
    f"{PLANNER}/binder_privileges.cpp": 2,
    f"{FUNCTIONS}/aggregate/distributive/minmax.cpp": 1,
    f"{FUNCTIONS}/function_binder.cpp": 1,
    f"{FUNCTIONS}/scalar/sequence/nextval.cpp": 1,
    f"{FUNCTIONS}/table/read_duckdb.cpp": 1,
    f"{FUNCTIONS}/table/table_scan.cpp": 2,
    f"{EXTENSIONS}/core_functions/scalar/generic/system_functions.cpp": 2,
    f"{EXTENSIONS}/tpcds/dsdgen/dsdgen.cpp": 2,
    f"{EXTENSIONS}/tpch/dbgen/dbgen.cpp": 2,
    f"{ICEBERG}/catalog/rest/catalog_entry/schema/iceberg_schema_entry.cpp": 6,
    f"{ICEBERG}/catalog/rest/iceberg_catalog.cpp": 2,
    f"{ICEBERG}/catalog/rest/storage/iceberg_table_secret_provider.cpp": 1,
    f"{ICEBERG}/catalog/rest/transaction/iceberg_transaction.cpp": 1,
    f"{ICEBERG}/maintenance/maintenance_table_loader.cpp": 1,
    f"{EXECUTION}/operator/persistent/csv_rejects_table.cpp": 4,
    f"{EXECUTION}/operator/schema/physical_create_index.cpp": 1,
    f"{EXECUTION}/operator/schema/physical_create_trigger.cpp": 1,
    f"{EXECUTION}/operator/schema/physical_drop.cpp": 3,
    f"{EXECUTION}/physical_plan/plan_create.cpp": 1,
    f"{EXECUTION}/physical_plan/plan_delete.cpp": 1,
    f"{SERVER}/catalog/catalog_subscription.cpp": 1,
    f"{SERVER}/connector/duckdb_physical_create_index.cpp": 1,
    f"{SERVER}/connector/duckdb_reindex_function.cpp": 1,
    f"{SERVER}/connector/functions/es.cpp": 1,
    f"{SERVER}/connector/index_source_external_lookup.cpp": 1,
    f"{SERVER}/connector/index_source_native.cpp": 1,
    f"{SERVER}/connector/view_fast_path.cpp": 1,
    f"{SERVER}/docs/builder/docs_loader.cpp": 1,
    f"{SERVER}/pg/catalog/builtin/builtin.cpp": 1,
    f"{SERVER}/pg/catalog/engine/scan_function.cpp": 1,
    f"{SERVER}/pg/catalog/engine/system_source.cpp": 1,
    f"{SERVER}/pg/catalog/functions/pg_catalog/dbsize.cpp": 1,
    f"{SERVER}/pg/catalog/tables/pg_catalog/pg_subscription_rel.cpp": 1,
    f"{SERVER}/pg/catalog/utils/lookup.cpp": 1,
    f"{SERVER}/pg/catalog/utils/session.cpp": 2,
    f"{SERVER}/replication/sync_session.cpp": 1,
}
ROUTE = {
    PLANNER: "resolve names through the binder's entry_retriever",
    FUNCTIONS: "resolve a name the function takes through its input's binder",
    EXTENSIONS: "resolve a name the function takes through its input's binder",
    ICEBERG: "resolve a name the function takes through its input's binder",
    EXECUTION: "let the binder resolve the name and execute on the entry it found, qualified",
    SERVER: "resolve a name the client wrote through a binder's entry_retriever, or a CatalogEntryRetriever on the context outside a binder",
}


def direct_lookups(path):
    with open(path, encoding="utf-8") as source:
        text = blanked(source.read())
    starts = [match.start() for match in DIRECT_LOOKUP.finditer(text) if match.group(1).strip() not in ROUTED_ARGUMENTS]
    starts += [
        match.start()
        for match in INSTANCE_LOOKUP.finditer(text)
        if INTERNAL_FIRST_ARGUMENT.search(match.group(1))
    ]
    return sorted(text.count("\n", 0, start) + 1 for start in starts)


def main():
    failed = False
    script = os.path.relpath(__file__, ROOT)
    for tree, route in ROUTE.items():
        top = os.path.join(ROOT, tree)
        if not os.path.isdir(top):
            continue
        walked = set()
        for directory, _, files in os.walk(top):
            for name in sorted(files):
                if not name.endswith(".cpp"):
                    continue
                path = os.path.join(directory, name)
                relative = os.path.relpath(path, ROOT)
                walked.add(relative)
                lines = direct_lookups(path)
                allowed = ALLOWED.get(relative, 0)
                if len(lines) == allowed:
                    continue
                failed = True
                where = f" (lines {', '.join(str(line) for line in lines)})" if lines else ""
                fix = (
                    f"{route}, which checks schema USAGE and cross-database CONNECT, or raise the count in "
                    f"{script} for an internal lookup"
                    if len(lines) > allowed
                    else f"lower the count in {script}"
                )
                print(
                    f"{relative}: {len(lines)} direct catalog lookups{where}, {allowed} allowed: {fix}",
                    file=sys.stderr,
                )
        for relative in sorted(ALLOWED):
            if relative.startswith(f"{tree}/") and relative not in walked:
                failed = True
                print(f"{relative}: listed in {script} but not found: remove it", file=sys.stderr)
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
