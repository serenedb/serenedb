#include "iresearch/main/database.hpp"
#include "iresearch/main/extension/extension_loader.hpp"

extern "C" {
DUCKDB_CPP_EXTENSION_ENTRY(icu, loader);
#ifndef IRESEARCH_BENCH
DUCKDB_CPP_EXTENSION_ENTRY(core_functions, loader);
DUCKDB_CPP_EXTENSION_ENTRY(parquet, loader);
#ifdef SDB_TPC_EXTENSIONS
DUCKDB_CPP_EXTENSION_ENTRY(tpch, loader);
DUCKDB_CPP_EXTENSION_ENTRY(tpcds, loader);
#endif
DUCKDB_CPP_EXTENSION_ENTRY(json, loader);
DUCKDB_CPP_EXTENSION_ENTRY(httpfs, loader);
DUCKDB_CPP_EXTENSION_ENTRY(avro, loader);
DUCKDB_CPP_EXTENSION_ENTRY(iceberg, loader);
DUCKDB_CPP_EXTENSION_ENTRY(postgres_scanner, loader);
DUCKDB_CPP_EXTENSION_ENTRY(autocomplete, loader);
DUCKDB_CPP_EXTENSION_ENTRY(inet, loader);
DUCKDB_CPP_EXTENSION_ENTRY(azure, loader);
DUCKDB_CPP_EXTENSION_ENTRY(spatial, loader);
DUCKDB_CPP_EXTENSION_ENTRY(markdown, loader);
DUCKDB_CPP_EXTENSION_ENTRY(clickhouse_scanner, loader);
DUCKDB_CPP_EXTENSION_ENTRY(arrow, loader);
#endif
}

namespace duckdb {

namespace {

struct BuiltinExtension {
	const char *name;
	void (*entry)(ExtensionLoader &loader);
};

constexpr BuiltinExtension BUILTIN_EXTENSIONS[] = {
#ifdef IRESEARCH_BENCH
    {"icu", icu_duckdb_cpp_init},
#else
    {"core_functions", core_functions_duckdb_cpp_init},
    {"parquet", parquet_duckdb_cpp_init},
#ifdef SDB_TPC_EXTENSIONS
    {"tpch", tpch_duckdb_cpp_init},
    {"tpcds", tpcds_duckdb_cpp_init},
#endif
    {"json", json_duckdb_cpp_init},
    {"httpfs", httpfs_duckdb_cpp_init},
    {"avro", avro_duckdb_cpp_init},
    {"iceberg", iceberg_duckdb_cpp_init},
    {"postgres_scanner", postgres_scanner_duckdb_cpp_init},
    {"autocomplete", autocomplete_duckdb_cpp_init},
    {"icu", icu_duckdb_cpp_init},
    {"inet", inet_duckdb_cpp_init},
    {"azure", azure_duckdb_cpp_init},
    {"spatial", spatial_duckdb_cpp_init},
    {"markdown", markdown_duckdb_cpp_init},
    {"clickhouse_scanner", clickhouse_scanner_duckdb_cpp_init},
    {"arrow", arrow_duckdb_cpp_init},
#endif
};

} // namespace

void DatabaseInstance::RegisterBuiltinExtensions() {
	for (auto &extension : BUILTIN_EXTENSIONS) {
		ExtensionLoader loader(*this, extension.name);
		extension.entry(loader);
	}
}

} // namespace duckdb
