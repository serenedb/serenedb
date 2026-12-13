#include "iresearch/main/builtin_extensions.hpp"

#include "iresearch/main/database.hpp"
#include "iresearch/main/extension/extension_loader.hpp"

namespace duckdb {

namespace {

struct BuiltinExtension {
	const char *name;
	void (*entry)(ExtensionLoader &loader);
};

constexpr BuiltinExtension BUILTIN_EXTENSIONS[] = {
#ifdef IRESEARCH_BENCH
    {"icu", RegisterIcuExtension},
#else
    {"core_functions", RegisterCoreFunctionsExtension},
    {"parquet", RegisterParquetExtension},
#ifdef SDB_TPC_EXTENSIONS
    {"tpch", RegisterTpchExtension},
    {"tpcds", RegisterTpcdsExtension},
#endif
    {"json", RegisterJsonExtension},
    {"httpfs", RegisterHttpfsExtension},
    {"avro", RegisterAvroExtension},
    {"iceberg", RegisterIcebergExtension},
    {"postgres_scanner", RegisterPostgresScannerExtension},
    {"autocomplete", RegisterAutocompleteExtension},
    {"icu", RegisterIcuExtension},
    {"inet", RegisterInetExtension},
    {"azure", RegisterAzureExtension},
    {"spatial", RegisterSpatialExtension},
    {"markdown", RegisterMarkdownExtension},
    {"pdf", RegisterPdfExtension},
    {"clickhouse_scanner", RegisterClickhouseScannerExtension},
    {"arrow", RegisterArrowExtension},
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
