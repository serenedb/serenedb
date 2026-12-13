#include "iresearch/main/builtins.hpp"

#include "iresearch/main/database.hpp"
#include "iresearch/function/built_in_functions.hpp"

namespace duckdb {

void DatabaseInstance::RegisterBuiltins() {
	BuiltinFunctions builtins(*this);
#ifdef IRESEARCH_BENCH
	RegisterIcu(builtins);
#else
	RegisterCoreFunctions(builtins);
	RegisterParquet(builtins);
#ifdef SDB_TPC_EXTENSIONS
	RegisterTpch(builtins);
	RegisterTpcds(builtins);
#endif
	RegisterJson(builtins);
	RegisterHttpfs(builtins);
	RegisterAvro(builtins);
	RegisterIceberg(builtins);
	RegisterPostgresScanner(builtins);
	RegisterAutocomplete(builtins);
	RegisterIcu(builtins);
	RegisterInet(builtins);
	RegisterAzure(builtins);
	RegisterSpatial(builtins);
	RegisterMarkdown(builtins);
	RegisterClickhouseScanner(builtins);
	RegisterArrow(builtins);
#endif
}

} // namespace duckdb
