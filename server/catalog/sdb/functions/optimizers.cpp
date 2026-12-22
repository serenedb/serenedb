#include "server/function/table/listing_function.hpp"
#include "server/catalog/sdb/functions/system_functions.hpp"
#include "server/optimizer/type.hpp"

namespace duckdb {
namespace {

constexpr std::tuple OPTIMIZER_COLUMNS {
    Col {"name", std::identity {}},
};

ListedRows<std::string> ListOptimizers(ClientContext &, TableFunctionInitInput &) {
	return ListAllOptimizers();
}

} // namespace

void DuckDBOptimizersFun::RegisterFunction(BuiltinFunctions &set) {
	set.AddFunction(ListingFunction<OPTIMIZER_COLUMNS, ListOptimizers>("sdb_optimizers"));
}

} // namespace duckdb
