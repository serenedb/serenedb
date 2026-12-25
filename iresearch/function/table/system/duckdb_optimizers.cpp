#include "iresearch/function/table/listing_function.hpp"
#include "iresearch/function/table/system_functions.hpp"
#include "iresearch/common/enums/optimizer_type.hpp"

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
