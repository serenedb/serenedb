#include "iresearch/core_functions/scalar/map_functions.hpp"
#include "iresearch/planner/expression/bound_function_expression.hpp"
#include "iresearch/common/string_util.hpp"
#include "iresearch/common/types/data_chunk.hpp"
#include "iresearch/common/pair.hpp"
#include "iresearch/function/scalar/nested_functions.hpp"

namespace duckdb {

// Reverse of map_from_entries
static void MapEntriesFunction(DataChunk &args, ExpressionState &state, Vector &result) {
	auto count = args.size();

	const auto &map = args.data[0];
	if (map.GetType().id() == LogicalTypeId::SQLNULL) {
		ConstantVector::SetNull(result, count_t(count));
		return;
	}
	MapUtil::ReinterpretMap(result, map);
}

ScalarFunction MapEntriesFun::GetFunction() {
	auto key_type = LogicalType::TEMPLATE("K");
	auto val_type = LogicalType::TEMPLATE("V");
	auto map_type = LogicalType::MAP(key_type, val_type);
	auto row_type = LogicalType::STRUCT({{"key", key_type}, {"value", val_type}});

	ScalarFunction fun({}, LogicalType::LIST(row_type), MapEntriesFunction);
	fun.GetSignature().AddParameter("map", map_type);
	fun.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
	return fun;
}

} // namespace duckdb
