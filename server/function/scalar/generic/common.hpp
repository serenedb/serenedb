//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/function/scalar/generic_common.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "server/function/scalar_function.hpp"
#include "server/function/set.hpp"
#include "server/function/built_in_functions.hpp"
#include "iresearch/utils/serializer/serializer.hpp"
#include "iresearch/utils/serializer/deserializer.hpp"

namespace duckdb {
class BoundFunctionExpression;

struct ConstantOrNull {
	static bool IsConstantOrNull(BoundFunctionExpression &expr, const Value &val);
};

struct ExportAggregateFunction {
	static std::unique_ptr<BoundAggregateExpression> Bind(std::unique_ptr<BoundAggregateExpression> child_aggregate);
	static void SetStateExport(BoundAggregateExpression &aggregate, LogicalType state_layout);
	static std::unique_ptr<ParsedExpression> StateToSQL(const LogicalType &type, std::unique_ptr<ParsedExpression> value);
};

} // namespace duckdb
