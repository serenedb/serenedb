//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/function/scalar/generic_common.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/function/scalar_function.hpp"
#include "iresearch/function/function_set.hpp"
#include "iresearch/function/built_in_functions.hpp"
#include "iresearch/common/serializer/serializer.hpp"
#include "iresearch/common/serializer/deserializer.hpp"

namespace duckdb {
class BoundFunctionExpression;

struct ConstantOrNull {
	static bool IsConstantOrNull(BoundFunctionExpression &expr, const Value &val);
};

[[noreturn]] void ThrowSecondSubqueryRow();

struct ExportAggregateFunction {
	static std::unique_ptr<BoundAggregateExpression> Bind(std::unique_ptr<BoundAggregateExpression> child_aggregate);
	static void SetStateExport(BoundAggregateExpression &aggregate, LogicalType state_layout);
	static std::unique_ptr<ParsedExpression> StateToSQL(const LogicalType &type, std::unique_ptr<ParsedExpression> value);
};

} // namespace duckdb
