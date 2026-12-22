//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/function/scalar/operators.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "server/function/set.hpp"
#include "server/function/scalar_function.hpp"
#include "server/function/built_in_functions.hpp"
#include "server/planner/expression/function.hpp"

namespace duckdb {

bool ArithmeticWraps(const BoundFunctionExpression &arithmetic);

struct AddFunction {
	static ScalarFunction GetFunction(const LogicalType &type);
	static ScalarFunction GetFunction(const LogicalType &left_type, const LogicalType &right_type);
};

struct SubtractFunction {
	static ScalarFunction GetFunction(const LogicalType &type);
	static ScalarFunction GetFunction(const LogicalType &left_type, const LogicalType &right_type);
};

} // namespace duckdb
