////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include "iresearch/function/built_in_functions.hpp"
#include "iresearch/function/function_set.hpp"
#include "iresearch/function/scalar_function.hpp"
#include "iresearch/planner/expression/bound_function_expression.hpp"

namespace duckdb {

bool ArithmeticWraps(const BoundFunctionExpression& arithmetic);

struct AddFunction {
  static ScalarFunction GetFunction(const LogicalType& type);
  static ScalarFunction GetFunction(const LogicalType& left_type,
                                    const LogicalType& right_type);
};

struct SubtractFunction {
  static ScalarFunction GetFunction(const LogicalType& type);
  static ScalarFunction GetFunction(const LogicalType& left_type,
                                    const LogicalType& right_type);
};

}  // namespace duckdb
