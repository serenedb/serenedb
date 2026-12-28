////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include "server/function/builtin/loader.hpp"
#include "server/function/scalar_function.hpp"
#include "server/function/set.hpp"
#include "server/planner/expression/function.hpp"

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
