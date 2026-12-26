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

#include "iresearch/parser/expression/function_expression.hpp"
#include "iresearch/parser/result_modifier.hpp"

namespace duckdb {

struct MethodArguments {
  std::vector<FunctionArgument> arguments;
  std::vector<OrderByNode> order_bys;
  bool distinct = false;
  bool has_ignore_nulls = false;
  bool ignore_nulls = false;
};

}  // namespace duckdb
