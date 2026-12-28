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

#include <vector>

#include "server/parser/parsed_expression.hpp"
#include "server/parser/result_modifier.hpp"

namespace duckdb {

struct GenericCopyOptionValue {
  bool has_value = false;
  bool is_order_list = false;
  std::vector<OrderByNode> order_list;
  std::unique_ptr<ParsedExpression> expression;
};

}  // namespace duckdb
