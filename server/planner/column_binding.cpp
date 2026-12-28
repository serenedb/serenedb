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

#include "server/planner/column_binding.hpp"

#include <absl/strings/str_cat.h>

#include "server/planner/expression/expression.hpp"

namespace duckdb {

ColumnBinding::ColumnBinding() {}
ColumnBinding::ColumnBinding(TableIndex table, ProjectionIndex column)
  : table_index(table), column_index(column) {}

std::string ColumnBinding::ToString() const {
  return absl::StrCat("#[", table_index.index, ".", column_index.GetIndex(),
                      "]");
}

ProjectionIndex ColumnBinding::PushExpression(
  std::vector<std::unique_ptr<Expression>>& expressions,
  std::unique_ptr<Expression> new_expr) {
  if (!new_expr) {
    throw InternalException("No expression to push");
  }
  auto result_idx = expressions.size();
  expressions.push_back(std::move(new_expr));
  return ProjectionIndex(result_idx);
}

}  // namespace duckdb
