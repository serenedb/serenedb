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

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "server/planner/expression/expression.hpp"

namespace duckdb {

std::string ColumnBinding::ToString() const {
  return absl::StrCat("#[", table_index.index, ".", column_index.GetIndex(),
                      "]");
}

optional_idx ColumnBinding::IndexOf(std::span<const ColumnBinding> bindings,
                                    const ColumnBinding& binding) {
  const auto it = absl::c_find(bindings, binding);
  return it == bindings.end()
           ? optional_idx{}
           : optional_idx{static_cast<idx_t>(it - bindings.begin())};
}

ProjectionIndex ColumnBinding::PushExpression(
  std::vector<std::unique_ptr<Expression>>& expressions,
  std::unique_ptr<Expression> new_expr) {
  if (!new_expr) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("No expression to push"));
  }
  auto result_idx = expressions.size();
  expressions.push_back(std::move(new_expr));
  return ProjectionIndex(result_idx);
}

}  // namespace duckdb
