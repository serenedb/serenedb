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

#include "server/planner/operator/window.hpp"

#include <absl/strings/str_cat.h>

#include "iresearch/runtime/config.hpp"

namespace duckdb {

std::vector<ColumnBinding> LogicalWindow::GetColumnBindings() {
  return GetDerivedColumnBindings();
}

optional_ptr<LogicalOperator> LogicalWindow::GetBindingChild() {
  return children[0].get();
}

void LogicalWindow::DeriveColumnBindings(std::vector<ColumnBinding>& bindings) {
  for (auto window_col_idx : ProjectionIndex::GetIndexes(expressions.size())) {
    bindings.emplace_back(window_index, window_col_idx);
  }
}

void LogicalWindow::ResolveTypes() {
  types.insert(types.end(), children[0]->types.begin(),
               children[0]->types.end());
  for (auto& expr : expressions) {
    types.push_back(expr->GetReturnType());
  }
}

std::vector<TableIndex> LogicalWindow::GetTableIndex() const {
  return std::vector<TableIndex>{window_index};
}

std::string LogicalWindow::GetName() const {
#ifdef DEBUG
  if (RuntimeOptions::debug_print_bindings) {
    return absl::StrCat(LogicalOperator::GetName(), " #", window_index.index);
  }
#endif
  return LogicalOperator::GetName();
}

}  // namespace duckdb
