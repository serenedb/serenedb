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

#include "server/planner/operator/unnest.hpp"

#include <absl/strings/str_cat.h>

#include "iresearch/runtime/config.hpp"

namespace duckdb {

std::vector<ColumnBinding> LogicalUnnest::GetColumnBindings() {
  return GetDerivedColumnBindings();
}

optional_ptr<LogicalOperator> LogicalUnnest::GetBindingChild() {
  return children[0].get();
}

void LogicalUnnest::DeriveColumnBindings(std::vector<ColumnBinding>& bindings) {
  for (auto unnest_col_idx : ProjectionIndex::GetIndexes(expressions.size())) {
    bindings.emplace_back(unnest_index, unnest_col_idx);
  }
}

void LogicalUnnest::ResolveTypes() {
  types.insert(types.end(), children[0]->types.begin(),
               children[0]->types.end());
  for (auto& expr : expressions) {
    types.push_back(expr->GetReturnType());
  }
}

std::vector<TableIndex> LogicalUnnest::GetTableIndex() const {
  return std::vector<TableIndex>{unnest_index};
}

std::string LogicalUnnest::GetName() const {
#ifdef DEBUG
  if (RuntimeOptions::debug_print_bindings) {
    return absl::StrCat(LogicalOperator::GetName(), " #", unnest_index.index);
  }
#endif
  return LogicalOperator::GetName();
}

}  // namespace duckdb
