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

#include "server/planner/operator/expression_get.hpp"

#include <absl/strings/str_cat.h>

#include "iresearch/runtime/config.hpp"

namespace duckdb {

std::vector<TableIndex> LogicalExpressionGet::GetTableIndex() const {
  return std::vector<TableIndex>{table_index};
}

std::string LogicalExpressionGet::GetName() const {
#ifdef DEBUG
  if (RuntimeOptions::debug_print_bindings) {
    return absl::StrCat(LogicalOperator::GetName(), " #", table_index.index);
  }
#endif
  return LogicalOperator::GetName();
}

}  // namespace duckdb
