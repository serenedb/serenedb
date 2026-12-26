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

#include "iresearch/planner/operator/logical_delim_get.hpp"

#include <absl/strings/str_cat.h>

#include "iresearch/main/config.hpp"

namespace duckdb {

std::vector<TableIndex> LogicalDelimGet::GetTableIndex() const {
  return std::vector<TableIndex>{table_index};
}

std::string LogicalDelimGet::GetName() const {
#ifdef DEBUG
  if (RuntimeOptions::debug_print_bindings) {
    return absl::StrCat(LogicalOperator::GetName(), " #", table_index.index);
  }
#endif
  return LogicalOperator::GetName();
}

}  // namespace duckdb
