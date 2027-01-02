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

#include "server/parser/query_node/update.hpp"

#include <absl/strings/str_cat.h>

namespace duckdb {

std::string UpdateQueryNode::ToString() const {
  D_ASSERT(table && set_info);
  auto& condition = set_info->condition;
  return absl::StrCat(cte_map.ToString(), "UPDATE ", table->ToString(), " ",
                      set_info->ToString(), from_table ? " FROM " : "",
                      from_table ? from_table->ToString() : std::string(),
                      condition ? " WHERE " : "",
                      condition ? condition->ToString() : std::string(),
                      returning_list.empty() ? "" : " RETURNING ",
                      SelectListToString(returning_list));
}

}  // namespace duckdb
