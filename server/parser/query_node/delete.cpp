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

#include "server/parser/query_node/delete.hpp"

#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

namespace duckdb {

std::string DeleteQueryNode::ToString() const {
  const bool has_using = !using_clauses.empty();
  const bool has_returning = !returning_list.empty();
  return absl::StrCat(cte_map.ToString(), "DELETE FROM ", table->ToString(),
                      has_using ? " USING " : "",
                      absl::StrJoin(using_clauses, ", ", ToStringFormatter()),
                      condition ? " WHERE " : "",
                      condition ? condition->ToString() : std::string(),
                      has_returning ? " RETURNING " : "",
                      SelectListToString(returning_list));
}

}  // namespace duckdb
