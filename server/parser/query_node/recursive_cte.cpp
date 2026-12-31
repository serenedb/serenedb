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

#include "server/parser/query_node/recursive_cte.hpp"

#include <absl/strings/str_cat.h>

namespace duckdb {

std::string RecursiveCTENode::ToString() const {
  return absl::StrCat(cte_map.ToString(), "(", left->ToString(), ")",
                      union_all ? " UNION ALL " : " UNION ", "(",
                      right->ToString(), ")");
}

}  // namespace duckdb
