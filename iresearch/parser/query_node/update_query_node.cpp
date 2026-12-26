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

#include "iresearch/parser/query_node/update_query_node.hpp"
#include "iresearch/utils/down_cast.hpp"

#include <absl/strings/str_cat.h>

#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

UpdateQueryNode::UpdateQueryNode()
  : QueryNode(QueryNodeType::UPDATE_QUERY_NODE) {}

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

bool UpdateQueryNode::Equals(const QueryNode* other_p) const {
  if (this == other_p) {
    return true;
  }
  if (!QueryNode::Equals(other_p)) {
    return false;
  }
  auto& other = downCast<UpdateQueryNode>(*other_p);
  if (!TableRef::Equals(table, other.table)) {
    return false;
  }
  if (!TableRef::Equals(from_table, other.from_table)) {
    return false;
  }
  if (!UpdateSetInfo::Equals(set_info, other.set_info)) {
    return false;
  }
  return ParsedExpression::NamedListEquals(returning_list,
                                           other.returning_list);
}

std::unique_ptr<QueryNode> UpdateQueryNode::Copy() const {
  auto result = std::make_unique<UpdateQueryNode>();
  result->table = table->Copy();
  if (from_table) {
    result->from_table = from_table->Copy();
  }
  for (auto& expr : returning_list) {
    result->returning_list.push_back(expr->Copy());
  }
  result->set_info = set_info->Copy();
  CopyProperties(*result);
  return std::move(result);
}

}  // namespace duckdb
