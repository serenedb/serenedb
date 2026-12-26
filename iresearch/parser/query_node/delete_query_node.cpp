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

#include "iresearch/parser/query_node/delete_query_node.hpp"
#include "iresearch/utils/down_cast.hpp"

#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

DeleteQueryNode::DeleteQueryNode()
  : QueryNode(QueryNodeType::DELETE_QUERY_NODE) {}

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

bool DeleteQueryNode::Equals(const QueryNode* other_p) const {
  if (this == other_p) {
    return true;
  }
  if (!QueryNode::Equals(other_p)) {
    return false;
  }
  auto& other = downCast<DeleteQueryNode>(*other_p);
  if (!TableRef::Equals(table, other.table)) {
    return false;
  }
  if (!ParsedExpression::Equals(condition, other.condition)) {
    return false;
  }
  if (using_clauses.size() != other.using_clauses.size()) {
    return false;
  }
  for (idx_t i = 0; i < using_clauses.size(); i++) {
    if (!TableRef::Equals(using_clauses[i], other.using_clauses[i])) {
      return false;
    }
  }
  return ParsedExpression::NamedListEquals(returning_list,
                                           other.returning_list);
}

std::unique_ptr<QueryNode> DeleteQueryNode::Copy() const {
  auto result = std::make_unique<DeleteQueryNode>();
  result->table = table->Copy();
  if (condition) {
    result->condition = condition->Copy();
  }
  for (auto& using_clause : using_clauses) {
    result->using_clauses.push_back(using_clause->Copy());
  }
  for (auto& expr : returning_list) {
    result->returning_list.push_back(expr->Copy());
  }
  CopyProperties(*result);
  return std::move(result);
}

}  // namespace duckdb
