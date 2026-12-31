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

#include "server/parser/query_node/insert.hpp"

#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include <ranges>

#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/string/util.hpp"
#include "server/parser/keyword_helper.hpp"
#include "server/parser/query_node/select.hpp"
#include "server/parser/statement/insert.hpp"
#include "server/parser/tableref/expression_list.hpp"

namespace duckdb {

InsertQueryNode::InsertQueryNode()
  : QueryNode(QueryNodeType::INSERT_QUERY_NODE),
    column_order(InsertColumnOrder::INSERT_BY_POSITION) {}

namespace {

std::string OnConflictToString(const OnConflictInfo& conflict_info) {
  const bool has_target = !conflict_info.target.empty();
  const bool has_constraint = !conflict_info.constraint.empty();
  const auto* set_info = conflict_info.set_info.get();
  D_ASSERT(!set_info || conflict_info.action_type == OnConflictAction::UPDATE);
  D_ASSERT(!set_info ||
           set_info->columns.size() == set_info->expressions.size());
  const bool has_set_condition = set_info && set_info->condition;
  return absl::StrCat(
    " ON CONFLICT", has_constraint ? " ON CONSTRAINT " : "",
    has_constraint ? SQLIdentifier::ToString(conflict_info.constraint)
                   : std::string(),
    has_target ? " (" : "",
    absl::StrJoin(conflict_info.target, ", ",
                  [](std::string* out, const auto& part) {
                    absl::StrAppend(out, part->ToString());
                  }),
    has_target ? ")" : "", conflict_info.condition ? " WHERE " : "",
    conflict_info.condition ? conflict_info.condition->ToString()
                            : std::string(),
    " ", OnConflictInfo::ActionToString(conflict_info.action_type),
    set_info ? " SET " : "",
    absl::StrJoin(
      std::views::iota(size_t{0}, set_info ? set_info->columns.size() : 0),
      ", ",
      [&](std::string* out, size_t i) {
        absl::StrAppend(out, SQLIdentifier::ToString(set_info->columns[i]),
                        " = ", set_info->expressions[i]->ToString());
      }),
    has_set_condition ? " WHERE " : "",
    has_set_condition ? set_info->condition->ToString() : std::string());
}

}  // namespace

std::string InsertQueryNode::ToString() const {
  const bool or_replace_shorthand_set =
    on_conflict_info &&
    on_conflict_info->action_type == OnConflictAction::REPLACE;
  const bool has_conflict = !or_replace_shorthand_set && on_conflict_info;
  D_ASSERT(default_values == !select_statement);
  return absl::StrCat(
    cte_map.ToString(), "INSERT", or_replace_shorthand_set ? " OR REPLACE" : "",
    " INTO ", qualified_name.ToString(), alias.empty() ? "" : " AS ",
    alias.empty() ? std::string() : SQLIdentifier::ToString(alias),
    column_order == InsertColumnOrder::INSERT_BY_NAME ? " BY NAME" : "",
    columns.empty() ? "" : " (",
    absl::StrJoin(columns, ", ", SQLIdentifierFormatter()),
    columns.empty() ? " " : ") ", duckdb::ToString(overriding),
    select_statement ? select_statement->ToString() : "DEFAULT VALUES",
    has_conflict ? OnConflictToString(*on_conflict_info) : std::string(),
    returning_list.empty() ? "" : " RETURNING ",
    SelectListToString(returning_list));
}

bool InsertQueryNode::Equals(const QueryNode* other_p) const {
  if (this == other_p) {
    return true;
  }
  if (!QueryNode::Equals(other_p)) {
    return false;
  }
  auto& other = downCast<InsertQueryNode>(*other_p);
  if (qualified_name != other.qualified_name || alias != other.alias) {
    return false;
  }
  if (columns != other.columns) {
    return false;
  }
  if (default_values != other.default_values) {
    return false;
  }
  if (column_order != other.column_order || overriding != other.overriding) {
    return false;
  }
  // compare select_statement
  if (select_statement && other.select_statement) {
    if (!select_statement->Equals(*other.select_statement)) {
      return false;
    }
  } else if (select_statement || other.select_statement) {
    return false;
  }
  return OnConflictInfo::Equals(on_conflict_info, other.on_conflict_info) &&
         ParsedExpression::NamedListEquals(returning_list,
                                           other.returning_list);
}

std::unique_ptr<QueryNode> InsertQueryNode::Copy() const {
  auto result = std::make_unique<InsertQueryNode>();
  result->qualified_name = qualified_name;
  result->alias = alias;
  result->reference = reference;
  result->seen = seen;
  result->node = node;
  result->columns = columns;
  result->default_values = default_values;
  result->column_order = column_order;
  result->overriding = overriding;
  if (select_statement) {
    result->select_statement =
      downCast<SelectStatement>(select_statement->Copy());
  }
  for (auto& expr : returning_list) {
    result->returning_list.push_back(expr->Copy());
  }
  if (on_conflict_info) {
    result->on_conflict_info = on_conflict_info->Copy();
  }
  CopyProperties(*result);
  return std::move(result);
}

optional_ptr<ExpressionListRef> InsertQueryNode::GetValuesList() const {
  if (!select_statement ||
      select_statement->node->type != QueryNodeType::SELECT_NODE ||
      !select_statement->node->cte_map.map.empty()) {
    return nullptr;
  }
  return downCast<SelectNode>(*select_statement->node).GetValuesList();
}

}  // namespace duckdb
