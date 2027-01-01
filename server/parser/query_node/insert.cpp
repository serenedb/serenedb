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
  const auto* set_info = conflict_info.set_info.get();
  D_ASSERT(!set_info || conflict_info.action_type == OnConflictAction::UPDATE);
  D_ASSERT(!set_info ||
           set_info->columns.size() == set_info->expressions.size());
  const bool has_set_condition = set_info && set_info->condition;
  return absl::StrCat(
    " ON CONFLICT", has_target ? " (" : "",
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

optional_ptr<ExpressionListRef> InsertQueryNode::GetValuesList() const {
  if (!select_statement ||
      select_statement->node->type != QueryNodeType::SELECT_NODE ||
      !select_statement->node->cte_map.map.empty()) {
    return nullptr;
  }
  return downCast<SelectNode>(*select_statement->node).GetValuesList();
}

}  // namespace duckdb
