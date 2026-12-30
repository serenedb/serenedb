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

#include "server/parser/query_node/merge.hpp"

#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include "iresearch/types/name/quoting.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/parser/statement/merge_into.hpp"

namespace duckdb {

MergeQueryNode::MergeQueryNode() : QueryNode(QueryNodeType::MERGE_QUERY_NODE) {}

std::string_view MergeQueryNode::ActionConditionToString(
  MergeActionCondition condition) {
  switch (condition) {
    case MergeActionCondition::WHEN_MATCHED:
      return "WHEN MATCHED";
    case MergeActionCondition::WHEN_NOT_MATCHED_BY_TARGET:
      return "WHEN NOT MATCHED";
    case MergeActionCondition::WHEN_NOT_MATCHED_BY_SOURCE:
      return "WHEN NOT MATCHED BY SOURCE";
    default:
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("Unknown match condition"));
  }
}

std::string MergeQueryNode::ToString() const {
  const auto action_list =
    absl::StrJoin(actions, "", [](std::string* out, const auto& entry) {
      const auto condition =
        MergeQueryNode::ActionConditionToString(entry.first);
      out->append(absl::StrJoin(
        entry.second, "", [&](std::string* entry_out, const auto& action) {
          absl::StrAppend(entry_out, " ", condition, " ", action->ToString());
        }));
    });
  return absl::StrCat(
    cte_map.ToString(), "MERGE INTO ", target->ToString(), " USING ",
    source->ToString(), join_condition ? " ON " : " USING (",
    join_condition
      ? join_condition->ToString()
      : absl::StrJoin(using_columns, ", ", SQLIdentifierFormatter()),
    join_condition ? "" : ")", action_list,
    ReturningClause::ToString(returning_names, returning_list));
}

bool MergeQueryNode::Equals(const QueryNode* other_p) const {
  if (this == other_p) {
    return true;
  }
  if (!QueryNode::Equals(other_p)) {
    return false;
  }
  auto& other = downCast<MergeQueryNode>(*other_p);
  if (!TableRef::Equals(target, other.target)) {
    return false;
  }
  if (!TableRef::Equals(source, other.source)) {
    return false;
  }
  if (!ParsedExpression::Equals(join_condition, other.join_condition)) {
    return false;
  }
  if (using_columns != other.using_columns) {
    return false;
  }
  if (actions.size() != other.actions.size()) {
    return false;
  }
  for (auto& entry : actions) {
    auto other_entry = other.actions.find(entry.first);
    if (other_entry == other.actions.end()) {
      return false;
    }
    if (entry.second.size() != other_entry->second.size()) {
      return false;
    }
    for (idx_t i = 0; i < entry.second.size(); i++) {
      if (!MergeIntoAction::Equals(*entry.second[i], *other_entry->second[i])) {
        return false;
      }
    }
  }
  return returning_names == other.returning_names &&
         ParsedExpression::NamedListEquals(returning_list,
                                           other.returning_list);
}

std::unique_ptr<QueryNode> MergeQueryNode::Copy() const {
  auto result = std::make_unique<MergeQueryNode>();
  result->target = target ? target->Copy() : nullptr;
  result->source = source ? source->Copy() : nullptr;
  result->join_condition = join_condition ? join_condition->Copy() : nullptr;
  result->using_columns = using_columns;
  for (auto& entry : actions) {
    auto& action_list = result->actions[entry.first];
    for (auto& action : entry.second) {
      action_list.push_back(action->Copy());
    }
  }
  result->returning_names = returning_names;
  for (auto& expr : returning_list) {
    result->returning_list.push_back(expr->Copy());
  }
  CopyProperties(*result);
  return std::move(result);
}

}  // namespace duckdb
