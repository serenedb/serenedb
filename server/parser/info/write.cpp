////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
///
/// Licensed under the Apache License, Version 2.0 (the "License");
/// you may not use this file except in compliance with the License.
/// You may obtain a copy of the License at
///
///     http://www.apache.org/licenses/LICENSE-2.0
///
/// Unless required by applicable law or agreed to in writing, software
/// distributed under the License is distributed on an "AS IS" BASIS,
/// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
/// See the License for the specific language governing permissions and
/// limitations under the License.
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#include "server/parser/info/write.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include <span>

#include "iresearch/types/name/quoting.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/string/util.hpp"
#include "server/parser/expression/columnref.hpp"
#include "server/parser/expression/subquery.hpp"
#include "server/parser/query_node/select.hpp"
#include "server/parser/statement/select.hpp"
#include "server/parser/tableref/subquery.hpp"

namespace duckdb {
namespace {

using Expressions = std::vector<std::unique_ptr<ParsedExpression>>;

constexpr std::string_view kAssignedRow = "0_assigned_row_";

const SelectStatement* SourceOfRow(const ParsedExpression& value) {
  if (value.GetExpressionClass() != ExpressionClass::SUBQUERY) {
    return nullptr;
  }
  const auto& node = *downCast<SubqueryExpression>(value).Subquery()->node;
  if (node.type != QueryNodeType::SELECT_NODE) {
    return nullptr;
  }
  const auto& from = downCast<SelectNode>(node).from_table;
  return from && from->type == TableReferenceType::SUBQUERY &&
             absl::StartsWith(from->alias, kAssignedRow)
           ? downCast<SubqueryRef>(*from).subquery.get()
           : nullptr;
}

template<typename Info>
std::unique_ptr<Info> CopyOf(const std::unique_ptr<Info>& info) {
  return info ? info->Copy() : nullptr;
}

Expressions CopyOf(const Expressions& expressions) {
  Expressions copy;
  copy.reserve(expressions.size());
  for (const auto& expression : expressions) {
    copy.push_back(expression->Copy());
  }
  return copy;
}

bool AreEqual(const Expressions& left, const Expressions& right) {
  return absl::c_equal(left, right, [](const auto& a, const auto& b) {
    return ParsedExpression::Equals(a, b);
  });
}

}  // namespace

std::unique_ptr<ParsedExpression> UpdateSetInfo::RowOf(
  const Identifier& first_column, std::unique_ptr<SelectStatement> source) {
  const Identifier row{
    absl::StrCat(kAssignedRow, first_column.GetIdentifierName())};
  return SubqueryExpression::Scalar(
    SelectNode::Of(std::make_unique<ColumnRefExpression>(row),
                   std::make_unique<SubqueryRef>(std::move(source), row)));
}

size_t UpdateSetInfo::FieldsOfRow(size_t first) const {
  if (!SourceOfRow(*expressions[first])) {
    return 0;
  }
  auto end = first + 1;
  while (end < expressions.size() &&
         ParsedExpression::Equals(expressions[first], expressions[end])) {
    ++end;
  }
  return end - first;
}

std::string UpdateSetInfo::ToString() const {
  std::string result{"SET "};
  for (size_t i = 0; i < columns.size();) {
    const auto fields = FieldsOfRow(i);
    const auto& value = *expressions[i];
    if (fields == 0) {
      absl::StrAppend(&result, SQLIdentifier::ToString(columns[i++]), " = ",
                      value.ToString());
    } else {
      const auto names = std::span{columns}.subspan(i, fields);
      absl::StrAppend(&result, "(",
                      absl::StrJoin(names, ", ",
                                    [](std::string* out, const auto& name) {
                                      absl::StrAppend(
                                        out, SQLIdentifier::ToString(name));
                                    }),
                      ") = (", SourceOfRow(value)->ToString(), ")");
      i += fields;
    }
    absl::StrAppend(&result, i < columns.size() ? ", " : "");
  }
  return result;
}

std::unique_ptr<UpdateSetInfo> UpdateSetInfo::Copy() const {
  auto copy = std::make_unique<UpdateSetInfo>();
  copy->condition = CopyOf(condition);
  copy->columns = columns;
  copy->expressions = CopyOf(expressions);
  return copy;
}

bool UpdateSetInfo::Equals(const std::unique_ptr<UpdateSetInfo>& left,
                           const std::unique_ptr<UpdateSetInfo>& right) {
  if (!left || !right) {
    return !left && !right;
  }
  return left->columns == right->columns &&
         AreEqual(left->expressions, right->expressions) &&
         ParsedExpression::Equals(left->condition, right->condition);
}

std::string_view OnConflictInfo::ActionToString(
  OnConflictAction action) noexcept {
  switch (action) {
    case OnConflictAction::THROW:
      return "";
    case OnConflictAction::NOTHING:
      return "DO NOTHING";
    case OnConflictAction::UPDATE:
    case OnConflictAction::REPLACE:
      return "DO UPDATE";
  }
}

std::unique_ptr<OnConflictInfo> OnConflictInfo::Copy() const {
  auto copy = std::make_unique<OnConflictInfo>();
  copy->action_type = action_type;
  copy->target = CopyOf(target);
  copy->constraint = constraint;
  copy->condition = CopyOf(condition);
  copy->set_info = CopyOf(set_info);
  return copy;
}

bool OnConflictInfo::Equals(const std::unique_ptr<OnConflictInfo>& left,
                            const std::unique_ptr<OnConflictInfo>& right) {
  if (!left || !right) {
    return !left && !right;
  }
  return left->action_type == right->action_type &&
         AreEqual(left->target, right->target) &&
         left->constraint == right->constraint &&
         ParsedExpression::Equals(left->condition, right->condition) &&
         UpdateSetInfo::Equals(left->set_info, right->set_info);
}

std::string_view ToString(InsertOverriding overriding) {
  switch (overriding) {
    case InsertOverriding::NONE:
      return "";
    case InsertOverriding::SYSTEM_VALUE:
      return "OVERRIDING SYSTEM VALUE ";
    case InsertOverriding::USER_VALUE:
      return "OVERRIDING USER VALUE ";
  }
}

std::string MergeIntoAction::ToString() const {
  const auto when = condition
                      ? absl::StrCat("AND ", condition->ToString(), " THEN ")
                      : std::string{"THEN "};
  const std::string_view by_name =
    column_order == InsertColumnOrder::INSERT_BY_NAME ? "BY NAME " : "";
  switch (action_type) {
    case MergeActionType::MERGE_UPDATE:
      return absl::StrCat(when, "UPDATE ", by_name,
                          update_info ? update_info->ToString() : "");
    case MergeActionType::MERGE_DELETE:
      return absl::StrCat(when, "DELETE");
    case MergeActionType::MERGE_INSERT:
      return absl::StrCat(
        when, "INSERT ", by_name, insert_columns.empty() ? "" : "(",
        absl::StrJoin(insert_columns, ", ", SQLIdentifierFormatter{}),
        insert_columns.empty() ? "" : ") ", duckdb::ToString(overriding),
        !expressions.empty() ? "VALUES ("
        : default_values     ? "DEFAULT VALUES"
                             : "*",
        absl::StrJoin(expressions, ", ", ToStringFormatter{}),
        expressions.empty() ? "" : ")");
    case MergeActionType::MERGE_DO_NOTHING:
      return absl::StrCat(when, "DO NOTHING");
    case MergeActionType::MERGE_ERROR:
      return absl::StrCat(
        when, "ERROR", expressions.empty() ? "" : " ",
        expressions.empty() ? "" : expressions.front()->ToString());
  }
}

std::unique_ptr<MergeIntoAction> MergeIntoAction::Copy() const {
  auto copy = std::make_unique<MergeIntoAction>();
  copy->action_type = action_type;
  copy->column_order = column_order;
  copy->overriding = overriding;
  copy->default_values = default_values;
  copy->on_conflict_update = on_conflict_update;
  copy->condition = CopyOf(condition);
  copy->update_info = CopyOf(update_info);
  copy->insert_columns = insert_columns;
  copy->expressions = CopyOf(expressions);
  copy->exclude_columns = exclude_columns;
  return copy;
}

bool MergeIntoAction::Equals(const MergeIntoAction& left,
                             const MergeIntoAction& right) {
  return left.action_type == right.action_type &&
         left.column_order == right.column_order &&
         left.overriding == right.overriding &&
         left.default_values == right.default_values &&
         left.on_conflict_update == right.on_conflict_update &&
         left.insert_columns == right.insert_columns &&
         left.exclude_columns == right.exclude_columns &&
         ParsedExpression::Equals(left.condition, right.condition) &&
         UpdateSetInfo::Equals(left.update_info, right.update_info) &&
         AreEqual(left.expressions, right.expressions);
}

}  // namespace duckdb
