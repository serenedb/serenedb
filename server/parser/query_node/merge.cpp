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
    returning_list.empty() ? "" : " RETURNING ",
    SelectListToString(returning_list));
}

}  // namespace duckdb
