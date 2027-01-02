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

#include "server/parser/query_node/returning.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>

#include "iresearch/types/name/quoting.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/parser/expression/columnref.hpp"
#include "server/parser/expression/function.hpp"
#include "server/parser/expression/star.hpp"
#include "server/parser/parsed_expression_iterator.hpp"

namespace duckdb {

bool ReturningClause::MayRead(const ParsedExpression& item,
                              const Identifier& row) {
  switch (item.GetExpressionClass()) {
    case ExpressionClass::SUBQUERY:
      return true;
    case ExpressionClass::STAR:
      return downCast<StarExpression>(item).RelationName() == row;
    case ExpressionClass::COLUMN_REF:
      return downCast<ColumnRefExpression>(item).ColumnNames().front() == row;
    case ExpressionClass::FUNCTION: {
      const auto& call = downCast<FunctionExpression>(item).GetQualifiedName();
      if ((call.place.empty() ? call.schema : call.place) == row) {
        return true;
      }
      [[fallthrough]];
    }
    default: {
      bool reads = false;
      ParsedExpressionIterator::EnumerateChildren(
        item, [&](const ParsedExpression& child) {
          reads = reads || MayRead(child, row);
        });
      return reads;
    }
  }
}

bool ReturningClause::MayRead(const Identifier& row) const {
  return absl::c_any_of(list,
                        [&](const auto& item) { return MayRead(*item, row); });
}

std::string WriteQueryNode::ReturningToString() const {
  if (returning_list.empty()) {
    return {};
  }
  std::string rows;
  const auto add = [&](std::string_view row, const Identifier& name) {
    if (!name.empty()) {
      absl::StrAppend(&rows, rows.empty() ? "WITH (" : ", ", row, " AS ",
                      SQLIdentifier::ToString(name));
    }
  };
  add("OLD", returning_names.old_row);
  add("NEW", returning_names.new_row);
  return absl::StrCat(" RETURNING ", rows, rows.empty() ? "" : ") ",
                      SelectListToString(returning_list));
}

}  // namespace duckdb
