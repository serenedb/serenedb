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

#include <absl/strings/str_cat.h>

#include "iresearch/types/name/quoting.hpp"
#include "server/parser/query_node.hpp"

namespace duckdb {

std::string ReturningClause::ToString(
  const ReturningNames& names,
  const std::vector<std::unique_ptr<ParsedExpression>>& list) {
  if (list.empty()) {
    return {};
  }
  std::string rows;
  const auto add = [&](std::string_view row, const Identifier& name) {
    if (!name.empty()) {
      absl::StrAppend(&rows, rows.empty() ? "WITH (" : ", ", row, " AS ",
                      SQLIdentifier::ToString(name));
    }
  };
  add("OLD", names.old_row);
  add("NEW", names.new_row);
  return absl::StrCat(" RETURNING ", rows, rows.empty() ? "" : ") ",
                      QueryNode::SelectListToString(list));
}

}  // namespace duckdb
