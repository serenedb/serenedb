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

#include "server/parser/info/copy.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include <algorithm>
#include <utility>

#include "iresearch/types/name/quoting.hpp"
#include "iresearch/utils/containers/entries_by_key.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "server/parser/expression/columnref.hpp"
#include "server/parser/expression/star.hpp"
#include "server/parser/query_node/select.hpp"
#include "server/parser/tableref/base_table.hpp"

namespace duckdb {

std::unique_ptr<CopyInfo> CopyInfo::Copy() const {
  auto copy = std::make_unique<CopyInfo>();
  copy->table = table;
  copy->select_list = select_list;
  copy->format = format;
  copy->file_path = file_path;
  copy->options = options;
  copy->is_from = is_from;
  copy->is_format_auto_detected = is_format_auto_detected;
  if (file_path_expression) {
    copy->file_path_expression = file_path_expression->Copy();
  }
  for (const auto& [option, value] : parsed_options) {
    copy->parsed_options.emplace(option, value ? value->Copy() : nullptr);
  }
  if (select_statement) {
    copy->select_statement = select_statement->Copy();
  }
  if (where_clause) {
    copy->where_clause = where_clause->Copy();
  }
  return copy;
}

bool CopyInfo::Equals(const CopyInfo& other) const {
  return table == other.table && select_list == other.select_list &&
         is_from == other.is_from && format == other.format &&
         is_format_auto_detected == other.is_format_auto_detected &&
         file_path == other.file_path && options == other.options &&
         parsed_options.size() == other.parsed_options.size() &&
         ParsedExpression::Equals(file_path_expression,
                                  other.file_path_expression) &&
         ParsedExpression::Equals(where_clause, other.where_clause) &&
         absl::c_all_of(
           parsed_options,
           [&](const auto& option) {
             const auto it = other.parsed_options.find(option.first);
             return it != other.parsed_options.end() &&
                    ParsedExpression::Equals(option.second, it->second);
           }) &&
         (select_statement
            ? select_statement->Equals(other.select_statement.get())
            : !other.select_statement);
}

std::string CopyInfo::OptionsToString() const {
  std::vector<std::string> elements;
  elements.reserve(1 + parsed_options.size() + options.size());
  if (!format.empty() && !is_format_auto_detected) {
    elements.push_back(absl::StrCat("FORMAT ", SQLString::ToString(format)));
  }
  for (const auto* entry : irs::containers::EntriesByKey(parsed_options)) {
    const auto& [option, value] = *entry;
    elements.push_back(absl::StrCat(SQLIdentifier::ToString(option),
                                    value ? " " : "",
                                    value ? value->ToString() : ""));
  }
  for (const auto* entry : irs::containers::EntriesByKey(options)) {
    const auto& [option, values] = *entry;
    elements.push_back(absl::StrCat(
      SQLIdentifier::ToString(option), " ", values.size() > 1 ? "(" : "",
      absl::StrJoin(values, ", ",
                    [](std::string* out, const Value& value) {
                      absl::StrAppend(out, value.ToSQLString());
                    }),
      values.size() > 1 ? ")" : ""));
  }
  return elements.empty()
           ? std::string{}
           : absl::StrCat(" (", absl::StrJoin(elements, ", "), ")");
}

std::string CopyInfo::TableToString() const {
  return absl::StrCat(
    table.ToString(), select_list.empty() ? "" : " (",
    absl::StrJoin(select_list, ", ", SQLIdentifierFormatter{}),
    select_list.empty() ? "" : ")");
}

std::unique_ptr<QueryNode> CopyInfo::TakeSource() {
  if (select_statement) {
    return std::move(select_statement);
  }
  auto rows = std::make_unique<SelectNode>();
  rows->from_table = std::make_unique<BaseTableRef>(table);
  rows->select_list.reserve(std::max<size_t>(select_list.size(), 1));
  for (const auto& column : select_list) {
    rows->select_list.push_back(std::make_unique<ColumnRefExpression>(column));
  }
  if (rows->select_list.empty()) {
    auto star = std::make_unique<StarExpression>();
    star->SkipGenerated();
    rows->select_list.push_back(std::move(star));
  }
  return rows;
}

std::string CopyInfo::ToString() const {
  SDB_ASSERT(!is_from || !select_statement);
  const auto source = select_statement
                        ? absl::StrCat("(", select_statement->ToString(), ")")
                        : TableToString();
  const auto file = file_path_expression && file_path.empty()
                      ? absl::StrCat("(", file_path_expression->ToString(), ")")
                      : SQLString::ToString(file_path);
  return absl::StrCat("COPY ", source, is_from ? " FROM " : " TO ", file,
                      OptionsToString(), where_clause ? " WHERE " : "",
                      where_clause ? where_clause->ToString() : std::string{},
                      ";");
}

}  // namespace duckdb
