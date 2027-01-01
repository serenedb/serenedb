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

#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include <algorithm>
#include <utility>

#include "iresearch/types/name/quoting.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/meta/are_equal.hpp"
#include "iresearch/utils/meta/copy_of.hpp"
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
  copy->file_path_expression = irs::utils::CopyOf(file_path_expression);
  irs::utils::CopyEntries(parsed_options, copy->parsed_options);
  copy->select_statement = irs::utils::CopyOf(select_statement);
  copy->where_clause = irs::utils::CopyOf(where_clause);
  return copy;
}

bool CopyInfo::Equals(const CopyInfo& other) const {
  return table == other.table && select_list == other.select_list &&
         is_from == other.is_from && format == other.format &&
         is_format_auto_detected == other.is_format_auto_detected &&
         file_path == other.file_path && options == other.options &&
         irs::utils::AreEqual(parsed_options, other.parsed_options) &&
         irs::utils::AreEqual(file_path_expression,
                              other.file_path_expression) &&
         irs::utils::AreEqual(where_clause, other.where_clause) &&
         irs::utils::AreEqual(select_statement, other.select_statement);
}

std::string CopyInfo::OptionsToString() const {
  std::vector<std::string> elements;
  elements.reserve(1 + parsed_options.size() + options.size());
  if (!format.empty() && !is_format_auto_detected) {
    elements.push_back(absl::StrCat("FORMAT ", SQLString::ToString(format)));
  }
  for (const auto& [option, value] : parsed_options) {
    elements.push_back(absl::StrCat(SQLIdentifier::ToString(option),
                                    value ? " " : "",
                                    value ? value->ToString() : ""));
  }
  for (const auto& [option, values] : options) {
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
  auto copied = std::make_unique<BaseTableRef>(table);
  copied->of_copy = true;
  rows->from_table = std::move(copied);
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
