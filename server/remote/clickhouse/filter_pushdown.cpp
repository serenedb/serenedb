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

#include "iresearch/clickhouse/clickhouse_filter_pushdown.hpp"

#include <absl/strings/str_cat.h>

#include "iresearch/database_connector/query/query_writer.hpp"
#include "iresearch/database_connector/table_scan/filter_pushdown.hpp"
#include "iresearch/planner/filter/expression_filter.hpp"

namespace duckdb {

std::string ClickHouseWhere(const std::vector<column_t>& column_ids,
                            const TableFilterSet& filters,
                            const ClickHouseColumns& columns,
                            std::vector<idx_t>& inexact) {
  const auto config = dbconnector::table_scan::FilterPushdown::CreateConfig(
    '`', '\'', dbconnector::query::QuoteEscapeStyle::BACKSLASH,
    dbconnector::query::Dialect::ClickHouse, "unhex('", ")");
  std::string result;
  for (const auto& entry : filters) {
    const auto column = column_ids[entry.GetIndex().GetIndex()];
    std::string text;
    if (!IsVirtualColumn(column) && !columns.PushdownUnsafe(column)) {
      text = dbconnector::table_scan::FilterPushdown::TransformFilter(
        config, columns.names[column], entry.Filter(), column);
    }
    if (!text.empty()) {
      absl::StrAppend(&result, result.empty() ? "" : " AND ", text);
    } else if (!ExpressionFilter::IsOptionalFilter(entry.Filter())) {
      inexact.push_back(entry.GetIndex().GetIndex());
    }
  }
  return result;
}

}  // namespace duckdb
