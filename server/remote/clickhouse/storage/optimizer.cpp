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

#include "server/remote/clickhouse/storage/optimizer.hpp"

#include "server/remote/common/optimizer/order_by_and_limit.hpp"

namespace duckdb {

void ClickHouseOptimizer::Optimize(OptimizerPassInput& input,
                                   std::unique_ptr<LogicalOperator>& plan) {
  for (const auto* scan : {"clickhouse_scan_pushdown", "clickhouse_scan"}) {
    auto config =
      dbconnector::optimizer::OrderByAndLimitOptimizer::CreateConfig(
        input.context, "ch_order_pushdown", '`',
        dbconnector::query::QuoteEscapeStyle::BACKSLASH, scan,
        dbconnector::query::Dialect::ClickHouse);
    dbconnector::optimizer::OrderByAndLimitOptimizer::Optimize(config, input,
                                                               plan);
  }
}

}  // namespace duckdb
