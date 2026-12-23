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

#pragma once

#include <iresearch/catalog/catalog_entry/table_catalog_entry.hpp>
#include <iresearch/clickhouse/clickhouse_connection.hpp>
#include <iresearch/clickhouse/clickhouse_types.hpp>
#include <iresearch/common/optional_idx.hpp>
#include <iresearch/database_connector/bind_data.hpp>
#include <iresearch/function/table_function.hpp>
#include <string>
#include <string_view>

namespace duckdb {

struct ClickHouseBindData final : dbconnector::BindData {
  ClickHouseConnectionParams params;
  std::string database;
  std::string table;
  std::string sql;
  ClickHouseColumns columns;
  dbconnector::optimizer::OrderByAndLimitBindData order_by_and_limit;
  dbconnector::optimizer::AggregateBindData aggregate;
  std::string rowid_column;
  optional_ptr<TableCatalogEntry> table_entry;
  optional_idx cardinality;
  std::string primary_key;
  bool merge_tree = false;

  dbconnector::optimizer::OrderByAndLimitBindData& GetOrderByAndLimitBindData()
    final {
    return order_by_and_limit;
  }
  dbconnector::optimizer::AggregateBindData& GetAggregateBindData() final {
    return aggregate;
  }
  std::unique_ptr<FunctionData> Copy() const final;
  bool Equals(const FunctionData& other) const final;
};

struct ClickHouseRead {
  ClickHouseRead(const ClickHouseBindData& bind, std::vector<column_t> ids);

  const ClickHouseBindData& bind;
  std::vector<column_t> ids;
  std::vector<LogicalType> types;
  std::vector<const ClickHouseType*> sources;
  std::string checks;
};

void DescribeClickHouse(ClientContext& context,
                        const ClickHouseConnectionParams& params,
                        std::string_view sql, ClickHouseColumns& columns);

struct ClickHouseTableStats {
  optional_idx rows;
  std::string primary_key;
  bool merge_tree = false;
};

ClickHouseTableStats ClickHouseStats(ClientContext& context,
                                     const ClickHouseConnectionParams& params,
                                     std::string_view database,
                                     std::string_view table);

TableFunction ClickHouseScanFunction(bool filter_pushdown);
TableFunction ClickHouseQueryFunction();
TableFunction ClickHouseExecuteFunction();
TableFunction ClickHouseClearCacheFunction();

void ClearClickHouseCaches(ClientContext& context);

[[noreturn]] void ThrowClickHouseTypeChanged(ClientContext& context,
                                             std::string_view column,
                                             std::string_view table);

}  // namespace duckdb
