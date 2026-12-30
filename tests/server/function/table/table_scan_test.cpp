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

#include <absl/algorithm/container.h>
#include <absl/strings/match.h>

#include <algorithm>
#include <cstdint>
#include <memory>
#include <string_view>
#include <utility>
#include <vector>

#include "gtest/gtest.h"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/writer.hpp"
#include "server/function/builtin/loader.hpp"
#include "server/function/partition_stats.hpp"
#include "server/function/table_function.hpp"
#include "server/planner/node_statistics.hpp"
#include "server/session/connection.hpp"
#include "tests/server/test_functions.hpp"

namespace {

using duckdb::ClientContext;
using duckdb::column_t;
using duckdb::DataChunk;
using duckdb::FunctionData;
using duckdb::GlobalTableFunctionState;
using duckdb::Identifier;
using duckdb::idx_t;
using duckdb::LogicalType;
using duckdb::TableFunction;
using duckdb::TableFunctionBindInput;
using duckdb::TableFunctionData;
using duckdb::TableFunctionInput;
using irs::utils::downCast;

struct PartitionColumns final : TableFunctionData {
  std::vector<column_t> expected;
};

std::unique_ptr<FunctionData> BindPartitions(ClientContext&,
                                             TableFunctionBindInput& input,
                                             std::vector<LogicalType>& types,
                                             std::vector<Identifier>& names) {
  types = {LogicalType::VARCHAR, LogicalType::BIGINT, LogicalType::DOUBLE};
  names = {"region", "year", "value"};
  auto columns = std::make_unique<PartitionColumns>();
  columns->expected.reserve(2);
  columns->expected.push_back(input.inputs[0].GetValue<column_t>());
  const auto second = input.inputs[1].GetValue<int64_t>();
  if (second >= 0) {
    columns->expected.push_back(static_cast<column_t>(second));
  }
  return columns;
}

void RegisterPartitions(duckdb::BuiltinFunctions& loader) {
  TableFunction scan{"non_pushdown_partitions",
                     {LogicalType::BIGINT, LogicalType::BIGINT},
                     [](ClientContext&, TableFunctionInput&,
                        DataChunk& output) { output.SetChildCardinality(0); },
                     BindPartitions};
  scan.projection_pushdown = false;
  scan.get_partition_info = [](ClientContext&,
                               duckdb::TableFunctionPartitionInput& input) {
    EXPECT_TRUE(
      absl::c_equal(input.partition_ids,
                    downCast<PartitionColumns>(*input.bind_data).expected));
    return duckdb::TablePartitionInfo::SINGLE_VALUE_PARTITIONS;
  };
  loader.AddFunction(std::move(scan));
}

SDB_TEST_FUNCTIONS kPartitions{"non pushdown partitions", &RegisterPartitions};

TEST(TableScanTest, PartitionColumnsWithoutProjectionPushdown) {
  duckdb::Connection con;
  for (const auto* sql : {"EXPLAIN SELECT year, COUNT(*) FROM "
                          "non_pushdown_partitions(1, -1) GROUP BY year",
                          "EXPLAIN SELECT year, COUNT(*) FROM (SELECT year "
                          "FROM non_pushdown_partitions(1, -1) "
                          "WHERE region = 'x') GROUP BY year",
                          "EXPLAIN SELECT year, region, COUNT(*) FROM "
                          "non_pushdown_partitions(1, 0) "
                          "GROUP BY year, region"}) {
    SCOPED_TRACE(sql);
    auto result = con.Query(sql);
    result->ThrowIfError();
    bool found = false;
    while (auto chunk = result->Fetch()) {
      for (idx_t row = 0; row < chunk->size(); ++row) {
        for (idx_t column = 0; column < chunk->ColumnCount(); ++column) {
          found |= absl::StrContains(chunk->GetValue(column, row).ToString(),
                                     "PARTITIONED_AGGREGATE");
        }
      }
    }
    EXPECT_TRUE(found);
  }
  con
    .Query(
      "EXPLAIN SELECT COUNT(*) OVER (PARTITION BY year) "
      "FROM non_pushdown_partitions(1, -1)")
    ->ThrowIfError();
}

constexpr idx_t kRows = 2000;

struct ProjectedColumns final : GlobalTableFunctionState {
  explicit ProjectedColumns(const duckdb::TableFunctionInitInput& input) {
    if (input.projection_ids.empty()) {
      columns = input.column_ids;
    } else {
      columns.reserve(input.projection_ids.size());
      for (const auto index : input.projection_ids) {
        columns.push_back(input.column_ids.at(index));
      }
    }
  }

  std::vector<column_t> columns;
  idx_t next = 1;
};

void ReadProjectedColumns(ClientContext&, TableFunctionInput& input,
                          DataChunk& output) {
  auto& state = downCast<ProjectedColumns>(*input.global_state);
  const auto count =
    std::min<idx_t>(STANDARD_VECTOR_SIZE, kRows + 1 - state.next);
  ASSERT_EQ(output.ColumnCount(), state.columns.size());
  for (idx_t i = 0; i < state.columns.size(); ++i) {
    const auto column = state.columns[i];
    ASSERT_LE(column, 1);
    auto values = duckdb::FlatVector::ScatterWriter<int32_t>(output.data[i]);
    for (idx_t row = 0; row < count; ++row) {
      const auto id = state.next + row;
      values[row] = static_cast<int32_t>(column == 0 ? id : id % 7);
    }
  }
  state.next += count;
  output.SetChildCardinality(count);
}

void RegisterRejecting(duckdb::BuiltinFunctions& loader) {
  TableFunction scan{
    "rejecting_scan",
    {},
    ReadProjectedColumns,
    [](ClientContext&, TableFunctionBindInput&, std::vector<LogicalType>& types,
       std::vector<Identifier>& names) -> std::unique_ptr<FunctionData> {
      types = {LogicalType::INTEGER, LogicalType::INTEGER};
      names = {"id", "a"};
      return std::make_unique<TableFunctionData>();
    },
    [](ClientContext&, duckdb::TableFunctionInitInput& input)
      -> std::unique_ptr<GlobalTableFunctionState> {
      return std::make_unique<ProjectedColumns>(input);
    }};
  scan.projection_pushdown = true;
  scan.filter_pushdown = true;
  scan.filter_prune = true;
  scan.supports_pushdown_filter = [](FunctionData&, idx_t,
                                     duckdb::TableFilter&) {
    return duckdb::TableFilterPushdown::Reject;
  };
  scan.cardinality = [](ClientContext&, const FunctionData*) {
    return std::make_unique<duckdb::NodeStatistics>(kRows);
  };
  loader.AddFunction(std::move(scan));
}

SDB_TEST_FUNCTIONS kRejecting{"rejecting scan", &RegisterRejecting};

TEST(TableScanTest, RejectedFilterPreservesProjectedColumns) {
  duckdb::Connection con;
  con
    .Query(
      "CREATE TEMP TABLE many AS SELECT i::INTEGER AS id FROM range(1, 20001) "
      "r(i)")
    ->ThrowIfError();
  con
    .Query(
      "CREATE TEMP TABLE few AS SELECT i::INTEGER AS id FROM range(1, 11) r(i)")
    ->ThrowIfError();

  const auto check = [&](std::string_view sql, int64_t expected) {
    SCOPED_TRACE(sql);
    auto result = con.Query(sql);
    result->ThrowIfError();
    ASSERT_EQ(result->RowCount(), 1);
    auto chunk = result->Fetch();
    ASSERT_TRUE(chunk);
    ASSERT_EQ(chunk->ColumnCount(), 1);
    EXPECT_EQ(chunk->GetValue(0, 0).GetValue<int64_t>(), expected);
  };
  check(
    "SELECT count(*) FROM many JOIN rejecting_scan() s ON s.id = many.id WHERE "
    "s.a = 3",
    286);
  check(
    "SELECT count(*) FROM few JOIN rejecting_scan() s ON s.id = few.id WHERE "
    "s.a = 3",
    2);
  check(
    "SELECT count(s.id) FROM many LEFT JOIN "
    "(SELECT * FROM rejecting_scan() WHERE a = 3) s ON s.id = many.id",
    286);
  check(
    "SELECT count(*) FROM few JOIN rejecting_scan() s ON s.id <> few.id WHERE "
    "s.a = 3",
    2858);
  check(
    "SELECT count(s.id) FROM few CROSS JOIN rejecting_scan() s WHERE s.a = 3",
    2860);
  check(
    "SELECT max(r) FROM (SELECT row_number() OVER (ORDER BY id) AS r "
    "FROM rejecting_scan() WHERE a = 3)",
    286);
  check(
    "SELECT count(*) FROM (SELECT rank() OVER (PARTITION BY id % 2 ORDER BY "
    "id) AS r "
    "FROM rejecting_scan() WHERE a = 3) WHERE r = 1",
    2);
}

}  // namespace
