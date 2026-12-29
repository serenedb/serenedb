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

#include <absl/strings/str_cat.h>
#include <gtest/gtest.h>

#include <array>
#include <bitset>
#include <cstdint>
#include <string>
#include <thread>
#include <vector>

#include "iresearch/io/buffer/manager.hpp"
#include "iresearch/runtime/runtime.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/utils/serializer/binary_deserializer.hpp"
#include "iresearch/utils/serializer/binary_serializer.hpp"
#include "iresearch/utils/serializer/memory_stream.hpp"
#include "iresearch/vector/array.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "server/execution/collection/column_data_collection.hpp"
#include "server/execution/collection/column_data_scan_states.hpp"
#include "server/session/connection.hpp"

namespace sdb {
namespace {

TEST(ColumnDataCollectionTest, CombineTransfersRowsAndResetKeepsTypes) {
  duckdb::Connection connection;
  auto rows = connection.Query(
    "SELECT i, 'long string number ' || i FROM range_st(1, 4) t(i)");
  rows->ThrowIfError();
  auto& buffers = irs::Runtime::Get().Buffers();
  duckdb::ColumnDataCollection left{buffers, rows->GetTypes()};
  duckdb::ColumnDataCollection right{buffers, rows->GetTypes()};
  auto chunk = rows->Fetch();
  ASSERT_TRUE(chunk);
  left.Append(*chunk);
  rows = connection.Query(
    "SELECT i, 'long string number ' || i FROM range_st(4, 6) t(i)");
  rows->ThrowIfError();
  chunk = rows->Fetch();
  ASSERT_TRUE(chunk);
  right.Append(*chunk);
  left.Combine(right);
  EXPECT_EQ(right.Count(), 0);
  ASSERT_EQ(left.Count(), 5);
  for (int64_t i = 0; i < 5; ++i) {
    EXPECT_EQ(left.GetValue(0, i), duckdb::Value::BIGINT(i + 1));
    EXPECT_EQ(left.GetValue(1, i).ToString(),
              absl::StrCat("long string number ", i + 1));
  }
  for (auto reset : {&duckdb::ColumnDataCollection::Reset,
                     &duckdb::ColumnDataCollection::ResetForReuse}) {
    (left.*reset)();
    EXPECT_EQ(left.Count(), 0);
    EXPECT_EQ(left.Types(), rows->GetTypes());
    left.Append(*chunk);
    ASSERT_EQ(left.Count(), 2);
    EXPECT_EQ(left.GetValue(0, 0), duckdb::Value::BIGINT(4));
    EXPECT_EQ(left.GetValue(1, 1).ToString(), "long string number 5");
  }
}

TEST(ColumnDataCollectionTest, CopiedStringsOutliveTheScanAndCollection) {
  duckdb::DataChunk copy;
  {
    duckdb::Connection connection;
    auto rows = connection.Query(
      "SELECT * FROM (VALUES ('short'), (NULL), (repeat('x', 50))) t(s)");
    rows->ThrowIfError();
    duckdb::ColumnDataCollection data{irs::Runtime::Get().Buffers(),
                                      rows->GetTypes()};
    while (auto chunk = rows->Fetch()) {
      data.Append(*chunk);
    }
    duckdb::ColumnDataScanState scan;
    data.InitializeScan(scan);
    duckdb::DataChunk chunk;
    data.InitializeScanChunk(chunk);
    data.InitializeScanChunk(copy);
    ASSERT_TRUE(data.Scan(scan, chunk));
    chunk.Copy(copy);
    EXPECT_FALSE(data.Scan(scan, chunk));
    EXPECT_EQ(chunk.size(), 0);
  }
  ASSERT_EQ(copy.size(), 3);
  EXPECT_EQ(copy.GetValue(0, 0).ToString(), "short");
  EXPECT_TRUE(copy.GetValue(0, 1).IsNull());
  EXPECT_EQ(copy.GetValue(0, 2).ToString(), std::string(50, 'x'));
}

TEST(ColumnDataCollectionTest, ParallelScansVisitEachRowOnce) {
  constexpr auto kRows = 8 * STANDARD_VECTOR_SIZE;
  duckdb::Connection connection;
  auto rows = connection.Query(
    absl::StrCat("SELECT i::INTEGER FROM range_st(", kRows, ") t(i)"));
  rows->ThrowIfError();
  duckdb::ColumnDataCollection data{irs::Runtime::Get().Buffers(),
                                    rows->GetTypes()};
  while (auto chunk = rows->Fetch()) {
    data.Append(*chunk);
  }
  ASSERT_EQ(data.Count(), kRows);
  duckdb::ColumnDataParallelScanState scan;
  data.InitializeScan(scan);
  std::array<std::vector<int32_t>, 4> seen;
  {
    std::vector<std::jthread> workers;
    for (auto& values : seen) {
      workers.emplace_back([&] {
        duckdb::ColumnDataLocalScanState local;
        duckdb::DataChunk chunk;
        data.InitializeScanChunk(chunk);
        while (data.Scan(scan, local, chunk)) {
          for (auto entry : chunk.data[0].Values<int32_t>()) {
            values.push_back(entry.GetValue());
          }
        }
      });
    }
  }
  std::bitset<kRows> visited;
  for (const auto& values : seen) {
    for (auto value : values) {
      ASSERT_LT(static_cast<size_t>(value), visited.size());
      EXPECT_FALSE(visited[value]);
      visited[value] = true;
    }
  }
  EXPECT_TRUE(visited.all());
}

TEST(ColumnDataCollectionTest, ArraySlicesSerializeEveryChildValue) {
  constexpr duckdb::idx_t kRows =
    STANDARD_VECTOR_SIZE + STANDARD_VECTOR_SIZE / 2;
  duckdb::Connection connection;
  auto result = connection.Submit(
    absl::StrCat("SELECT [i::INTEGER, i::INTEGER + 1]::INTEGER[2] FROM range(",
                 kRows, ") t(i)"));
  ASSERT_FALSE(result->HasError()) << result->GetError();
  duckdb::ColumnDataCollection collection{irs::Runtime::Get().Buffers(),
                                          result->GetTypes()};
  while (auto chunk = result->FetchRaw()) {
    collection.Append(*chunk);
  }
  ASSERT_FALSE(result->HasError()) << result->GetError();
  ASSERT_EQ(collection.Count(), kRows);

  duckdb::idx_t row = 0;
  for (const auto& chunk : collection.Chunks()) {
    duckdb::DataChunk slice;
    slice.InitializeEmpty(collection.Types());
    slice.Slice(chunk, 0, chunk.size());

    duckdb::MemoryStream stream;
    duckdb::BinarySerializer::Serialize(slice, stream);
    stream.Rewind();
    duckdb::BinaryDeserializer deserializer{stream};
    deserializer.Begin();
    duckdb::DataChunk copy;
    copy.Deserialize(deserializer);
    deserializer.End();

    ASSERT_EQ(copy.size(), chunk.size());
    ASSERT_EQ(copy.ColumnCount(), 1);
    const auto& child = duckdb::ArrayVector::GetChild(copy.data[0]);
    ASSERT_EQ(child.size(), chunk.size() * 2);
    duckdb::idx_t value = 0;
    for (const auto entry : child.Values<int32_t>()) {
      ASSERT_TRUE(entry.IsValid());
      ASSERT_EQ(entry.GetValue(),
                static_cast<int32_t>(row + value / 2 + value % 2));
      ++value;
    }
    EXPECT_EQ(value, child.size());
    row += chunk.size();
  }
  EXPECT_EQ(row, kRows);
}

}  // namespace
}  // namespace sdb
