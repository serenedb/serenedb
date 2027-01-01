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

#include <algorithm>
#include <cstdint>
#include <numeric>
#include <span>
#include <string>
#include <tuple>
#include <vector>

#include "iresearch/types/value.hpp"
#include "iresearch/utils/memory/allocator.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "server/execution/collection/column_data_collection.hpp"
#include "server/storage/row_batches.hpp"
#include "tests/server/engine_context.hpp"

namespace sdb::connector {
namespace {

using Part = std::tuple<duckdb::idx_t, uint64_t, uint64_t>;

std::vector<Part> Parts(const RowBatches& batches) {
  std::vector<Part> parts;
  for (const auto& [batch, begin, end] : batches.Parts()) {
    parts.emplace_back(batch, begin, end);
  }
  return parts;
}

TEST(RowBatchesTest, APartHoldsTheRowsOfOneBatch) {
  RowBatches batches;
  batches.Add({}, 100);
  EXPECT_TRUE(batches.Empty());
  batches.Add(5, 10);
  batches.Add(5, 3);
  batches.Add(7, 1);
  EXPECT_EQ((std::vector<Part>{{5, 0, 13}, {7, 13, 14}}), Parts(batches));
  RowBatches next;
  next.Add(6, 6);
  next.Add(8, 2);
  batches.Append(next);
  EXPECT_EQ(
    (std::vector<Part>{{5, 0, 13}, {7, 13, 14}, {6, 14, 20}, {8, 20, 22}}),
    Parts(batches));
}

std::vector<std::string> RowsAfterSort(
  std::span<const duckdb::idx_t> batch_rows,
  std::span<const duckdb::idx_t> written) {
  auto& context = sdb::test::EngineContext();
  const std::vector<duckdb::LogicalType> types{duckdb::LogicalType::BIGINT,
                                               duckdb::LogicalType::VARCHAR};
  duckdb::ColumnDataCollection rows{context, types};
  RowBatches batches;
  duckdb::DataChunk chunk;
  chunk.Initialize(duckdb::Allocator::DefaultAllocator(), types);
  for (const auto batch : written) {
    const auto first = std::accumulate(
      batch_rows.begin(), batch_rows.begin() + static_cast<int64_t>(batch),
      duckdb::idx_t{0});
    for (duckdb::idx_t done = 0; done != batch_rows[batch];) {
      const auto count =
        std::min<duckdb::idx_t>(batch_rows[batch] - done, STANDARD_VECTOR_SIZE);
      chunk.Reset();
      for (duckdb::idx_t i = 0; i != count; ++i) {
        const auto row = static_cast<int64_t>(first + done + i);
        chunk.data[0].SetValue(i, duckdb::Value::BIGINT(row));
        chunk.data[1].SetValue(
          i, duckdb::Value{absl::StrCat("the text of row ", row)});
      }
      chunk.SetChildCardinality(count);
      rows.Append(chunk);
      batches.Add(batch, count);
      done += count;
    }
  }
  SortByBatch(context, batches, rows);
  std::vector<std::string> found;
  for (auto& sorted : rows.Chunks()) {
    for (duckdb::idx_t i = 0; i != sorted.size(); ++i) {
      found.push_back(absl::StrCat(sorted.GetValue(0, i).ToString(), " ",
                                   sorted.GetValue(1, i).ToString()));
    }
  }
  return found;
}

TEST(RowBatchesTest, RowsAreSortedByTheirBatch) {
  const std::vector<duckdb::idx_t> batch_rows{5000,
                                              1,
                                              STANDARD_VECTOR_SIZE,
                                              STANDARD_VECTOR_SIZE - 1,
                                              STANDARD_VECTOR_SIZE + 1,
                                              3,
                                              9000};
  std::vector<std::string> expected;
  const auto count =
    std::accumulate(batch_rows.begin(), batch_rows.end(), duckdb::idx_t{0});
  for (duckdb::idx_t row = 0; row != count; ++row) {
    expected.push_back(absl::StrCat(row, " the text of row ", row));
  }
  for (const auto& written : std::vector<std::vector<duckdb::idx_t>>{
         {0, 1, 2, 3, 4, 5, 6}, {6, 5, 4, 3, 2, 1, 0}, {3, 5, 0, 1, 6, 2, 4}}) {
    EXPECT_EQ(expected, RowsAfterSort(batch_rows, written));
  }
}

}  // namespace
}  // namespace sdb::connector
