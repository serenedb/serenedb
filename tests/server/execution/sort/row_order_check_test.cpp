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
#include <absl/strings/str_cat.h>
#include <gtest/gtest.h>

#include <cstdint>
#include <initializer_list>
#include <random>
#include <vector>

#include "iresearch/utils/memory/allocator.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "server/execution/sort/row_order_check.hpp"
#include "tests/iresearch/utils/sort/key_rows.hpp"

namespace {

using namespace tests::sort;

TEST(RowOrderCheckTest, CountsTheStepsBetweenNeighbours) {
  std::mt19937_64 rng{47};
  for (const auto& shape : Shapes()) {
    std::vector<duckdb::column_t> columns(shape.types.size());
    absl::c_iota(columns, duckdb::column_t{0});
    for (size_t partition_keys = 0; partition_keys <= columns.size();
         ++partition_keys) {
      SCOPED_TRACE(
        absl::StrCat(shape.name, ", partition keys ", partition_keys));
      duckdb::RowOrderCheck check{shape.types, shape.modifiers, columns,
                                  partition_keys};
      const Shape partition{
        shape.name,
        {shape.types.begin(), shape.types.begin() + partition_keys},
        {shape.modifiers.begin(), shape.modifiers.begin() + partition_keys}};
      for (const size_t count :
           std::initializer_list<size_t>{1, 2, 700, STANDARD_VECTOR_SIZE}) {
        auto rows = RandomRows(shape, count, rng);
        for (size_t i = 1; i < count; i += 1 + rng() % 5) {
          rows[i] = rows[i - 1];
        }
        duckdb::DataChunk chunk;
        chunk.Initialize(duckdb::Allocator::DefaultAllocator(), shape.types);
        for (size_t c = 0; c != shape.types.size(); ++c) {
          for (const Row& row : rows) {
            chunk.data[c].Append(row[c]);
          }
        }
        chunk.CheckCardinality(count);
        check.Compare(chunk);
        duckdb::RowOrderCheck::Steps partitions;
        duckdb::RowOrderCheck::Steps orders;
        for (size_t i = 1; i < count; ++i) {
          const Row before{rows[i - 1].begin(),
                           rows[i - 1].begin() + partition_keys};
          const Row after{rows[i].begin(), rows[i].begin() + partition_keys};
          const int by_partition = Compare(before, after, partition);
          const int by_all = Compare(rows[i - 1], rows[i], shape);
          partitions.up += by_partition < 0;
          partitions.down += by_partition > 0;
          orders.up += by_partition == 0 && by_all < 0;
          orders.down += by_partition == 0 && by_all > 0;
          ASSERT_EQ(by_all == 0, check.IsPeer(i)) << i;
        }
        EXPECT_EQ(partitions.up, check.Partitions().up);
        EXPECT_EQ(partitions.down, check.Partitions().down);
        EXPECT_EQ(orders.up, check.Orders().up);
        EXPECT_EQ(orders.down, check.Orders().down);
      }
    }
  }
}

}  // namespace
