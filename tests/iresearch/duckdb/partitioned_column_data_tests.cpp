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

#include <array>
#include <cstdint>
#include <iresearch/common/allocator.hpp>
#include <iresearch/common/radix_partitioning.hpp>
#include <iresearch/common/types/column/partitioned_column_data.hpp>
#include <iresearch/common/types/data_chunk.hpp>
#include <iresearch/common/types/hash.hpp>
#include <iresearch/common/types/value.hpp>
#include <iresearch/common/vector/flat_vector.hpp>
#include <iresearch/main/connection.hpp>
#include <iresearch/main/database.hpp>
#include <vector>

#include "tests_shared.hpp"

namespace {

constexpr std::array<duckdb::idx_t, 4> kRadixBits{1, 4, 8, 9};
constexpr std::array<duckdb::idx_t, 3> kChunkSizes{1, 100,
                                                   STANDARD_VECTOR_SIZE};
constexpr duckdb::idx_t kThreads = 2;

}  // namespace

TEST(PartitionedColumnData, EveryRowGoesIntoThePartitionOfItsHash) {
  auto db = duckdb::DuckDB::CreateEmpty();
  duckdb::Connection connection{*db};
  const std::vector<duckdb::LogicalType> types{duckdb::LogicalType::BIGINT,
                                               duckdb::LogicalType::HASH};
  duckdb::DataChunk chunk;
  chunk.Initialize(duckdb::Allocator::DefaultAllocator(), types);

  for (const auto radix_bits : kRadixBits) {
    SCOPED_TRACE(radix_bits);
    const auto partition_count =
      duckdb::RadixPartitioning::NumberOfPartitions(radix_bits);
    const auto hash_of = [&](duckdb::idx_t partition) {
      return partition << duckdb::RadixPartitioning::Shift(radix_bits);
    };
    duckdb::RadixPartitionedColumnData data{*connection.context, types,
                                            radix_bits, 1};
    std::vector<duckdb::hash_t> hash_of_row;
    const auto fill = [&](duckdb::idx_t count, auto&& partition_of) {
      chunk.Reset();
      auto* rows = duckdb::FlatVector::GetDataMutable<int64_t>(chunk.data[0]);
      auto* hashes =
        duckdb::FlatVector::GetDataMutable<duckdb::hash_t>(chunk.data[1]);
      for (duckdb::idx_t i = 0; i < count; ++i) {
        const duckdb::idx_t row = hash_of_row.size();
        rows[i] = static_cast<int64_t>(row);
        hashes[i] = hash_of_row.emplace_back(hash_of(partition_of(row)));
      }
      chunk.SetChildCardinality(count);
    };

    for (duckdb::idx_t thread = 0; thread < kThreads; ++thread) {
      auto local = data.CreateShared();
      duckdb::PartitionedColumnDataAppendState state;
      local->InitializeAppendState(state);
      for (const auto count : kChunkSizes) {
        fill(count, [&](duckdb::idx_t row) {
          return duckdb::Hash(row) % partition_count;
        });
        local->Append(state, chunk);
        fill(count, [](duckdb::idx_t row) { return row % 2; });
        local->Append(state, chunk);
        fill(count, [&](duckdb::idx_t) { return partition_count - 1; });
        local->Append(state, chunk);
        fill(count, [&](duckdb::idx_t) { return partition_count / 2; });
        chunk.data[1].Reference(duckdb::Value::UBIGINT(hash_of_row.back()),
                                duckdb::count_t{count});
        local->Append(state, chunk);
      }
      local->FlushAppendState(state);
      data.Combine(*local);
    }

    std::vector<int64_t> found;
    auto& partitions = data.GetPartitions();
    ASSERT_EQ(partitions.size(), partition_count);
    for (duckdb::idx_t partition = 0; partition < partition_count;
         ++partition) {
      for (auto& part : partitions[partition]->Chunks()) {
        const auto* rows = duckdb::FlatVector::GetData<int64_t>(part.data[0]);
        const auto* hashes =
          duckdb::FlatVector::GetData<duckdb::hash_t>(part.data[1]);
        for (duckdb::idx_t i = 0; i < part.size(); ++i) {
          EXPECT_EQ(hashes[i], hash_of(partition)) << rows[i];
          EXPECT_EQ(hashes[i], hash_of_row[rows[i]]) << rows[i];
          found.push_back(rows[i]);
        }
      }
    }
    std::vector<int64_t> expected(hash_of_row.size());
    absl::c_iota(expected, int64_t{0});
    absl::c_sort(found);
    EXPECT_EQ(found, expected);
  }
}
