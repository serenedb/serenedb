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
#include <absl/hash/stable_hash.h>

#include <array>
#include <cstdint>
#include <vector>

#include "iresearch/utils/memory/allocator.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/selection.hpp"
#include "iresearch/vector/validity_mask.hpp"
#include "server/execution/collection/column_data_scan_states.hpp"
#include "server/execution/collection/radix_partitioning.hpp"
#include "server/execution/join/probe_spill.hpp"
#include "server/session/connection.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace {

constexpr std::array<duckdb::idx_t, 4> kRadixBits{1, 4, 8, 9};
constexpr std::array<duckdb::idx_t, 3> kChunkSizes{1, 100,
                                                   STANDARD_VECTOR_SIZE};
constexpr duckdb::idx_t kThreads = 2;

}  // namespace

TEST(ProbeSpill, EveryChosenRowGoesIntoThePartitionOfItsHash) {
  duckdb::Connection connection;
  const std::vector<duckdb::LogicalType> types{duckdb::LogicalType::BIGINT,
                                               duckdb::LogicalType::HASH};
  duckdb::DataChunk chunk;
  chunk.Initialize(duckdb::Allocator::DefaultAllocator(),
                   std::vector<duckdb::LogicalType>{types.front()});
  duckdb::Vector hashes{types.back()};
  duckdb::SelectionVector chosen{STANDARD_VECTOR_SIZE};

  for (const auto radix_bits : kRadixBits) {
    SCOPED_TRACE(radix_bits);
    const auto partition_count =
      duckdb::RadixPartitioning::NumberOfPartitions(radix_bits);
    const auto hash_of = [&](duckdb::idx_t partition) {
      return partition << duckdb::RadixPartitioning::Shift(radix_bits);
    };
    duckdb::ProbeSpill spill{*connection.context, types, radix_bits};
    std::vector<duckdb::hash_t> hash_of_row;
    std::vector<int64_t> expected;
    const auto append = [&](duckdb::ProbeSpill::Local& local,
                            duckdb::idx_t count, duckdb::idx_t step,
                            auto&& partition_of) {
      chunk.Reset();
      auto* rows = duckdb::FlatVector::GetDataMutable<int64_t>(chunk.data[0]);
      auto* hash = duckdb::FlatVector::GetDataMutable<duckdb::hash_t>(hashes);
      duckdb::idx_t chosen_count = 0;
      for (duckdb::idx_t i = 0; i < count; ++i) {
        const duckdb::idx_t row = hash_of_row.size();
        rows[i] = static_cast<int64_t>(row);
        hash[i] = hash_of_row.emplace_back(hash_of(partition_of(row)));
        if (i % step == 0) {
          chosen.set_index(chosen_count++, i);
          expected.push_back(rows[i]);
        }
      }
      chunk.SetChildCardinality(count);
      spill.Append(local, chunk, hashes, chosen, chosen_count);
    };

    for (duckdb::idx_t thread = 0; thread < kThreads; ++thread) {
      auto& local = spill.RegisterThread();
      for (const auto count : kChunkSizes) {
        for (const duckdb::idx_t step : {1, 3}) {
          append(local, count, step, [&](duckdb::idx_t row) {
            return absl::StableHash(row) % partition_count;
          });
          append(local, count, step, [](duckdb::idx_t row) { return row % 2; });
          append(local, count, step,
                 [&](duckdb::idx_t) { return partition_count - 1; });
        }
      }
      append(local, 0, 1, [](duckdb::idx_t) { return duckdb::idx_t{0}; });
    }
    spill.RegisterThread();
    spill.Finalize();

    std::vector<int64_t> found;
    duckdb::DataChunk part;
    part.Initialize(duckdb::Allocator::DefaultAllocator(), types);
    for (duckdb::idx_t partition = 0; partition < partition_count;
         ++partition) {
      duckdb::ValidityMask current{partition_count};
      current.SetAllInvalid(partition_count);
      current.SetValid(partition);
      spill.PrepareNextProbe(current);
      auto& consumer = spill.Consumer();
      duckdb::ColumnDataConsumerScanState state;
      state.current_chunk_state.properties =
        duckdb::ColumnDataScanProperties::ALLOW_ZERO_COPY;
      while (consumer.AssignChunk(state)) {
        consumer.ScanChunk(state, part);
        const auto* rows = duckdb::FlatVector::GetData<int64_t>(part.data[0]);
        const auto* hash =
          duckdb::FlatVector::GetData<duckdb::hash_t>(part.data[1]);
        for (duckdb::idx_t i = 0; i < part.size(); ++i) {
          EXPECT_EQ(hash[i], hash_of(partition)) << rows[i];
          EXPECT_EQ(hash[i], hash_of_row[rows[i]]) << rows[i];
          found.push_back(rows[i]);
        }
        consumer.FinishChunk(state);
      }
    }
    absl::c_sort(found);
    EXPECT_EQ(found, expected);
  }
}
