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
#include <gtest/gtest.h>

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <random>
#include <vector>

#include "iresearch/utils/memory/allocator.hpp"
#include "iresearch/utils/optional_idx.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "iresearch/vector/flat.hpp"
#include "server/execution/aggregate/group_pruning.hpp"
#include "server/execution/collection/tuple_data_collection.hpp"
#include "server/execution/collection/tuple_data_layout.hpp"
#include "tests/server/engine_context.hpp"

namespace {

double EstimatedRowsPerGroup(size_t rows, size_t rows_per_group) {
  std::vector<duckdb::hash_t> hashes(rows);
  for (size_t i = 0; i != rows; ++i) {
    hashes[i] = absl::StableHash(uint64_t{i / rows_per_group});
  }
  std::mt19937_64 rng{rows};
  absl::c_shuffle(hashes, rng);

  const std::vector<duckdb::LogicalType> types{duckdb::LogicalType::HASH};
  auto layout = std::make_shared<duckdb::TupleDataLayout>();
  layout->Initialize(types,
                     duckdb::TupleDataValidityType::CANNOT_HAVE_NULL_VALUES);
  duckdb::TupleDataCollection partition{sdb::test::EngineContext(), layout,
                                        duckdb::MemoryTag::HASH_TABLE};
  duckdb::TupleDataAppendState state;
  partition.InitializeAppend(state);
  duckdb::DataChunk chunk;
  chunk.Initialize(duckdb::Allocator::DefaultAllocator(), types);
  for (size_t begin = 0; begin < rows; begin += STANDARD_VECTOR_SIZE) {
    const auto count = std::min<size_t>(rows - begin, STANDARD_VECTOR_SIZE);
    chunk.Reset();
    std::copy_n(
      hashes.data() + begin, count,
      duckdb::FlatVector::GetDataMutable<duckdb::hash_t>(chunk.data[0]));
    chunk.SetCardinalityUnsafe(count);
    partition.Append(state, chunk);
  }
  partition.FinishAppend(state);

  duckdb::GroupPruning pruning{
    {duckdb::PrunedAmount::COUNT, duckdb::PhysicalType::INT64},
    0,
    10,
    0,
    false,
    false,
    duckdb::optional_idx{},
    duckdb::PhysicalType::INT64};
  duckdb::RowBins bins{pruning, *layout};
  return bins.RowsPerGroup(partition);
}

}  // namespace

TEST(RowBinsTest, GroupsOfOneRowAreNotTakenForLargerOnes) {
  for (const size_t rows : {8'000, 20'000, 50'000, 100'000, 200'000, 500'000}) {
    EXPECT_EQ(EstimatedRowsPerGroup(rows, 1), 1) << rows;
  }
}

TEST(RowBinsTest, RowsPerGroupAreEstimatedFromASample) {
  for (const size_t rows : {8'000, 500'000}) {
    for (const size_t rows_per_group : {8, 100}) {
      EXPECT_NEAR(EstimatedRowsPerGroup(rows, rows_per_group), rows_per_group,
                  rows_per_group * 0.2)
        << rows;
    }
  }
}
