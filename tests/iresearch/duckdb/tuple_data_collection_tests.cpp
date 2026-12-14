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

#include <iresearch/common/allocator.hpp>
#include <iresearch/common/radix_partitioning.hpp>
#include <iresearch/common/types/data_chunk.hpp>
#include <iresearch/common/types/hash.hpp>
#include <iresearch/common/types/row/partitioned_tuple_data.hpp>
#include <iresearch/common/types/row/tuple_data_collection.hpp>
#include <iresearch/common/types/row/tuple_data_layout.hpp>
#include <iresearch/common/types/value.hpp>
#include <iresearch/main/connection.hpp>
#include <iresearch/main/database.hpp>
#include <iresearch/storage/buffer_manager.hpp>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "tests_shared.hpp"

namespace {

duckdb::Value PartitionedRowString(int64_t value) {
  if (value % 7 == 0) {
    return duckdb::Value{};
  }
  return duckdb::Value{value % 3 == 0 ? std::string{"short"}
                                      : "a string longer than twelve bytes " +
                                          std::to_string(value)};
}

void CheckPartitionedRows(duckdb::PartitionedTupleData& data,
                          duckdb::idx_t radix_bits,
                          const std::vector<int64_t>& expected) {
  ASSERT_EQ(data.Count(), expected.size());
  std::vector<int64_t> seen;
  auto& partitions = data.GetPartitions();
  for (duckdb::idx_t partition_index = 0; partition_index < partitions.size();
       ++partition_index) {
    auto& partition = *partitions[partition_index];
    duckdb::TupleDataScanState scan_state;
    partition.InitializeScan(scan_state);
    duckdb::DataChunk result;
    partition.InitializeScanChunk(scan_state, result);
    while (partition.Scan(scan_state, result)) {
      const auto* hashes =
        duckdb::FlatVector::GetData<duckdb::hash_t>(result.data[2]);
      for (duckdb::idx_t i = 0; i < result.size(); ++i) {
        const auto value = result.GetValue(0, i).GetValue<int64_t>();
        EXPECT_TRUE(duckdb::Value::NotDistinctFrom(
          result.GetValue(1, i), PartitionedRowString(value)));
        const auto hash = hashes[i];
        EXPECT_EQ(duckdb::RadixPartitioning::ApplyMask(hash, radix_bits),
                  partition_index);
        seen.push_back(value);
      }
    }
  }
  absl::c_sort(seen);
  EXPECT_EQ(seen, expected);
}

}  // namespace

TEST(TupleDataCollection, StringRowsAppendedOneAtATimeShareOneChunkPart) {
  auto db = duckdb::DuckDB::CreateEmpty();
  auto& buffer_manager = duckdb::BufferManager::GetBufferManager(*db->instance);
  auto layout = duckdb::make_shared_ptr<duckdb::TupleDataLayout>();
  layout->Initialize({duckdb::LogicalType::VARCHAR},
                     duckdb::TupleDataValidityType::CAN_HAVE_NULL_VALUES);
  duckdb::TupleDataCollection rows{buffer_manager, layout,
                                   duckdb::MemoryTag::HASH_TABLE};
  duckdb::TupleDataAppendState append_state;
  rows.InitializeAppend(append_state);

  const std::string first_value = "a string that fills the first chunk";
  duckdb::DataChunk chunk;
  chunk.Initialize(duckdb::Allocator::DefaultAllocator(),
                   {duckdb::LogicalType::VARCHAR});
  for (duckdb::idx_t i = 0; i < STANDARD_VECTOR_SIZE; ++i) {
    chunk.data[0].SetValue(i, duckdb::Value{first_value});
  }
  chunk.SetCardinalityUnsafe(STANDARD_VECTOR_SIZE);
  rows.Append(append_state, chunk);

  const std::vector<std::string> values{
    "short",
    "a string longer than twelve bytes",
    "tiny",
    "",
    "another string longer than twelve bytes",
    "a third string longer than twelve bytes"};
  constexpr duckdb::idx_t kRows = 1000;
  duckdb::DataChunk row;
  row.Initialize(duckdb::Allocator::DefaultAllocator(),
                 {duckdb::LogicalType::VARCHAR});
  for (duckdb::idx_t i = 0; i < kRows; ++i) {
    row.Reset();
    row.data[0].SetValue(0, duckdb::Value{values[i % values.size()]});
    row.SetCardinalityUnsafe(1);
    rows.Append(append_state, row);
  }
  rows.FinishAppend(append_state);

  duckdb::TupleDataScanState scan_state;
  rows.InitializeScan(scan_state);
  duckdb::DataChunk result;
  rows.InitializeScanChunk(scan_state, result);
  ASSERT_TRUE(rows.Scan(scan_state, result));
  ASSERT_EQ(result.size(), STANDARD_VECTOR_SIZE);
  EXPECT_EQ(result.GetValue(0, STANDARD_VECTOR_SIZE - 1).ToString(),
            first_value);
  ASSERT_TRUE(rows.Scan(scan_state, result));
  ASSERT_EQ(result.size(), kRows);
  EXPECT_EQ(scan_state.chunk_state.chunk_parts.size(), 1);
  for (duckdb::idx_t i = 0; i < kRows; ++i) {
    EXPECT_EQ(result.GetValue(0, i).ToString(), values[i % values.size()]);
  }
}

TEST(TupleDataCollection, ResetAfterCombineLeavesTheArenaOfTheOtherDataAlone) {
  auto db = duckdb::DuckDB::CreateEmpty();
  auto& buffer_manager = duckdb::BufferManager::GetBufferManager(*db->instance);
  const duckdb::vector<duckdb::LogicalType> types{duckdb::LogicalType::BIGINT,
                                                  duckdb::LogicalType::HASH};
  auto layout = duckdb::make_shared_ptr<duckdb::TupleDataLayout>();
  layout->Initialize(types,
                     duckdb::TupleDataValidityType::CAN_HAVE_NULL_VALUES);

  const auto append = [&](duckdb::PartitionedTupleData& data,
                          duckdb::hash_t hash, duckdb::idx_t chunks) {
    duckdb::DataChunk chunk;
    chunk.Initialize(duckdb::Allocator::DefaultAllocator(), types);
    auto* hashes =
      duckdb::FlatVector::GetDataMutable<duckdb::hash_t>(chunk.data[1]);
    for (duckdb::idx_t i = 0; i < STANDARD_VECTOR_SIZE; ++i) {
      chunk.data[0].SetValue(i, duckdb::Value::BIGINT(static_cast<int64_t>(i)));
      hashes[i] = hash;
    }
    chunk.SetCardinalityUnsafe(STANDARD_VECTOR_SIZE);
    duckdb::PartitionedTupleDataAppendState state;
    data.InitializeAppendState(
      state, duckdb::TupleDataPinProperties::UNPIN_AFTER_DONE);
    for (duckdb::idx_t i = 0; i < chunks; ++i) {
      data.Append(state, chunk);
    }
    data.FlushAppendState(state);
  };

  constexpr duckdb::hash_t kFirstPartition = 0;
  constexpr duckdb::hash_t kLastPartition = ~duckdb::hash_t{0};
  duckdb::PartitionedTupleData target{buffer_manager, layout,
                                      duckdb::MemoryTag::HASH_TABLE, 1, 1};
  duckdb::PartitionedTupleData other{buffer_manager, layout,
                                     duckdb::MemoryTag::HASH_TABLE, 1, 1};
  append(target, kFirstPartition, 1);
  append(other, kLastPartition, 1);
  target.Combine(other);
  target.Reset();
  other.Reset();

  const auto other_size = other.SizeInBytes();
  append(target, kLastPartition, 200);
  EXPECT_EQ(target.Count(), 200 * STANDARD_VECTOR_SIZE);
  EXPECT_EQ(other.SizeInBytes(), other_size);
}

TEST(TupleDataCollection,
     PartitionedAppendsAndRepartitionsPutEveryRowIntoItsPartition) {
  auto db = duckdb::DuckDB::CreateEmpty();
  duckdb::Connection connection{*db};
  auto& buffer_manager = duckdb::BufferManager::GetBufferManager(*db->instance);

  const duckdb::vector<duckdb::LogicalType> types{duckdb::LogicalType::BIGINT,
                                                  duckdb::LogicalType::VARCHAR,
                                                  duckdb::LogicalType::HASH};
  auto layout = duckdb::make_shared_ptr<duckdb::TupleDataLayout>();
  layout->Initialize(types,
                     duckdb::TupleDataValidityType::CAN_HAVE_NULL_VALUES);

  constexpr duckdb::idx_t kChunks = 8;
  std::vector<std::unique_ptr<duckdb::DataChunk>> chunks;
  for (duckdb::idx_t chunk_index = 0; chunk_index < kChunks; ++chunk_index) {
    auto& chunk = *chunks.emplace_back(std::make_unique<duckdb::DataChunk>());
    chunk.Initialize(duckdb::Allocator::DefaultAllocator(), types);
    auto* hashes =
      duckdb::FlatVector::GetDataMutable<duckdb::hash_t>(chunk.data[2]);
    for (duckdb::idx_t i = 0; i < STANDARD_VECTOR_SIZE; ++i) {
      const auto value =
        static_cast<int64_t>(chunk_index * STANDARD_VECTOR_SIZE + i);
      chunk.data[0].SetValue(i, duckdb::Value::BIGINT(value));
      chunk.data[1].SetValue(i, PartitionedRowString(value));
      hashes[i] = duckdb::Hash(value);
    }
    chunk.SetCardinalityUnsafe(STANDARD_VECTOR_SIZE);
  }
  duckdb::SelectionVector every_other(STANDARD_VECTOR_SIZE);
  for (duckdb::idx_t i = 0; i < STANDARD_VECTOR_SIZE / 2; ++i) {
    every_other.set_index(i, i * 2);
  }
  std::vector<int64_t> expected;
  for (duckdb::idx_t chunk_index = 0; chunk_index < kChunks; ++chunk_index) {
    const duckdb::idx_t step = chunk_index % 2 == 0 ? 1 : 2;
    for (duckdb::idx_t i = 0; i < STANDARD_VECTOR_SIZE; i += step) {
      expected.push_back(
        static_cast<int64_t>(chunk_index * STANDARD_VECTOR_SIZE + i));
    }
  }

  for (const auto properties :
       {duckdb::TupleDataPinProperties::UNPIN_AFTER_DONE,
        duckdb::TupleDataPinProperties::KEEP_EVERYTHING_PINNED}) {
    for (const auto& [radix_bits, repartition_bits] :
         std::vector<std::pair<duckdb::idx_t, duckdb::idx_t>>{{0, 2},
                                                              {0, 7},
                                                              {0, 10},
                                                              {4, 12},
                                                              {6, 8},
                                                              {7, 9},
                                                              {8, 10},
                                                              {10, 12}}) {
      duckdb::PartitionedTupleData data{
        buffer_manager, layout, duckdb::MemoryTag::HASH_TABLE, radix_bits, 2};
      duckdb::PartitionedTupleDataAppendState state;
      data.InitializeAppendState(state, properties);
      for (duckdb::idx_t chunk_index = 0; chunk_index < kChunks;
           ++chunk_index) {
        if (chunk_index % 2 == 0) {
          data.Append(state, *chunks[chunk_index]);
        } else {
          data.Append(state, *chunks[chunk_index], every_other,
                      STANDARD_VECTOR_SIZE / 2);
        }
      }
      data.FlushAppendState(state);
      CheckPartitionedRows(data, radix_bits, expected);

      duckdb::PartitionedTupleData repartitioned{buffer_manager, layout,
                                                 duckdb::MemoryTag::HASH_TABLE,
                                                 repartition_bits, 2};
      data.Repartition(*connection.context, repartitioned);
      CheckPartitionedRows(repartitioned, repartition_bits, expected);
    }
  }
}
