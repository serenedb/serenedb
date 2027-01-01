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
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "iresearch/io/buffer/block_size.hpp"
#include "iresearch/io/buffer/manager.hpp"
#include "iresearch/io/buffer/standard_manager.hpp"
#include "iresearch/io/buffer/temporary_file_information.hpp"
#include "iresearch/io/files/file_system.hpp"
#include "iresearch/runtime/runtime.hpp"
#include "iresearch/types/expression_type.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/utils/memory/allocator.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "server/execution/collection/partitioned_tuple_data.hpp"
#include "server/execution/collection/radix_partitioning.hpp"
#include "server/execution/collection/row_matcher.hpp"
#include "server/execution/collection/tuple_data_collection.hpp"
#include "server/execution/collection/tuple_data_layout.hpp"
#include "server/execution/collection/tuple_data_states.hpp"
#include "server/session/connection.hpp"
#include "tests/iresearch/test_resources.hpp"
#include "tests/iresearch/tests_shared.hpp"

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

duckdb::Value ValueOf(const duckdb::LogicalType& type, int64_t i) {
  switch (type.id()) {
    case duckdb::LogicalTypeId::BOOLEAN:
      return duckdb::Value::BOOLEAN(i % 3 == 0);
    case duckdb::LogicalTypeId::INTERVAL:
      return duckdb::Value::INTERVAL(static_cast<int32_t>(i),
                                     static_cast<int32_t>(2 * i), 3 * i);
    case duckdb::LogicalTypeId::VARCHAR:
      return duckdb::Value{
        (i % 2 == 0 ? "short " : "a string longer than twelve bytes ") +
        std::to_string(i)};
    default:
      return duckdb::Value::BIGINT(i).DefaultCastAs(type);
  }
}

void AppendRows(duckdb::TupleDataCollection& rows, duckdb::DataChunk& chunk,
                duckdb::TupleDataScanState& scan_state) {
  duckdb::TupleDataAppendState append_state;
  rows.InitializeAppend(append_state);
  rows.Append(append_state, chunk);
  rows.FinishAppend(append_state);
  rows.InitializeScan(scan_state,
                      duckdb::TupleDataPinProperties::KEEP_EVERYTHING_PINNED);
  duckdb::DataChunk scanned;
  rows.InitializeScanChunk(scan_state, scanned);
  ASSERT_TRUE(rows.Scan(scan_state, scanned));
  ASSERT_EQ(scanned.size(), chunk.size());
}

std::vector<duckdb::idx_t> Selected(const duckdb::SelectionVector& sel,
                                    duckdb::idx_t count) {
  std::vector<duckdb::idx_t> rows;
  for (duckdb::idx_t i = 0; i < count; ++i) {
    rows.push_back(sel.get_index(i));
  }
  absl::c_sort(rows);
  return rows;
}

class TupleDataSpillTest : public TestBase {};

TEST_F(TupleDataSpillTest, RowBlockSpillsOnlyItsRows) {
  duckdb::StandardBufferManager buffer_manager{(test_dir() / "temp").string()};
  auto& fs = irs::Runtime::Get().Files();
  auto layout = std::make_shared<duckdb::TupleDataLayout>();
  layout->Initialize({duckdb::LogicalType::BIGINT},
                     duckdb::TupleDataValidityType::CAN_HAVE_NULL_VALUES);
  duckdb::TupleDataCollection rows{buffer_manager, layout,
                                   duckdb::MemoryTag::HASH_TABLE};
  constexpr duckdb::idx_t kRows = 100;
  {
    duckdb::TupleDataAppendState append_state;
    rows.InitializeAppend(append_state);
    duckdb::DataChunk chunk;
    chunk.Initialize(duckdb::Allocator::DefaultAllocator(),
                     {duckdb::LogicalType::BIGINT});
    for (duckdb::idx_t i = 0; i < kRows; ++i) {
      chunk.data[0].SetValue(
        i, duckdb::Value::BIGINT(static_cast<int64_t>(i * 7)));
    }
    chunk.SetCardinalityUnsafe(kRows);
    rows.Append(append_state, chunk);
    rows.FinishAppend(append_state);
  }
  tests::EvictEverything();

  const auto files = buffer_manager.GetTemporaryFiles();
  ASSERT_EQ(files.size(), 1U);
  auto handle = fs.OpenFile(files[0].path, duckdb::FileFlags::FILE_FLAGS_READ);
  EXPECT_EQ(handle->GetFileSize(), duckdb::Storage::DEFAULT_BLOCK_HEADER_SIZE +
                                     kRows * layout->GetRowWidth());

  duckdb::TupleDataScanState scan_state;
  rows.InitializeScan(scan_state);
  duckdb::DataChunk result;
  rows.InitializeScanChunk(scan_state, result);
  ASSERT_TRUE(rows.Scan(scan_state, result));
  ASSERT_EQ(result.size(), kRows);
  for (duckdb::idx_t i = 0; i < kRows; ++i) {
    EXPECT_EQ(result.GetValue(0, i).GetValue<int64_t>(),
              static_cast<int64_t>(i * 7));
  }
}

}  // namespace

TEST(TupleDataCollection, StringRowsAppendedOneAtATimeShareOneChunkPart) {
  auto& buffer_manager = irs::Runtime::Get().Buffers();
  auto layout = std::make_shared<duckdb::TupleDataLayout>();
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
  auto& buffer_manager = irs::Runtime::Get().Buffers();
  const std::vector<duckdb::LogicalType> types{duckdb::LogicalType::BIGINT,
                                               duckdb::LogicalType::HASH};
  auto layout = std::make_shared<duckdb::TupleDataLayout>();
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
  duckdb::Connection connection;
  auto& buffer_manager = irs::Runtime::Get().Buffers();

  const std::vector<duckdb::LogicalType> types{duckdb::LogicalType::BIGINT,
                                               duckdb::LogicalType::VARCHAR,
                                               duckdb::LogicalType::HASH};
  auto layout = std::make_shared<duckdb::TupleDataLayout>();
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
      hashes[i] = absl::StableHash(value);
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

TEST(TupleDataCollection, GatherPutsTheChosenRowsIntoTheChosenSlots) {
  const std::vector<duckdb::LogicalType> types{
    duckdb::LogicalType::BOOLEAN,  duckdb::LogicalType::TINYINT,
    duckdb::LogicalType::SMALLINT, duckdb::LogicalType::INTEGER,
    duckdb::LogicalType::BIGINT,   duckdb::LogicalType::HUGEINT,
    duckdb::LogicalType::UTINYINT, duckdb::LogicalType::USMALLINT,
    duckdb::LogicalType::UINTEGER, duckdb::LogicalType::UBIGINT,
    duckdb::LogicalType::UHUGEINT, duckdb::LogicalType::FLOAT,
    duckdb::LogicalType::DOUBLE,   duckdb::LogicalType::INTERVAL,
    duckdb::LogicalType::VARCHAR};
  constexpr duckdb::idx_t kRows = 100;
  constexpr duckdb::idx_t kChosen = kRows / 2;
  const duckdb::SelectionVector in_order;
  duckdb::SelectionVector from_the_end(kChosen);
  duckdb::SelectionVector every_other(kChosen);
  for (duckdb::idx_t i = 0; i < kChosen; ++i) {
    from_the_end.set_index(i, kRows - 1 - i);
    every_other.set_index(i, 2 * i);
  }
  const std::array<const duckdb::SelectionVector*, 2> sources{&in_order,
                                                              &from_the_end};
  const std::array<const duckdb::SelectionVector*, 2> targets{&in_order,
                                                              &every_other};

  for (const auto validity :
       {duckdb::TupleDataValidityType::CAN_HAVE_NULL_VALUES,
        duckdb::TupleDataValidityType::CANNOT_HAVE_NULL_VALUES}) {
    const auto value = [&](duckdb::idx_t column, duckdb::idx_t row) {
      const bool null =
        validity == duckdb::TupleDataValidityType::CAN_HAVE_NULL_VALUES &&
        (row + column) % 5 == 0;
      return null ? duckdb::Value{types[column]}
                  : ValueOf(types[column], static_cast<int64_t>(row));
    };
    duckdb::DataChunk chunk;
    chunk.Initialize(duckdb::Allocator::DefaultAllocator(), types);
    for (duckdb::idx_t column = 0; column < types.size(); ++column) {
      for (duckdb::idx_t row = 0; row < kRows; ++row) {
        chunk.data[column].SetValue(row, value(column, row));
      }
    }
    chunk.SetCardinalityUnsafe(kRows);
    auto layout = std::make_shared<duckdb::TupleDataLayout>();
    layout->Initialize(types, validity);
    duckdb::TupleDataCollection rows{irs::Runtime::Get().Buffers(), layout,
                                     duckdb::MemoryTag::HASH_TABLE};
    duckdb::TupleDataScanState scan_state;
    ASSERT_NO_FATAL_FAILURE(AppendRows(rows, chunk, scan_state));

    for (const auto* source : sources) {
      for (const auto* target : targets) {
        duckdb::DataChunk result;
        result.Initialize(duckdb::Allocator::DefaultAllocator(), types);
        result.SetCardinalityUnsafe(kRows);
        for (duckdb::idx_t column = 0; column < types.size(); ++column) {
          rows.Gather(scan_state.chunk_state.row_locations, *source, kChosen,
                      column, result.data[column], *target, nullptr);
          for (duckdb::idx_t i = 0; i < kChosen; ++i) {
            const auto expected = value(column, source->get_index(i));
            const auto actual = result.GetValue(column, target->get_index(i));
            EXPECT_TRUE(duckdb::Value::NotDistinctFrom(actual, expected))
              << types[column].ToString() << ": " << actual.ToString()
              << " instead of " << expected.ToString();
          }
        }
      }
    }
  }
}

TEST(RowMatcher, StructsMatchTheSameRowsWhetherOrNotTheOthersAreAskedFor) {
  const std::vector<duckdb::LogicalType> types{
    duckdb::LogicalType::STRUCT({{"number", duckdb::LogicalType::INTEGER},
                                 {"text", duckdb::LogicalType::VARCHAR}})};
  constexpr duckdb::idx_t kRows = 210;
  const auto value = [&](duckdb::idx_t row, bool stored) {
    if (row % (stored ? 10 : 5) == 0) {
      return duckdb::Value{types[0]};
    }
    const auto number = static_cast<int64_t>(stored && row % 3 == 0 ? 0 : row);
    return duckdb::Value::STRUCT(
      types[0],
      {row % 7 == 0 ? duckdb::Value{duckdb::LogicalType::INTEGER}
                    : ValueOf(duckdb::LogicalType::INTEGER, number),
       ValueOf(duckdb::LogicalType::VARCHAR, static_cast<int64_t>(row))});
  };
  duckdb::DataChunk probe;
  duckdb::DataChunk stored;
  for (auto* chunk : {&probe, &stored}) {
    chunk->Initialize(duckdb::Allocator::DefaultAllocator(), types);
    for (duckdb::idx_t row = 0; row < kRows; ++row) {
      chunk->data[0].SetValue(row, value(row, chunk == &stored));
    }
    chunk->SetCardinalityUnsafe(kRows);
  }
  auto layout = std::make_shared<duckdb::TupleDataLayout>();
  layout->Initialize(types,
                     duckdb::TupleDataValidityType::CAN_HAVE_NULL_VALUES);
  duckdb::TupleDataCollection rows{irs::Runtime::Get().Buffers(), layout,
                                   duckdb::MemoryTag::HASH_TABLE};
  duckdb::TupleDataScanState scan_state;
  ASSERT_NO_FATAL_FAILURE(AppendRows(rows, stored, scan_state));
  duckdb::TupleDataChunkState probe_state;
  duckdb::TupleDataCollection::InitializeChunkState(probe_state, types);
  duckdb::TupleDataCollection::ToUnifiedFormat(probe_state, probe);

  for (const auto predicate :
       {duckdb::ExpressionType::COMPARE_EQUAL,
        duckdb::ExpressionType::COMPARE_NOT_DISTINCT_FROM}) {
    std::vector<duckdb::idx_t> same;
    std::vector<duckdb::idx_t> different;
    for (duckdb::idx_t row = 0; row < kRows; ++row) {
      const auto lhs = value(row, false);
      const bool matches =
        duckdb::Value::NotDistinctFrom(lhs, value(row, true)) &&
        (predicate == duckdb::ExpressionType::COMPARE_NOT_DISTINCT_FROM ||
         !lhs.IsNull());
      (matches ? same : different).push_back(row);
    }
    for (const bool ask_for_others : {true, false}) {
      duckdb::RowMatcher matcher;
      matcher.Initialize(ask_for_others, *layout, {&predicate, 1});
      duckdb::SelectionVector sel(kRows);
      for (duckdb::idx_t row = 0; row < kRows; ++row) {
        sel.set_index(row, row);
      }
      duckdb::SelectionVector others(kRows);
      duckdb::idx_t other_count = 0;
      const auto count =
        matcher.Match(probe, probe_state.vector_data, sel, kRows,
                      scan_state.chunk_state.row_locations,
                      ask_for_others ? &others : nullptr, other_count);
      EXPECT_EQ(Selected(sel, count), same);
      if (ask_for_others) {
        EXPECT_EQ(Selected(others, other_count), different);
      }
    }
  }
}
