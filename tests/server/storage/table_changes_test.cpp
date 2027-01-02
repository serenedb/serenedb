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

#include <absl/container/btree_set.h>
#include <gtest/gtest.h>

#include <array>
#include <bit>
#include <cstdint>
#include <memory>
#include <random>
#include <span>
#include <utility>
#include <vector>

#include "iresearch/index/docs_mask/doc_removal.hpp"
#include "iresearch/io/buffer/manager.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/utils/meta/type_limits.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/selection.hpp"
#include "server/execution/collection/column_data_collection.hpp"
#include "server/storage/row_position.hpp"
#include "server/storage/store_commit.hpp"
#include "server/storage/table_changes.hpp"
#include "tests/server/storage/test_utils.hpp"

namespace {

using sdb::connector::FillRowPositions;
using sdb::connector::MakeRowPosition;
using sdb::search::AddRowPositions;
using sdb::search::LocalTableChangesEntry;
using sdb::test::EngineContext;
using sdb::test::OneRowSegments;

uint32_t IndexOf(uint64_t id) {
  return sdb::test::IndexOf(OneRowSegments(), id);
}

class SearchTableChangesRows : public sdb::test::OneRowSegmentsTest {
 protected:
  uint64_t AppendRows(LocalTableChangesEntry& changes, duckdb::idx_t count) {
    duckdb::DataChunk chunk;
    chunk.Initialize(duckdb::Allocator::DefaultAllocator(), _types, count);
    auto* values = duckdb::FlatVector::GetDataMutable<int64_t>(chunk.data[0]);
    for (duckdb::idx_t i = 0; i < count; ++i) {
      values[i] = _next_row++;
    }
    chunk.SetCardinalityUnsafe(count);
    auto rows = std::make_unique<duckdb::ColumnDataCollection>(
      duckdb::BufferManager::GetBufferManager(EngineContext()), _types);
    rows->Append(chunk);
    const auto bytes = chunk.GetDataSize();
    changes.AppendInsertRows(std::move(rows), bytes, _columns);
    return bytes;
  }

 private:
  std::vector<duckdb::LogicalType> _types{duckdb::LogicalType::BIGINT};
  std::vector<sdb::connector::ColumnId> _columns{0};
  int64_t _next_row = 0;
};

duckdb::Vector MakePositions(std::span<const uint64_t> values) {
  duckdb::Vector vector{duckdb::LogicalType::ROW_TYPE, values.size()};
  auto* data = duckdb::FlatVector::GetDataMutable<int64_t>(vector);
  for (size_t i = 0; i < values.size(); ++i) {
    data[i] = static_cast<int64_t>(values[i]);
  }
  duckdb::FlatVector::SetSize(vector, values.size());
  return vector;
}

void AppendDeletes(irs::DocRemovalBuilder& positions,
                   std::span<const uint64_t> values) {
  AddRowPositions(positions, MakePositions(values));
}

std::vector<uint64_t> Positions(const irs::DocRemoval& removal) {
  std::vector<uint64_t> positions;
  for (const auto [segment, doc] : sdb::test::RemovedDocs(removal)) {
    positions.push_back(MakeRowPosition(IndexOf(segment), doc));
  }
  return positions;
}

std::vector<uint64_t> Pending(const irs::DocRemovalBuilder& positions) {
  auto copy = positions;
  return Positions(*std::move(copy).Finish(OneRowSegments()));
}

std::shared_ptr<const irs::DocRemoval> Removal(
  std::span<const uint64_t> values) {
  irs::DocRemovalBuilder positions;
  AppendDeletes(positions, values);
  return std::move(positions).Finish(OneRowSegments());
}

TEST_F(SearchTableChangesRows, ClearingTheRowsKeepsTheRemovals) {
  LocalTableChangesEntry changes;
  AppendRows(changes, 3);
  const std::vector<uint64_t> first{100};
  sdb::search::AppendRemoval(changes.removals, Removal(first));
  changes.ClearBufferedRows();
  EXPECT_FALSE(changes.HasBufferedRows());
  ASSERT_EQ(1, changes.removals.size());
  EXPECT_EQ(Positions(*changes.removals.front().rows),
            (std::vector<uint64_t>{100}));
}

TEST_F(SearchTableChangesRows, BufferedRowsJoinOneCollection) {
  LocalTableChangesEntry changes;
  AppendRows(changes, 2);
  AppendRows(changes, 3);
  ASSERT_TRUE(changes.HasBufferedRows());
  EXPECT_EQ(5, changes.collection->Count());
  EXPECT_EQ((std::vector<sdb::connector::ColumnId>{0}), changes.column_ids);
}

TEST_F(SearchTableChangesRows, BufferedRowsStayReadableAcrossAppends) {
  LocalTableChangesEntry changes;
  constexpr auto kId = sdb::search::OwnRowsId(0);
  AppendRows(changes, 1);
  const auto before = changes.RowsSegment(kId);
  AppendRows(changes, STANDARD_VECTOR_SIZE);
  const auto after = changes.RowsSegment(kId);
  EXPECT_EQ(after, changes.RowsSegment(kId));
  changes.ClearBufferedRows();
  EXPECT_FALSE(changes.row_segment);
  EXPECT_EQ(1, before->Docs());
  EXPECT_EQ(STANDARD_VECTOR_SIZE + 1, after->Docs());
}

TEST_F(SearchTableChangesRows, SmallRowsShareAChunkAndCountTheirData) {
  LocalTableChangesEntry changes;
  uint64_t bytes = 0;
  for (int i = 0; i < 3; ++i) {
    bytes += AppendRows(changes, 1);
  }
  EXPECT_EQ(3, changes.collection->Count());
  EXPECT_EQ(1, changes.collection->ChunkCount());
  EXPECT_EQ(bytes, changes.BufferedBytes());
  EXPECT_LT(changes.BufferedBytes(), changes.collection->AllocationSize());
  changes.ClearBufferedRows();
  EXPECT_EQ(0, changes.BufferedBytes());
}

TEST_F(SearchTableChangesRows, FullChunksJoinWithoutCopying) {
  LocalTableChangesEntry changes;
  AppendRows(changes, 1);
  AppendRows(changes, STANDARD_VECTOR_SIZE);
  std::vector<duckdb::idx_t> sizes;
  for (auto& chunk : changes.collection->Chunks()) {
    sizes.push_back(chunk.size());
  }
  EXPECT_EQ((std::vector<duckdb::idx_t>{1, STANDARD_VECTOR_SIZE}), sizes);
}

TEST_F(SearchTableChangesRows, TruncateDropsEverythingBufferedBeforeIt) {
  LocalTableChangesEntry changes;
  const std::vector<uint64_t> positions{11, 12};
  AppendRows(changes, 2);
  sdb::search::AppendRemoval(changes.removals, Removal(positions));
  changes.AppendTruncate(std::make_shared<const irs::DocRemoval>());
  EXPECT_TRUE(changes.truncate);
  EXPECT_FALSE(changes.HasBufferedRows());
  EXPECT_TRUE(changes.removals.empty());
  EXPECT_FALSE(changes.Empty());
}

TEST_F(SearchTableChangesRows, TruncateRemovesWhatItsSnapshotSees) {
  LocalTableChangesEntry changes;
  const std::vector<uint64_t> positions{11, 12};
  AppendRows(changes, 2);
  changes.AppendTruncate(Removal(positions));
  EXPECT_TRUE(changes.truncate);
  EXPECT_FALSE(changes.HasBufferedRows());
  ASSERT_EQ(1, changes.removals.size());
  EXPECT_EQ(Positions(*changes.removals.front().rows), positions);
}

class SearchTableChanges : public sdb::test::OneRowSegmentsTest {};

TEST_F(SearchTableChanges, RemovesAcrossStatementsAndSegments) {
  std::vector<sdb::search::RemovalRun> removals;
  for (uint32_t i = 1; i <= 31; ++i) {
    const std::array docs{MakeRowPosition(2, i), MakeRowPosition(4, i * 2)};
    sdb::search::AppendRemoval(removals, Removal(docs));
    ASSERT_EQ(removals.size(), static_cast<size_t>(std::popcount(i)));
    EXPECT_EQ(removals.back().count, size_t{1} << std::countr_zero(i));
  }
  sdb::search::UniteRemovals(removals);
  ASSERT_EQ(removals.size(), 1);
  const auto& groups = removals.front().rows->groups;
  ASSERT_EQ(groups.size(), 2);
  for (const auto& group : groups) {
    EXPECT_EQ(group.docs.Count(), 31);
    for (uint32_t i = 1; i <= 31; ++i) {
      EXPECT_TRUE(group.docs.Contains(IndexOf(group.segment) == 2 ? i : i * 2));
    }
  }
}

TEST_F(SearchTableChanges, EmptyDeleteLeavesNothingPending) {
  irs::DocRemovalBuilder positions;
  AppendDeletes(positions, {});
  EXPECT_TRUE(positions.Empty());
}

TEST_F(SearchTableChanges, DeleteChunksJoin) {
  irs::DocRemovalBuilder positions;
  const std::vector<uint64_t> first{11, 12, 20};
  const std::vector<uint64_t> second{13, 14, 12};
  AppendDeletes(positions, first);
  AppendDeletes(positions, second);
  EXPECT_EQ(Pending(positions), (std::vector<uint64_t>{11, 12, 13, 14, 20}));
}

TEST_F(SearchTableChanges, PositionsKeepTheirSegments) {
  const auto last = irs::doc_limits::kEOF - 1;
  const std::vector<uint64_t> positions{
    MakeRowPosition(3, last - 1), MakeRowPosition(3, last),
    MakeRowPosition(4, irs::doc_limits::kMin), MakeRowPosition(3, 2)};
  const auto removal = Removal(positions);
  std::vector<uint32_t> indexes;
  for (const auto& group : removal->groups) {
    indexes.emplace_back(IndexOf(group.segment));
  }
  EXPECT_EQ((std::vector<uint32_t>{3, 4}), indexes);
  EXPECT_EQ(
    Positions(*removal),
    (std::vector<uint64_t>{MakeRowPosition(3, 2), MakeRowPosition(3, last - 1),
                           MakeRowPosition(3, last),
                           MakeRowPosition(4, irs::doc_limits::kMin)}));
}

TEST_F(SearchTableChanges, AMillionRowDeleteFreezesToAFewBytes) {
  irs::DocRemovalBuilder positions;
  std::vector<uint64_t> chunk(STANDARD_VECTOR_SIZE);
  uint64_t next = MakeRowPosition(5, irs::doc_limits::kMin);
  for (size_t rows = 0; rows < 1000000; rows += chunk.size()) {
    for (auto& position : chunk) {
      position = next++;
    }
    AppendDeletes(positions, chunk);
  }
  const auto removal = std::move(positions).Finish(OneRowSegments());
  ASSERT_EQ(1, removal->groups.size());
  EXPECT_LE(1000000, removal->groups[0].docs.Count());
  EXPECT_GT(1024, removal->groups[0].docs.FrozenSize());
}

TEST_F(SearchTableChanges, DeletesOfAnyShapeAreASet) {
  constexpr irs::doc_id_t kDocs = 200'000;
  std::mt19937 random{7};
  for (const uint32_t longest : {1, 3, 70, 5000}) {
    irs::DocRemovalBuilder positions;
    absl::btree_set<uint64_t> known;
    for (size_t batch = 0; batch != 100; ++batch) {
      std::vector<uint64_t> rows;
      auto position =
        MakeRowPosition(1 + random() % 2, 1 + random() % (kDocs - 1));
      while (rows.size() < STANDARD_VECTOR_SIZE) {
        for (auto run = 1 + random() % longest;
             run != 0 && rows.size() < STANDARD_VECTOR_SIZE; --run) {
          rows.push_back(position++);
        }
        position += 1 + random() % longest;
      }
      known.insert(rows.begin(), rows.end());
      AppendDeletes(positions, rows);
    }
    EXPECT_EQ(Pending(positions),
              (std::vector<uint64_t>{known.begin(), known.end()}));
  }
}

TEST_F(SearchTableChanges, DeletesReadConstantVectors) {
  irs::DocRemovalBuilder positions;
  const auto position = MakeRowPosition(1, 5);
  const duckdb::Vector values{
    duckdb::Value::BIGINT(static_cast<int64_t>(position)), duckdb::count_t(3)};
  AddRowPositions(positions, values);
  EXPECT_EQ(Pending(positions), (std::vector<uint64_t>{position}));
}

TEST_F(SearchTableChanges, DeletesReadDictionaryVectors) {
  irs::DocRemovalBuilder positions;
  std::vector<uint64_t> places;
  for (uint32_t i = 0; i < 10; ++i) {
    places.emplace_back(MakeRowPosition(2, 1 + i));
  }
  auto values = MakePositions(places);
  duckdb::SelectionVector sel{3};
  sel.set_index(0, 9);
  sel.set_index(1, 3);
  sel.set_index(2, 3);
  values.Slice(sel, 3);
  AddRowPositions(positions, values);
  EXPECT_EQ(
    Pending(positions),
    (std::vector<uint64_t>{MakeRowPosition(2, 4), MakeRowPosition(2, 10)}));
}

TEST_F(SearchTableChanges, SparseDeletesContinueAfterAFullBatch) {
  constexpr auto kStep = sdb::connector::RowPositions::kWordDocs;
  std::vector<uint64_t> rows(STANDARD_VECTOR_SIZE + 2);
  for (uint32_t i = 0; i < rows.size(); ++i) {
    rows[i] = MakeRowPosition(2, 1 + i * kStep);
  }
  EXPECT_EQ(Positions(*Removal(rows)), rows);
}

TEST_F(SearchTableChanges, ScatteredDeletesCrossContainersAndRevisitRows) {
  irs::DocRemovalBuilder positions;
  duckdb::Vector values{duckdb::LogicalType::ROW_TYPE};
  values.Sequence(static_cast<int64_t>(MakeRowPosition(2, 65533)), 3, 4);
  AddRowPositions(positions, values);
  const std::vector<uint64_t> more{
    MakeRowPosition(2, 65534), MakeRowPosition(2, 65539),
    MakeRowPosition(2, 65538), MakeRowPosition(3, 2), MakeRowPosition(3, 8)};
  AppendDeletes(positions, more);
  EXPECT_EQ(
    Pending(positions),
    (std::vector<uint64_t>{MakeRowPosition(2, 65533), MakeRowPosition(2, 65534),
                           MakeRowPosition(2, 65536), MakeRowPosition(2, 65538),
                           MakeRowPosition(2, 65539), MakeRowPosition(2, 65542),
                           MakeRowPosition(3, 2), MakeRowPosition(3, 8)}));
}

TEST_F(SearchTableChanges, DeletesReadFilledPositions) {
  irs::DocRemovalBuilder positions;
  duckdb::Vector values{duckdb::LogicalType::ROW_TYPE};
  FillRowPositions(6, 20, nullptr, 4, values);
  AddRowPositions(positions, values);
  EXPECT_EQ(
    Pending(positions),
    (std::vector<uint64_t>{MakeRowPosition(6, 20), MakeRowPosition(6, 21),
                           MakeRowPosition(6, 22), MakeRowPosition(6, 23)}));
}

}  // namespace
