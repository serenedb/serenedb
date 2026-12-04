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

#include <gtest/gtest.h>

#include <array>
#include <cstdint>
#include <duckdb/common/allocator.hpp>
#include <duckdb/common/types/value.hpp>
#include <duckdb/common/types/vector.hpp>
#include <duckdb/common/vector/flat_vector.hpp>
#include <iresearch/formats/column/column_patch.hpp>
#include <iresearch/index/doc_removal.hpp>
#include <iresearch/index/document_mask.hpp>
#include <iresearch/utils/compression.hpp>
#include <iresearch/utils/parallel_for.hpp>
#include <iresearch/utils/tracked.hpp>
#include <iresearch/utils/type_limits.hpp>
#include <memory>
#include <span>
#include <utility>
#include <vector>

#include "search/store_commit.h"

namespace {

using sdb::search::SegmentPatchList;

std::shared_ptr<const irs::ColumnPatch> Patch(std::span<const uint64_t> rows) {
  duckdb::Vector values{duckdb::LogicalType::BIGINT};
  auto* data = duckdb::FlatVector::GetDataMutable<int64_t>(values);
  for (size_t i = 0; i != rows.size(); ++i) {
    data[i] = static_cast<int64_t>(rows[i]) * 10;
  }
  duckdb::FlatVector::SetSize(values, rows.size());
  return irs::ColumnPatch::Merge(nullptr, duckdb::LogicalType::BIGINT, rows,
                                 values);
}

std::shared_ptr<const irs::DocumentMask> Mask(
  std::span<const uint64_t> rows) {
  irs::DocumentMaskBuilder docs;
  for (const auto row : rows) {
    docs.Add(static_cast<irs::doc_id_t>(row + irs::doc_limits::min()));
  }
  return std::make_shared<const irs::DocumentMask>(std::move(docs).Finish());
}

std::vector<uint64_t> Rows(const irs::DocumentMask& docs) {
  std::vector<uint64_t> rows;
  irs::DocumentMask::Cursor cursor{docs};
  std::array<irs::doc_id_t, 64> batch;
  while (const auto read = cursor.Read(batch)) {
    for (const auto doc : std::span{batch}.first(read)) {
      rows.push_back(doc - irs::doc_limits::min());
    }
  }
  return rows;
}

std::vector<uint64_t> Segments(const SegmentPatchList& patches) {
  std::vector<uint64_t> segments;
  for (const auto& patch : patches.Segments()) {
    segments.push_back(patch.segment);
  }
  return segments;
}

std::vector<irs::field_id> FieldIds(const SegmentPatchList& patches,
                                    size_t i) {
  std::vector<irs::field_id> ids;
  for (const auto& field : patches.Fields(i)) {
    ids.push_back(field.field);
  }
  return ids;
}

void AddField(SegmentPatchList& patches, irs::field_id field,
              std::span<const uint64_t> rows) {
  patches.AddField({.field = field, .patch = Patch(rows)});
}

void AddRows(SegmentPatchList& patches, size_t i,
             std::shared_ptr<const irs::DocumentMask> rows) {
  patches.AddRows(i, {&rows, 1});
}

constexpr std::array<uint64_t, 1> kRow0{0};
constexpr std::array<uint64_t, 1> kRow1{1};
constexpr std::array<uint64_t, 1> kRow2{2};
constexpr std::array<uint64_t, 2> kRows02{0, 2};

TEST(SearchSegmentPatches, MergeIntoAMiddleSegmentKeepsItsNeighbours) {
  irs::LocalBudget budget;
  SegmentPatchList into{irs::TrackedAllocator<>{budget}};
  into.Add(1, true);
  AddField(into, 1, kRow0);
  AddField(into, 3, kRow0);
  AddRows(into, 0, Mask(kRow0));
  into.Add(2, true);
  AddField(into, 2, kRow1);
  AddRows(into, 1, Mask(kRow1));
  into.Add(3, true);
  AddField(into, 1, kRow2);
  const auto last_rows = Mask(kRow2);
  AddRows(into, 2, last_rows);
  const auto* first_field = into.Fields(0)[1].patch.get();
  const auto* last_field = into.Fields(2)[0].patch.get();

  SegmentPatchList added{irs::TrackedAllocator<>{budget}};
  added.Add(2, true);
  AddField(added, 1, kRow1);
  AddField(added, 3, kRow1);
  AddRows(added, 0, Mask(kRow1));
  MergeSegmentPatches(into, std::move(added));

  EXPECT_EQ(Segments(into), (std::vector<uint64_t>{1, 2, 3}));
  EXPECT_EQ(FieldIds(into, 0), (std::vector<irs::field_id>{1, 3}));
  EXPECT_EQ(FieldIds(into, 1), (std::vector<irs::field_id>{1, 2, 3}));
  EXPECT_EQ(FieldIds(into, 2), (std::vector<irs::field_id>{1}));
  EXPECT_EQ(into.Fields(0)[1].patch.get(), first_field);
  EXPECT_EQ(into.Fields(2)[0].patch.get(), last_field);
  EXPECT_EQ(into.Staged(1).size(), 3);
  EXPECT_FALSE(into[1].same_rows);
  EXPECT_TRUE(into.Rows(1).empty());
  ASSERT_EQ(into.Rows(0).size(), 1);
  EXPECT_EQ(Rows(*into.Rows(0).front()), (std::vector<uint64_t>{0}));
  ASSERT_EQ(into.Rows(2).size(), 1);
  EXPECT_EQ(into.Rows(2).front(), last_rows);
}

TEST(SearchSegmentPatches, MergeOfTheSameFieldsJoinsTheRows) {
  irs::LocalBudget budget;
  SegmentPatchList into{irs::TrackedAllocator<>{budget}};
  into.Add(5, true);
  AddField(into, 1, kRow0);
  AddRows(into, 0, Mask(kRow0));
  into.Staged(0)[0] = std::make_shared<const irs::compression::Compressed>();

  SegmentPatchList added{irs::TrackedAllocator<>{budget}};
  added.Add(5, true);
  AddField(added, 1, kRow2);
  AddRows(added, 0, Mask(kRow2));
  MergeSegmentPatches(into, std::move(added));

  ASSERT_EQ(into.size(), 1);
  EXPECT_TRUE(into[0].same_rows);
  ASSERT_EQ(into.Rows(0).size(), 2);
  EXPECT_EQ(Rows(*into.Rows(0)[0]), (std::vector<uint64_t>{0}));
  EXPECT_EQ(Rows(*into.Rows(0)[1]), (std::vector<uint64_t>{2}));
  EXPECT_FALSE(into.Staged(0)[0]);
  EXPECT_EQ(Rows(sdb::search::PatchedDocs(into, 0)),
            (std::vector<uint64_t>{0, 2}));
}

TEST(SearchSegmentPatches, NewSegmentsFollowInTheirOrder) {
  irs::LocalBudget budget;
  SegmentPatchList into{irs::TrackedAllocator<>{budget}};
  into.Add(4, true);
  AddField(into, 1, kRow0);

  SegmentPatchList added{irs::TrackedAllocator<>{budget}};
  for (const uint64_t segment : {7, 4, 2}) {
    added.Add(segment, true);
    AddField(added, 1, kRow1);
  }
  MergeSegmentPatches(into, std::move(added));

  EXPECT_EQ(Segments(into), (std::vector<uint64_t>{4, 7, 2}));
  for (size_t i = 0; i != into.size(); ++i) {
    EXPECT_EQ(FieldIds(into, i), (std::vector<irs::field_id>{1}));
  }
}

TEST(SearchSegmentPatches, ErasingASegmentKeepsTheOthersIntact) {
  irs::LocalBudget budget;
  SegmentPatchList patches{irs::TrackedAllocator<>{budget}};
  patches.Add(1, true);
  AddField(patches, 1, kRow0);
  AddRows(patches, 0, Mask(kRow0));
  patches.Add(2, true);
  AddField(patches, 1, kRow1);
  AddField(patches, 2, kRow1);
  AddRows(patches, 1, Mask(kRow1));
  patches.Add(3, false);
  AddField(patches, 2, kRow2);
  patches.Add(4, true);
  AddField(patches, 1, kRow2);
  AddRows(patches, 3, Mask(kRow2));

  patches.Erase(1);
  EXPECT_EQ(Segments(patches), (std::vector<uint64_t>{1, 3, 4}));
  EXPECT_EQ(FieldIds(patches, 0), (std::vector<irs::field_id>{1}));
  EXPECT_EQ(FieldIds(patches, 1), (std::vector<irs::field_id>{2}));
  EXPECT_EQ(FieldIds(patches, 2), (std::vector<irs::field_id>{1}));
  EXPECT_TRUE(patches.Rows(1).empty());
  ASSERT_EQ(patches.Rows(2).size(), 1);
  EXPECT_EQ(Rows(*patches.Rows(2).front()), (std::vector<uint64_t>{2}));

  SegmentPatchList taken{irs::TrackedAllocator<>{budget}};
  patches.TakeIf([&](size_t i) { return patches[i].segment == 3; }, taken);
  EXPECT_EQ(Segments(patches), (std::vector<uint64_t>{1, 4}));
  EXPECT_EQ(Segments(taken), (std::vector<uint64_t>{3}));
  EXPECT_EQ(FieldIds(taken, 0), (std::vector<irs::field_id>{2}));
  EXPECT_FALSE(taken[0].same_rows);
  ASSERT_EQ(patches.Rows(1).size(), 1);
  EXPECT_EQ(Rows(*patches.Rows(1).front()), (std::vector<uint64_t>{2}));

  patches.EraseIf([&](size_t i) { return patches[i].segment == 1; });
  EXPECT_EQ(Segments(patches), (std::vector<uint64_t>{4}));
  EXPECT_EQ(FieldIds(patches, 0), (std::vector<irs::field_id>{1}));
}

TEST(SearchSegmentPatches, UnitingRowsLeavesOneMaskPerSegment) {
  irs::LocalBudget budget;
  SegmentPatchList patches{irs::TrackedAllocator<>{budget}};
  patches.Add(1, true);
  AddField(patches, 1, kRows02);
  AddRows(patches, 0, Mask(kRow0));
  AddRows(patches, 0, Mask(kRow2));
  patches.Add(2, true);
  AddField(patches, 1, kRow1);
  const auto single = Mask(kRow1);
  AddRows(patches, 1, single);
  patches.Add(3, true);
  AddField(patches, 1, kRows02);
  AddField(patches, 2, kRows02);

  patches.UniteRows(irs::Serial);

  for (size_t i = 0; i != patches.size(); ++i) {
    ASSERT_EQ(patches.Rows(i).size(), 1) << i;
  }
  EXPECT_EQ(Rows(*patches.Rows(0).front()), (std::vector<uint64_t>{0, 2}));
  EXPECT_EQ(patches.Rows(1).front(), single);
  EXPECT_EQ(Rows(*patches.Rows(2).front()), (std::vector<uint64_t>{0, 2}));
}

TEST(SearchSegmentPatches, CarryMovesASegmentsPatchesToItsTargets) {
  irs::LocalBudget budget;
  SegmentPatchList patches{irs::TrackedAllocator<>{budget}};
  patches.Add(5, true);
  AddField(patches, 1, kRow0);
  patches.Add(10, false);
  constexpr std::array<uint64_t, 2> kRows15{1, 5};
  constexpr std::array<uint64_t, 1> kRow6{6};
  AddField(patches, 1, kRows15);
  AddField(patches, 2, kRow6);
  const std::array<irs::DocMap, 3> maps{
    irs::DocMap{.source = 10, .target = 20, .rank_begin = 0, .rank_end = 4},
    irs::DocMap{.source = 11, .target = 40, .rank_begin = 0, .rank_end = 8},
    irs::DocMap{.source = 10, .target = 30, .rank_begin = 4, .rank_end = 8},
  };

  CarrySegmentPatches(patches, 10, maps);

  EXPECT_EQ(Segments(patches), (std::vector<uint64_t>{5, 20, 30}));
  EXPECT_EQ(FieldIds(patches, 0), (std::vector<irs::field_id>{1}));
  EXPECT_EQ(FieldIds(patches, 1), (std::vector<irs::field_id>{1}));
  EXPECT_EQ(FieldIds(patches, 2), (std::vector<irs::field_id>{1, 2}));
  EXPECT_EQ(Rows(sdb::search::PatchedDocs(patches, 1)),
            (std::vector<uint64_t>{1}));
  EXPECT_EQ(Rows(sdb::search::PatchedDocs(patches, 2)),
            (std::vector<uint64_t>{1, 2}));
  irs::LocalBudget scratch;
  const irs::TrackedAllocator<> alloc{scratch};
  auto buffers = irs::DuckAllocator(alloc);
  const auto entries =
    patches.Fields(2)[0].patch->EntriesSince(nullptr, alloc, buffers);
  ASSERT_EQ(entries.rows.size(), 1);
  EXPECT_EQ(entries.rows[0], 1);
  EXPECT_EQ(entries.values.GetValue(0), duckdb::Value::BIGINT(50));
}

}  // namespace
