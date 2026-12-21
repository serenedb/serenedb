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
#include <iresearch/common/vector/flat_vector.hpp>
#include <iresearch/formats/column/column_patch.hpp>
#include <iresearch/index/document_mask.hpp>
#include <iresearch/index/segment_patches.hpp>
#include <memory>
#include <optional>
#include <span>
#include <vector>

#include "search/store.h"
#include "search_test_utils.h"

namespace sdb::test {
namespace {

using search::StoreEntry;
using search::StoreVersion;

constexpr irs::doc_id_t kRows = 8;
constexpr irs::field_id kField = 1;

struct EightRowIndex {
  ::tests::IndexDir dir{EngineDb(), MemoryRoot("diff_states")};
  ::tests::Reader reader = [this] {
    for (int64_t segment = 0; segment != 4; ++segment) {
      std::array<int64_t, kRows> values;
      for (size_t row = 0; row != values.size(); ++row) {
        values[row] = segment * kRows + static_cast<int64_t>(row);
      }
      auto session = dir.Session();
      WriteValues(session, values);
      dir.Commit(session);
    }
    return dir.Read();
  }();
};

std::unique_ptr<EightRowIndex> gIndex;

class DiffStatesTest : public ::testing::Test {
 protected:
  static void SetUpTestSuite() { gIndex = std::make_unique<EightRowIndex>(); }
  static void TearDownTestSuite() { gIndex.reset(); }

  static const std::shared_ptr<const irs::Segment>& Segment(size_t i) {
    return gIndex->reader.Written()[i].segment;
  }
  static uint64_t Id(size_t i) { return Segment(i)->Id(); }

  static std::shared_ptr<const irs::DocumentMask> Mask(
    std::span<const irs::doc_id_t> docs) {
    irs::DocumentMaskBuilder builder;
    builder.AddSorted(docs);
    return std::make_shared<const irs::DocumentMask>(
      std::move(builder).Finish());
  }

  static std::shared_ptr<const irs::ColumnPatch> Patch(
    const irs::ColumnPatch* base, std::span<const uint64_t> rows) {
    duckdb::Vector values{duckdb::LogicalType::BIGINT, rows.size()};
    auto* data = duckdb::FlatVector::GetDataMutable<int64_t>(values);
    for (size_t i = 0; i != rows.size(); ++i) {
      data[i] = static_cast<int64_t>(rows[i]) * 10;
    }
    duckdb::FlatVector::SetSize(values, rows.size());
    return irs::ColumnPatch::Merge(base, duckdb::LogicalType::BIGINT, rows,
                                   values);
  }

  static std::shared_ptr<const irs::SegmentPatches> Patches(
    std::shared_ptr<const irs::ColumnPatch> patch) {
    return std::make_shared<const irs::SegmentPatches>(
      std::vector<irs::FieldPatch>{
        {.field = kField, .patch = std::move(patch)}});
  }

  static std::shared_ptr<const StoreEntry> Unit(
    size_t i, std::shared_ptr<const irs::DocumentMask> deleted = nullptr,
    std::shared_ptr<const irs::SegmentPatches> patches = nullptr) {
    return std::make_shared<const StoreEntry>(StoreEntry{
      .segment = Segment(i),
      .deleted = std::move(deleted),
      .patches = std::move(patches),
    });
  }

  static std::shared_ptr<const StoreEntry> Piece(
    size_t i, uint64_t first,
    std::shared_ptr<const irs::DocumentMask> deleted = nullptr) {
    return std::make_shared<const StoreEntry>(StoreEntry{
      .segment = Segment(i),
      .deleted = std::move(deleted),
      .first = first,
      .piece = true,
    });
  }

  static std::shared_ptr<const StoreVersion> State(
    std::vector<std::shared_ptr<const StoreEntry>> entries,
    uint64_t memory_end = 0) {
    auto state = std::make_shared<StoreVersion>();
    state->entries = std::move(entries);
    state->memory_end = memory_end;
    return state;
  }

  static std::optional<search::StoreDelta> Diff(const StoreVersion& from,
                                                const StoreVersion& to) {
    return search::DiffStates(&from, to, {});
  }

  static std::vector<uint64_t> Added(const search::StoreDelta& delta) {
    std::vector<uint64_t> ids;
    for (const auto& added : delta.add) {
      ids.push_back(added.Id());
    }
    return ids;
  }
};

TEST_F(DiffStatesTest, AnUnchangedStateLogsNothing) {
  constexpr std::array<irs::doc_id_t, 1> kDeleted{2};
  const auto unit = Unit(0, Mask(kDeleted));
  const auto piece = Piece(1, 0);
  const auto delta =
    Diff(*State({unit, piece}, kRows), *State({unit, piece}, kRows));
  ASSERT_TRUE(delta);
  EXPECT_TRUE(search::Empty(*delta));
}

TEST_F(DiffStatesTest, LogsOnlyTheDeletesAddedSince) {
  constexpr std::array<irs::doc_id_t, 2> kBefore{2, 3};
  constexpr std::array<irs::doc_id_t, 3> kAfter{2, 3, 6};
  constexpr std::array<irs::doc_id_t, 1> kPieceBefore{1};
  constexpr std::array<irs::doc_id_t, 2> kPieceAfter{1, 4};
  const auto delta = Diff(
    *State({Unit(0, Mask(kBefore)), Piece(1, 0, Mask(kPieceBefore))}, kRows),
    *State({Unit(0, Mask(kAfter)), Piece(1, 0, Mask(kPieceAfter))}, kRows));
  ASSERT_TRUE(delta);
  EXPECT_TRUE(delta->add.empty());
  EXPECT_TRUE(delta->drop.empty());
  ASSERT_EQ(1, delta->segments.size());
  EXPECT_EQ(Id(0), delta->segments[0].segment);
  ASSERT_TRUE(delta->segments[0].deleted);
  EXPECT_EQ(1, delta->segments[0].deleted->Count());
  EXPECT_TRUE(delta->segments[0].deleted->Contains(6));
  ASSERT_EQ(1, delta->pieces.size());
  EXPECT_EQ(0, delta->pieces[0].segment);
  ASSERT_TRUE(delta->pieces[0].deleted);
  EXPECT_EQ(1, delta->pieces[0].deleted->Count());
  EXPECT_TRUE(delta->pieces[0].deleted->Contains(4));
}

TEST_F(DiffStatesTest, RewritesAUnitWhoseDeletesShrank) {
  constexpr std::array<irs::doc_id_t, 2> kBefore{2, 3};
  constexpr std::array<irs::doc_id_t, 1> kAfter{2};
  const auto delta =
    Diff(*State({Unit(0, Mask(kBefore))}), *State({Unit(0, Mask(kAfter))}));
  ASSERT_TRUE(delta);
  EXPECT_EQ(delta->drop, std::vector{Id(0)});
  EXPECT_EQ(Added(*delta), std::vector{Id(0)});
  ASSERT_EQ(1, delta->segments.size());
  EXPECT_EQ(1, delta->segments[0].deleted->Count());
}

TEST_F(DiffStatesTest, LogsTheChunksOfPatchesChangedSince) {
  constexpr std::array<uint64_t, 1> kFirst{1};
  constexpr std::array<uint64_t, 1> kLater{5};
  const auto base = Patch(nullptr, kFirst);
  const auto grown = Patch(base.get(), kLater);
  const auto unchanged = Diff(*State({Unit(0, nullptr, Patches(base))}),
                              *State({Unit(0, nullptr, Patches(base))}));
  ASSERT_TRUE(unchanged);
  EXPECT_TRUE(search::Empty(*unchanged));

  const auto delta = Diff(*State({Unit(0, nullptr, Patches(base))}),
                          *State({Unit(0, nullptr, Patches(grown))}));
  ASSERT_TRUE(delta);
  EXPECT_TRUE(delta->drop.empty());
  ASSERT_EQ(1, delta->segments.size());
  ASSERT_EQ(1, delta->segments[0].patches.size());
  EXPECT_EQ(kField, delta->segments[0].patches[0].field);
  EXPECT_EQ(delta->segments[0].patches[0].patch->EntriesSince(nullptr).rows,
            (std::vector<uint64_t>{1, 5}));
}

TEST_F(DiffStatesTest, RewritesAUnitThatLostAPatchedField) {
  constexpr std::array<uint64_t, 1> kRow{1};
  const auto delta =
    Diff(*State({Unit(0, nullptr, Patches(Patch(nullptr, kRow)))}),
         *State({Unit(0)}));
  ASSERT_TRUE(delta);
  EXPECT_EQ(delta->drop, std::vector{Id(0)});
  EXPECT_EQ(Added(*delta), std::vector{Id(0)});
  EXPECT_TRUE(delta->segments.empty());
}

TEST_F(DiffStatesTest, DropsTheUnitsTheTargetLacks) {
  const auto delta =
    Diff(*State({Unit(0), Unit(1)}), *State({Unit(1), Unit(2)}));
  ASSERT_TRUE(delta);
  EXPECT_EQ(delta->drop, std::vector{Id(0)});
  EXPECT_EQ(Added(*delta), std::vector{Id(2)});
}

TEST_F(DiffStatesTest, WrittenOutPiecesDropTheirPrefix) {
  const auto delta =
    Diff(*State({Piece(0, 0), Piece(1, kRows)}, 2 * kRows),
         *State({Unit(2), Piece(1, kRows), Piece(3, 2 * kRows)}, 3 * kRows));
  ASSERT_TRUE(delta);
  EXPECT_EQ(kRows, delta->drop_memory);
  EXPECT_EQ(Added(*delta), std::vector{Id(2)});
  ASSERT_EQ(1, delta->rows.size());
  EXPECT_EQ(2 * kRows, delta->rows[0].first);
}

TEST_F(DiffStatesTest, AllPiecesWrittenOutDropTheMemory) {
  const auto delta = Diff(*State({Piece(0, 0), Piece(1, kRows)}, 2 * kRows),
                          *State({Unit(2)}, 2 * kRows));
  ASSERT_TRUE(delta);
  EXPECT_EQ(2 * kRows, delta->drop_memory);
  EXPECT_TRUE(delta->rows.empty());
}

TEST_F(DiffStatesTest, APieceBelowTheEndItLacksCannotBeLogged) {
  EXPECT_FALSE(Diff(*State({Piece(0, 0)}, 2 * kRows),
                    *State({Piece(0, 0), Piece(1, kRows)}, 2 * kRows)));
}

TEST_F(DiffStatesTest, APieceDroppedAboveAKeptOneCannotBeLogged) {
  EXPECT_FALSE(Diff(*State({Piece(0, 0), Piece(1, kRows)}, 2 * kRows),
                    *State({Piece(0, 0)}, 2 * kRows)));
}

}  // namespace
}  // namespace sdb::test
