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

#include <absl/functional/function_ref.h>
#include <gtest/gtest.h>

#include <cstdint>
#include <memory>
#include <optional>
#include <vector>

#include "search/pending_version.h"
#include "search_test_utils.h"

namespace sdb::test {
namespace {

using search::StoreEntry;

constexpr uint64_t kBoundary = 3;

class PrepareAdoptionTest : public OneRowSegmentsTest {
 protected:
  static const std::shared_ptr<const irs::Segment>& Segment(size_t i) {
    return OneRowSegments().Written()[i].segment;
  }
  static uint64_t Id(size_t i) { return Segment(i)->Id(); }
  static std::shared_ptr<const StoreEntry> Unit(size_t i) {
    return std::make_shared<const StoreEntry>(
      StoreEntry{.segment = Segment(i)});
  }
  static std::shared_ptr<const StoreEntry> Piece(size_t i, uint64_t first) {
    return std::make_shared<const StoreEntry>(
      StoreEntry{.segment = Segment(i), .first = first, .piece = true});
  }

  static search::VersionOutputs Outputs() {
    search::VersionOutputs outputs{.boundary = kBoundary};
    outputs.outputs.push_back({
      .segment = Segment(4),
      .inputs = {Id(0)},
      .folded = {{}},
    });
    outputs.outputs.push_back({
      .segment = Segment(5),
      .inputs = {Id(2), Id(3)},
      .folded = {{}, {}},
      .pieces = true,
    });
    return outputs;
  }

  static std::optional<search::Replacement> Adopt(
    std::vector<std::shared_ptr<const StoreEntry>> entries,
    absl::FunctionRef<bool(uint64_t)> available) {
    search::StoreVersion state;
    state.entries = std::move(entries);
    return search::PrepareAdoption(
      state, Outputs(), available,
      [](const std::shared_ptr<const irs::Segment>& segment) {
        auto entry = std::make_shared<StoreEntry>();
        entry->segment = segment;
        return entry;
      },
      search::kAllApplied);
  }

  static bool Any(uint64_t) { return true; }

  static std::vector<uint64_t> Added(const search::Replacement& adoption) {
    std::vector<uint64_t> ids;
    for (const auto& entry : adoption.added) {
      ids.push_back(entry->Id());
    }
    return ids;
  }
};

TEST_F(PrepareAdoptionTest, AdoptsEveryOutputItHolds) {
  const auto adoption = Adopt(
    {Unit(0), Unit(1), Piece(2, 1), Piece(3, 2), Piece(7, kBoundary)}, Any);
  ASSERT_TRUE(adoption);
  EXPECT_EQ(adoption->replaced, (std::vector{Id(0), Id(2), Id(3)}));
  EXPECT_EQ(Added(*adoption), (std::vector{Id(4), Id(5)}));
  EXPECT_EQ(adoption->delta.drop, std::vector{Id(0)});
  EXPECT_EQ(adoption->delta.drop_memory, kBoundary);
}

TEST_F(PrepareAdoptionTest, SkipsAUnitItNoLongerHolds) {
  const auto adoption = Adopt({Unit(1), Piece(2, 1), Piece(3, 2)}, Any);
  ASSERT_TRUE(adoption);
  EXPECT_EQ(adoption->replaced, (std::vector{Id(2), Id(3)}));
  EXPECT_EQ(Added(*adoption), std::vector{Id(5)});
  EXPECT_TRUE(adoption->delta.drop.empty());
  EXPECT_EQ(adoption->delta.drop_memory, kBoundary);
}

TEST_F(PrepareAdoptionTest, SkipsAUnitThatIsNotAvailable) {
  const auto adoption = Adopt({Unit(0), Piece(2, 1), Piece(3, 2)},
                              [](uint64_t id) { return id != Id(0); });
  ASSERT_TRUE(adoption);
  EXPECT_EQ(adoption->replaced, (std::vector{Id(2), Id(3)}));
  EXPECT_EQ(Added(*adoption), std::vector{Id(5)});
}

TEST_F(PrepareAdoptionTest, SkipsPiecesItHoldsOnlyPartOf) {
  const auto adoption = Adopt({Unit(0), Piece(2, 1)}, Any);
  ASSERT_TRUE(adoption);
  EXPECT_EQ(adoption->replaced, std::vector{Id(0)});
  EXPECT_EQ(Added(*adoption), std::vector{Id(4)});
  EXPECT_EQ(adoption->delta.drop_memory, uint64_t{0});
}

TEST_F(PrepareAdoptionTest, SkipsPiecesAboveAnotherPieceItStillHolds) {
  const auto adoption =
    Adopt({Unit(0), Piece(6, 0), Piece(2, 1), Piece(3, 2)}, Any);
  ASSERT_TRUE(adoption);
  EXPECT_EQ(adoption->replaced, std::vector{Id(0)});
  EXPECT_EQ(adoption->delta.drop_memory, uint64_t{0});
}

TEST_F(PrepareAdoptionTest, AdoptsNothingItDoesNotHold) {
  EXPECT_FALSE(Adopt({Unit(1), Piece(6, 0)}, Any));
}

TEST(LineageTest, SelectsVersionsOfOneTickAsTheyWereAdded) {
  const auto lineage = std::make_shared<search::Lineage>();
  const auto add = [&] {
    auto version = std::make_shared<search::PendingVersion>(
      lineage, nullptr, std::make_shared<const search::StoreVersion>());
    lineage->Add(version);
    return version;
  };
  const auto oldest = add();
  const auto older = add();
  const auto unused = add();
  const auto newest = add();
  EXPECT_EQ(lineage->Select({newest.get(), older.get(), oldest.get()}),
            (std::vector<const search::PendingVersion*>{
              oldest.get(), older.get(), newest.get()}));
}

}  // namespace
}  // namespace sdb::test
