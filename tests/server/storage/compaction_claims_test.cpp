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
#include "iresearch/index/docs_mask/doc_removal.hpp"
#include "iresearch/index/merge/order.hpp"
#include "iresearch/index/merge/writer.hpp"
#include "iresearch/index/segment/view.hpp"
#include "iresearch/index/compaction_policy.hpp"
#include "iresearch/utils/meta/type_limits.hpp"
#include <limits>
#include <span>
#include <utility>
#include <vector>

#include "server/storage/compaction_claims.hpp"
#include "tests/server/storage/test_utils.hpp"

namespace sdb::test {
namespace {

const irs::CompactionPolicy& FullMerge() {
  static const auto kPolicy = irs::index_utils::MakePolicy(
    irs::index_utils::CompactionCount{std::numeric_limits<size_t>::max()});
  return kPolicy;
}

irs::CompactionPolicy BudgetedPolicy(size_t budget) {
  return [budget](irs::Compaction& candidates,
                  std::span<const irs::SegmentView> segments,
                  const irs::CompactingSegments& unavailable) {
    for (const auto& segment : segments) {
      if (candidates.size() >= budget) {
        break;
      }
      if (unavailable.contains(segment.Id())) {
        continue;
      }
      candidates.emplace_back(&segment);
    }
  };
}

class CompactionClaimsTest : public ::testing::Test {
 protected:
  void Commit(int64_t value) {
    auto session = _dir.Session();
    WriteValues(session, std::array{value});
    _dir.Commit(session);
  }

  size_t Compact(const irs::CompactionPolicy& policy,
                 const irs::MergeProgress& progress = {}) {
    const auto reader = _dir.Read();
    const auto claim =
      _claims.Select(policy, reader, std::numeric_limits<size_t>::max());
    return _dir.Merge(claim.Segments(), {}, progress);
  }

  std::pair<size_t, size_t> StaleAndFresh(uint64_t floor) const {
    std::pair<size_t, size_t> counts;
    for (const auto& segment : _dir.Read()) {
      ++(segment.Id() <= floor ? counts.first : counts.second);
    }
    return counts;
  }

  ::tests::IndexDir _dir =
    DatabaseDir(EngineDb(), MemoryRoot("compaction_claims"));
  search::CompactionClaims _claims;
};

TEST_F(CompactionClaimsTest, ASingleSegmentWithoutDeletesIsNotCompacted) {
  Commit(1);
  EXPECT_EQ(0, Compact(FullMerge()));
  EXPECT_EQ(1, _dir.Read().size());
  EXPECT_EQ(0, _dir.RemoveReleased());
}

TEST_F(CompactionClaimsTest, AClaimTakesAtMostTheInputsMax) {
  for (int64_t value = 0; value != 5; ++value) {
    Commit(value);
  }
  const auto reader = _dir.Read();
  ASSERT_EQ(5, reader.size());
  const auto claim = _claims.Select(FullMerge(), reader, 3);
  ASSERT_EQ(3, claim.Segments().size());
  EXPECT_EQ(3, _dir.Merge(claim.Segments()));
  EXPECT_EQ(3, _dir.Read().size());
  EXPECT_EQ(5, _dir.Read().LiveDocs());
}

TEST_F(CompactionClaimsTest, AClaimStaysWithinTheDocsAMergeTakes) {
  const ::tests::EmptySegment most{irs::doc_limits::kMaxDocs - 1};
  const ::tests::EmptySegment one{1};
  const ::tests::EmptySegment past{1};
  const std::vector<irs::SegmentView> segments{most, one, past};
  const auto claim = _claims.Select(BudgetedPolicy(segments.size()), segments,
                                    std::numeric_limits<size_t>::max());
  ASSERT_EQ(2, claim.Segments().size());
  EXPECT_EQ(&segments[0], claim.Segments()[0]);
  EXPECT_EQ(&segments[1], claim.Segments()[1]);
}

TEST_F(CompactionClaimsTest, ASingleSegmentWithDeletesIsRewritten) {
  {
    auto session = _dir.Session();
    WriteValues(session, std::array<int64_t, 2>{1, 2});
    _dir.Commit(session);
  }
  size_t files = 0;
  {
    const auto before = _dir.Read();
    ASSERT_EQ(1, before.size());
    files = ::tests::FilesOf(before[0], before[0].Base().Files().kinds).size();
    irs::DocRemovalBuilder removal;
    removal.Add(0, irs::doc_limits::kMin);
    _dir.Remove(*std::move(removal).Finish(before));
  }
  EXPECT_EQ(0, _dir.RemoveReleased());

  ASSERT_NE(0, Compact(FullMerge()));
  const auto after = _dir.Read();
  ASSERT_EQ(1, after.size());
  EXPECT_EQ(1, after[0].Docs());
  EXPECT_EQ(1, after[0].LiveDocs());
  EXPECT_EQ(files, _dir.RemoveReleased());
}

TEST_F(CompactionClaimsTest, FloorProtectsStaleAndFreesFresh) {
  Commit(1);
  Commit(2);

  auto guard = _claims.ClaimFloor();
  ASSERT_TRUE(guard.Arm(_dir.SegmentIds()));
  const auto floor = guard.Floor();
  ASSERT_GT(floor, 0);

  Commit(3);
  Commit(4);
  ASSERT_EQ(4, _dir.Read().size());

  ASSERT_NE(0, Compact(FullMerge()));

  const auto [stale, fresh] = StaleAndFresh(floor);
  EXPECT_EQ(2, stale) << "segments below the floor were consolidated";
  EXPECT_EQ(1, fresh) << "segments above the floor were not consolidated";
  EXPECT_EQ(4, _dir.Read().LiveDocs());

  guard = {};
  ASSERT_NE(0, Compact(FullMerge()));
  EXPECT_EQ(1, _dir.Read().size());
  EXPECT_EQ(4, _dir.Read().LiveDocs());
}

TEST_F(CompactionClaimsTest, ABudgetedPolicySpendsItsBudgetAboveTheFloor) {
  Commit(1);
  Commit(2);

  auto guard = _claims.ClaimFloor();
  ASSERT_TRUE(guard.Arm(_dir.SegmentIds()));
  const auto floor = guard.Floor();

  Commit(3);
  Commit(4);

  {
    const auto snapshot = _dir.Read();
    ASSERT_EQ(4, snapshot.size());
    ASSERT_LE(snapshot[0].Id(), floor);
    ASSERT_LE(snapshot[1].Id(), floor);
  }

  ASSERT_NE(0, Compact(BudgetedPolicy(2)))
    << "nothing merged at all: the policy spent its budget below the floor";

  const auto [stale, fresh] = StaleAndFresh(floor);
  EXPECT_EQ(2, stale) << "segments below the floor were consolidated";
  EXPECT_EQ(1, fresh) << "the segments above the floor did not consolidate";
  EXPECT_EQ(4, _dir.Read().LiveDocs());
}

TEST_F(CompactionClaimsTest,
       AClaimedFloorStopsNewMergesUntilTheRunningOnesFinish) {
  Commit(1);
  Commit(2);

  search::CompactionClaims::FloorGuard guard;
  {
    const auto reader = _dir.Read();
    const auto running =
      _claims.Select(FullMerge(), reader, std::numeric_limits<size_t>::max());
    ASSERT_FALSE(running.Empty());

    guard = _claims.ClaimFloor();
    EXPECT_FALSE(guard.Arm(_dir.SegmentIds()))
      << "armed under a merge that holds segments";

    Commit(3);
    Commit(4);
    const auto snapshot = _dir.Read();
    const auto later =
      _claims.Select(FullMerge(), snapshot, std::numeric_limits<size_t>::max());
    EXPECT_TRUE(later.Empty()) << "a merge started while the floor was claimed";
    EXPECT_FALSE(guard.Arm(_dir.SegmentIds()));
  }

  ASSERT_TRUE(guard.Arm(_dir.SegmentIds()))
    << "the floor did not arm once the merge finished";
  const auto snapshot = _dir.Read();
  ASSERT_EQ(4, snapshot.size());
  for (const auto& segment : snapshot) {
    EXPECT_LE(segment.Id(), guard.Floor());
  }
}

TEST_F(CompactionClaimsTest, FloorRefusesWhileAMergeIsRunning) {
  Commit(1);
  Commit(2);

  bool attempted = false;
  bool held = true;
  const irs::MergeProgress progress = [&] {
    if (!attempted) {
      attempted = true;
      held = _claims.ClaimFloor().Arm(_dir.SegmentIds());
    }
    return true;
  };
  ASSERT_NE(0, Compact(FullMerge(), progress));
  ASSERT_TRUE(attempted) << "the progress callback never ran";
  EXPECT_FALSE(held) << "armed a floor while a merge was in flight";

  auto guard = _claims.ClaimFloor();
  EXPECT_TRUE(guard.Arm(_dir.SegmentIds()));
}

}  // namespace
}  // namespace sdb::test
