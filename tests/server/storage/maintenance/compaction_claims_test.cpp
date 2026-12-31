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
#include <gtest/gtest.h>

#include <array>
#include <cstdint>
#include <limits>
#include <span>
#include <utility>
#include <vector>

#include "iresearch/index/compaction_policy.hpp"
#include "iresearch/index/docs_mask/doc_removal.hpp"
#include "iresearch/index/merge/order.hpp"
#include "iresearch/index/merge/writer.hpp"
#include "iresearch/index/segment/view.hpp"
#include "iresearch/utils/meta/type_limits.hpp"
#include "server/storage/maintenance/compaction_claims.hpp"
#include "tests/server/storage/test_utils.hpp"

namespace sdb::test {
namespace {

constexpr auto kNoMax = std::numeric_limits<size_t>::max();

bool Any(size_t) { return true; }

bool Changed(const irs::SegmentView& segment) { return segment.HasChanges(); }

const irs::CompactionPolicy& FullMerge() {
  static const auto kPolicy =
    irs::index_utils::MakePolicy(irs::index_utils::CompactionCount{kNoMax});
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

  size_t Compact(const irs::CompactionPolicy& policy) {
    const auto reader = _dir.Read();
    const auto claim = _claims.Select(policy, reader, kNoMax, &Any, &Changed);
    return _dir.Merge(claim.Segments());
  }

  tests::IndexDir _dir{MemoryRoot("compaction_claims")};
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
  const auto claim = _claims.Select(FullMerge(), reader, 3, &Any, &Changed);
  ASSERT_EQ(3, claim.Segments().size());
  EXPECT_EQ(3, _dir.Merge(claim.Segments()));
  EXPECT_EQ(3, _dir.Read().size());
  EXPECT_EQ(5, _dir.Read().LiveDocs());
}

TEST_F(CompactionClaimsTest, AClaimStaysWithinTheDocsAMergeTakes) {
  const tests::EmptySegment most{irs::doc_limits::kMaxDocs - 1};
  const tests::EmptySegment one{1};
  const tests::EmptySegment past{1};
  const std::vector<irs::SegmentView> segments{most, one, past};
  const auto claim = _claims.Select(BudgetedPolicy(segments.size()), segments,
                                    kNoMax, &Any, &Changed);
  ASSERT_EQ(2, claim.Segments().size());
  EXPECT_EQ(&segments[0], claim.Segments()[0]);
  EXPECT_EQ(&segments[1], claim.Segments()[1]);
}

TEST_F(CompactionClaimsTest, ASegmentThatDoesNotFitIsLeftOut) {
  const ::tests::EmptySegment most{irs::doc_limits::kMaxDocs - 1};
  const ::tests::EmptySegment two{2};
  const ::tests::EmptySegment one{1};
  const std::vector<irs::SegmentView> segments{most, two, one};
  const auto claim = _claims.Select(BudgetedPolicy(segments.size()), segments,
                                    kNoMax, &Any, &Changed);
  ASSERT_EQ(2, claim.Segments().size());
  EXPECT_EQ(&segments[0], claim.Segments()[0]);
  EXPECT_EQ(&segments[2], claim.Segments()[1]);
}

TEST_F(CompactionClaimsTest, TheSegmentsBehindFullOnesAreMerged) {
  const ::tests::EmptySegment full{irs::doc_limits::kMaxDocs};
  const ::tests::EmptySegment most{irs::doc_limits::kMaxDocs - 1};
  const ::tests::EmptySegment two{2};
  const ::tests::EmptySegment three{3};
  const std::vector<irs::SegmentView> segments{full, most, two, three};
  const auto policy = BudgetedPolicy(segments.size());
  {
    const auto claim = _claims.Select(policy, segments, kNoMax, &Any, &Changed);
    ASSERT_EQ(2, claim.Segments().size());
    EXPECT_EQ(&segments[2], claim.Segments()[0]);
    EXPECT_EQ(&segments[3], claim.Segments()[1]);
  }
  EXPECT_TRUE(
    _claims.Select(policy, std::span{segments}.first(2), kNoMax, &Any, &Changed)
      .Empty());
}

TEST_F(CompactionClaimsTest, AFullSegmentWithDeletesIsRewrittenAlone) {
  const ::tests::EmptySegment full{irs::doc_limits::kMaxDocs};
  const std::vector<irs::SegmentView> before{full, full};
  irs::DocRemovalBuilder removal;
  removal.Add(1, irs::doc_limits::kMin);
  const auto removed = std::move(removal).Finish(before);
  ASSERT_EQ(1, removed->groups.size());
  const std::vector<irs::SegmentView> segments{
    full,
    irs::SegmentView{full.Base(), &removed->groups.front().docs, nullptr, 0}};
  const auto claim = _claims.Select(BudgetedPolicy(segments.size()), segments,
                                    kNoMax, &Any, &Changed);
  ASSERT_EQ(1, claim.Segments().size());
  EXPECT_EQ(&segments[1], claim.Segments()[0]);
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
    files = tests::FilesOf(before[0], before[0].Base().Files().kinds).size();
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

TEST_F(CompactionClaimsTest, ASingleSegmentIsCompactedWhereItGainsAlone) {
  Commit(1);
  const auto reader = _dir.Read();
  const auto claim =
    _claims.Select(FullMerge(), reader, kNoMax, &Any,
                   [](const irs::SegmentView&) { return true; });
  ASSERT_EQ(1, claim.Segments().size());
  EXPECT_EQ(&reader[0], claim.Segments()[0]);
}

TEST_F(CompactionClaimsTest, SegmentsThatAreNotWantedStay) {
  for (int64_t value = 0; value != 4; ++value) {
    Commit(value);
  }
  const auto wanted = [](size_t i) { return i >= 2; };
  for (const auto& policy : {FullMerge(), BudgetedPolicy(2)}) {
    const auto reader = _dir.Read();
    ASSERT_EQ(4, reader.size());
    const auto claim = _claims.Select(policy, reader, kNoMax, wanted, &Changed);
    irs::Compaction taken{claim.Segments().begin(), claim.Segments().end()};
    absl::c_sort(taken);
    EXPECT_EQ(taken, (irs::Compaction{&reader[2], &reader[3]}));
  }
  {
    const auto reader = _dir.Read();
    const auto claim =
      _claims.Select(FullMerge(), reader, kNoMax, wanted, &Changed);
    ASSERT_EQ(2, _dir.Merge(claim.Segments()));
  }
  EXPECT_EQ(3, _dir.Read().size());
  EXPECT_EQ(4, _dir.Read().LiveDocs());
  ASSERT_NE(0, Compact(FullMerge()));
  EXPECT_EQ(1, _dir.Read().size());
  EXPECT_EQ(4, _dir.Read().LiveDocs());
}

TEST_F(CompactionClaimsTest, AClaimedSegmentIsNotClaimedAgain) {
  for (int64_t value = 0; value != 3; ++value) {
    Commit(value);
  }
  const auto reader = _dir.Read();
  ASSERT_EQ(3, reader.size());
  auto first = _claims.Take(reader, 1, &Any);
  ASSERT_EQ(1, first.Segments().size());
  EXPECT_EQ(&reader[0], first.Segments()[0]);
  const auto rest = _claims.Take(reader, 0, &Any);
  ASSERT_EQ(2, rest.Segments().size());
  EXPECT_TRUE(_claims.Take(reader, 0, &Any).Empty());
  EXPECT_TRUE(
    _claims.Select(FullMerge(), reader, kNoMax, &Any, &Changed).Empty());

  const auto is_first = [](size_t i) { return i == 0; };
  EXPECT_TRUE(_claims.AnyClaimed(reader, is_first));
  first = {};
  EXPECT_FALSE(_claims.AnyClaimed(reader, is_first));
  EXPECT_TRUE(_claims.AnyClaimed(reader, &Any));
  EXPECT_EQ(1, _claims.Take(reader, 0, &Any).Segments().size());
}

}  // namespace
}  // namespace sdb::test
