////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018 ArangoDB GmbH, Cologne, Germany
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
/// Copyright holder is ArangoDB GmbH, Cologne, Germany
///
/// @author Andrey Abramov
/// @author Vasiliy Nabatchikov
////////////////////////////////////////////////////////////////////////////////

#include <absl/algorithm/container.h>

#include <iresearch/index/segment.hpp>
#include <iresearch/index/segment_session.hpp>
#include <iresearch/utils/index_utils.hpp>
#include <vector>

#include "index_dir.hpp"
#include "tests_shared.hpp"

namespace {

[[maybe_unused]] void PrintCompaction(std::span<const irs::SegmentView> reader,
                                      const irs::CompactionPolicy& policy) {
  struct LessT {
    bool operator()(const irs::SegmentView* lhs,
                    const irs::SegmentView* rhs) const {
      return lhs->Base().Bytes() == rhs->Base().Bytes()
               ? lhs->Id() < rhs->Id()
               : lhs->Base().Bytes() < rhs->Base().Bytes();
    }
  };
  irs::Compaction candidates;
  irs::CompactingSegments compacting_segments;

  size_t i = 0;
  while (true) {
    candidates.clear();
    policy(candidates, reader, compacting_segments);

    if (candidates.empty()) {
      break;
    }

    std::set<const irs::SegmentView*, LessT> sorted_candidates(
      candidates.begin(), candidates.end(), LessT());

    std::cerr << "Compaction " << i++ << ": ";
    for (auto* segment : sorted_candidates) {
      std::cerr << segment->Base().Bytes() << " ("
                << double(segment->LiveDocs()) / segment->Docs() << "), ";
    }
    std::cerr << "\n";

    // register candidates for compaction
    for (const auto* candidate : candidates) {
      compacting_segments.emplace(candidate->Id());
    }
  }
}

void AssertCandidates(std::span<const irs::SegmentView> reader,
                      const std::vector<size_t>& expected_candidates,
                      const irs::Compaction& actual_candidates) {
  ASSERT_EQ(expected_candidates.size(), actual_candidates.size());

  for (const size_t expected_candidate_idx : expected_candidates) {
    const auto& expected_candidate = reader[expected_candidate_idx];
    ASSERT_NE(actual_candidates.end(),
              std::find(actual_candidates.begin(), actual_candidates.end(),
                        &expected_candidate));
  }
}

using Segments = std::vector<irs::WrittenSegment>;

class IndexReaderMock final : public tests::Reader {
 public:
  explicit IndexReaderMock(const ::Segments& segments) { Add(segments); }
};

void AddSegment(Segments& meta, std::string_view, irs::doc_id_t docs_count,
                irs::doc_id_t live_docs_count, size_t size) {
  meta.push_back(
    tests::MakeSegment(meta.size() + 1, docs_count, live_docs_count, size));
}

}  // namespace

TEST(CompactionTierTest, MaxCompactSize) {
  Segments meta;
  for (size_t i = 0; i < 22; ++i) {
    AddSegment(meta, std::to_string(i), 1, 1, 1);
  }
  IndexReaderMock reader{meta};

  {
    irs::index_utils::CompactionTier options;
    options.floor_segment_bytes = 1;
    options.max_segments = std::numeric_limits<size_t>::max();
    options.min_segments = 1;
    options.max_segments_bytes = 10;

    irs::CompactingSegments compacting_segments;
    auto policy = irs::index_utils::MakePolicy(options);

    // 1st tier
    {
      irs::Compaction candidates;
      policy(candidates, reader, compacting_segments);
      // register candidates for compaction
      for (const auto* candidate : candidates) {
        compacting_segments.emplace(candidate->Id());
      }
      ASSERT_EQ(options.max_segments_bytes, candidates.size());
    }

    // 2nd tier
    {
      irs::Compaction candidates;
      policy(candidates, reader, compacting_segments);
      // register candidates for compaction
      for (const auto* candidate : candidates) {
        compacting_segments.emplace(candidate->Id());
      }
      ASSERT_EQ(options.max_segments_bytes, candidates.size());
    }

    // 3rd tier
    {
      irs::Compaction candidates;
      policy(candidates, reader, compacting_segments);
      // register candidates for compaction
      for (const auto* candidate : candidates) {
        compacting_segments.emplace(candidate->Id());
      }
      ASSERT_EQ(reader.size() - 2 * options.max_segments_bytes,
                candidates.size());
    }

    // last empty tier
    {
      irs::Compaction candidates;
      policy(candidates, reader, compacting_segments);
      ASSERT_TRUE(candidates.empty());
    }
  }

  // invalid options: max_segments_bytes == 0
  {
    irs::index_utils::CompactionTier options;
    options.floor_segment_bytes = 1;
    options.max_segments = std::numeric_limits<size_t>::max();
    options.min_segments = 1;
    options.max_segments_bytes = 0;

    irs::CompactingSegments compacting_segments;
    auto policy = irs::index_utils::MakePolicy(options);

    // all segments are too big
    {
      irs::Compaction candidates;
      policy(candidates, reader, compacting_segments);
      ASSERT_TRUE(candidates.empty());
    }
  }
}

TEST(CompactionTierTest, EmptyMeta) {
  Segments meta;
  IndexReaderMock reader{meta};

  irs::index_utils::CompactionTier options;
  options.floor_segment_bytes = 1;
  options.max_segments = 10;
  options.min_segments = 1;
  options.max_segments_bytes = std::numeric_limits<size_t>::max();

  irs::CompactingSegments compacting_segments;
  auto policy = irs::index_utils::MakePolicy(options);
  irs::Compaction candidates;
  policy(candidates, reader, compacting_segments);
  ASSERT_TRUE(candidates.empty());
}

TEST(CompactionTierTest, EmptyCompactingSegment) {
  Segments meta;
  AddSegment(meta, "empty", 1, 0, 1);
  IndexReaderMock reader{meta};

  irs::index_utils::CompactionTier options;
  options.floor_segment_bytes = 1;
  options.max_segments = 10;
  options.min_segments = 1;
  options.max_segments_bytes = std::numeric_limits<size_t>::max();

  irs::CompactingSegments compacting_segments{reader[0].Id()};
  auto policy = irs::index_utils::MakePolicy(options);
  irs::Compaction candidates;
  policy(candidates, reader, compacting_segments);
  ASSERT_TRUE(candidates.empty());  // skip empty compacting segments
}

TEST(CompactionTierTest, EmptySegment) {
  Segments meta;
  AddSegment(meta, "empty", 0, 0, 1);
  IndexReaderMock reader{meta};

  irs::index_utils::CompactionTier options;
  options.floor_segment_bytes = 1;
  options.max_segments = 10;
  options.min_segments = 1;
  options.max_segments_bytes = std::numeric_limits<size_t>::max();

  irs::CompactingSegments compacting_segments{reader[0].Id()};
  auto policy = irs::index_utils::MakePolicy(options);
  irs::Compaction candidates;
  policy(candidates, reader, compacting_segments);
  ASSERT_TRUE(candidates.empty());  // skip empty segments
}

TEST(CompactionTierTest, MaxCompactionCount) {
  // generate meta
  Segments meta;
  for (size_t i = 0; i < 22; ++i) {
    AddSegment(meta, std::to_string(i), 1, 1, 1);
  }
  IndexReaderMock reader{meta};

  {
    irs::index_utils::CompactionTier options;
    options.floor_segment_bytes = 1;
    options.max_segments = 10;
    options.min_segments = 1;
    options.max_segments_bytes = std::numeric_limits<size_t>::max();

    irs::CompactingSegments compacting_segments;
    auto policy = irs::index_utils::MakePolicy(options);

    // 1st tier
    {
      irs::Compaction candidates;
      policy(candidates, reader, compacting_segments);
      // register candidates for compaction
      for (const auto* candidate : candidates) {
        compacting_segments.emplace(candidate->Id());
      }
      ASSERT_EQ(options.max_segments, candidates.size());
    }

    // 2nd tier
    {
      irs::Compaction candidates;
      policy(candidates, reader, compacting_segments);
      // register candidates for compaction
      for (const auto* candidate : candidates) {
        compacting_segments.emplace(candidate->Id());
      }
      ASSERT_EQ(options.max_segments, candidates.size());
    }

    // 3rd tier
    {
      irs::Compaction candidates;
      policy(candidates, reader, compacting_segments);
      // register candidates for compaction
      for (const auto* candidate : candidates) {
        compacting_segments.emplace(candidate->Id());
      }
      ASSERT_EQ(reader.size() - 2 * options.max_segments, candidates.size());
    }

    // last empty tier
    {
      irs::Compaction candidates;
      policy(candidates, reader, compacting_segments);
      ASSERT_TRUE(candidates.empty());
    }
  }

  // max_segments == std::numeric_limits<size_t>::max()
  {
    irs::index_utils::CompactionTier options;
    options.floor_segment_bytes = 1;
    options.max_segments = std::numeric_limits<size_t>::max();
    options.min_segments = 1;
    options.max_segments_bytes = std::numeric_limits<size_t>::max();

    irs::CompactingSegments compacting_segments;
    auto policy = irs::index_utils::MakePolicy(options);

    // 1st tier
    {
      irs::Compaction candidates;
      policy(candidates, reader, compacting_segments);
      // register candidates for compaction
      for (const auto* candidate : candidates) {
        compacting_segments.emplace(candidate->Id());
      }
      ASSERT_EQ(reader.size(), candidates.size());
    }

    // last empty tier
    {
      irs::Compaction candidates;
      policy(candidates, reader, compacting_segments);
      ASSERT_TRUE(candidates.empty());
    }
  }

  // invalid options: max_segments == 0
  {
    irs::index_utils::CompactionTier options;
    options.floor_segment_bytes = 1;
    options.max_segments = 0;
    options.min_segments = 1;
    options.max_segments_bytes = std::numeric_limits<size_t>::max();

    irs::CompactingSegments compacting_segments;
    auto policy = irs::index_utils::MakePolicy(options);

    // last empty tier
    {
      irs::Compaction candidates;
      policy(candidates, reader, compacting_segments);
      ASSERT_TRUE(candidates.empty());
    }
  }

  // invalid options: floor_segments_bytes == 0
  {
    irs::index_utils::CompactionTier options;
    options.floor_segment_bytes = 0;
    options.max_segments = 10;
    options.min_segments = 3;
    options.max_segments_bytes = std::numeric_limits<size_t>::max();

    irs::CompactingSegments compacting_segments;
    auto policy = irs::index_utils::MakePolicy(options);

    // 1st tier
    {
      irs::Compaction candidates;
      policy(candidates, reader, compacting_segments);
      // register candidates for compaction
      for (const auto* candidate : candidates) {
        compacting_segments.emplace(candidate->Id());
      }
      ASSERT_EQ(options.max_segments, candidates.size());
    }

    // 2nd tier
    {
      irs::Compaction candidates;
      policy(candidates, reader, compacting_segments);
      // register candidates for compaction
      for (const auto* candidate : candidates) {
        compacting_segments.emplace(candidate->Id());
      }
      ASSERT_EQ(options.max_segments, candidates.size());
    }

    // last empty tier
    {
      irs::Compaction candidates;
      policy(candidates, reader, compacting_segments);
      ASSERT_TRUE(candidates.empty());
    }
  }
}

TEST(CompactionTierTest, MinCompactionCount) {
  // generate meta
  Segments meta;
  for (size_t i = 0; i < 22; ++i) {
    AddSegment(meta, std::to_string(i), 1, 1, 1);
  }
  IndexReaderMock reader{meta};

  // min_segments == 3
  {
    irs::index_utils::CompactionTier options;
    options.floor_segment_bytes = 1;
    options.max_segments = 10;
    options.min_segments = 3;
    options.max_segments_bytes = std::numeric_limits<size_t>::max();

    irs::CompactingSegments compacting_segments;
    auto policy = irs::index_utils::MakePolicy(options);

    // 1st tier
    {
      irs::Compaction candidates;
      policy(candidates, reader, compacting_segments);
      // register candidates for compaction
      for (const auto* candidate : candidates) {
        compacting_segments.emplace(candidate->Id());
      }
      ASSERT_EQ(options.max_segments, candidates.size());
    }

    // 2nd tier
    {
      irs::Compaction candidates;
      policy(candidates, reader, compacting_segments);
      // register candidates for compaction
      for (const auto* candidate : candidates) {
        compacting_segments.emplace(candidate->Id());
      }
      ASSERT_EQ(options.max_segments, candidates.size());
    }

    // last empty tier
    {
      irs::Compaction candidates;
      policy(candidates, reader, compacting_segments);
      ASSERT_TRUE(candidates.empty());
    }
  }

  // invalid options: min_segments == 1
  {
    irs::index_utils::CompactionTier options;
    options.floor_segment_bytes = 1;
    options.max_segments = 10;
    options.min_segments = 0;
    options.max_segments_bytes = std::numeric_limits<size_t>::max();

    irs::CompactingSegments compacting_segments;
    auto policy = irs::index_utils::MakePolicy(options);

    // 1st tier
    {
      irs::Compaction candidates;
      policy(candidates, reader, compacting_segments);
      // register candidates for compaction
      for (const auto* candidate : candidates) {
        compacting_segments.emplace(candidate->Id());
      }
      ASSERT_EQ(options.max_segments, candidates.size());
    }

    // 2nd tier
    {
      irs::Compaction candidates;
      policy(candidates, reader, compacting_segments);
      // register candidates for compaction
      for (const auto* candidate : candidates) {
        compacting_segments.emplace(candidate->Id());
      }
      ASSERT_EQ(options.max_segments, candidates.size());
    }

    // 3rd tier
    {
      irs::Compaction candidates;
      policy(candidates, reader, compacting_segments);
      // register candidates for compaction
      for (const auto* candidate : candidates) {
        compacting_segments.emplace(candidate->Id());
      }
      ASSERT_EQ(reader.size() - 2 * options.max_segments, candidates.size());
    }

    // last empty tier
    {
      irs::Compaction candidates;
      policy(candidates, reader, compacting_segments);
      ASSERT_TRUE(candidates.empty());
    }
  }

  // invalid options: min_segments > max_segments
  {
    irs::index_utils::CompactionTier options;
    options.floor_segment_bytes = 1;
    options.max_segments = 10;
    options.min_segments = std::numeric_limits<size_t>::max();
    options.max_segments_bytes = std::numeric_limits<size_t>::max();

    irs::CompactingSegments compacting_segments;
    auto policy = irs::index_utils::MakePolicy(options);

    // 1st tier
    {
      irs::Compaction candidates;
      policy(candidates, reader, compacting_segments);
      // register candidates for compaction
      for (const auto* candidate : candidates) {
        compacting_segments.emplace(candidate->Id());
      }
      ASSERT_EQ(options.max_segments, candidates.size());
    }

    // 2nd tier
    {
      irs::Compaction candidates;
      policy(candidates, reader, compacting_segments);
      // register candidates for compaction
      for (const auto* candidate : candidates) {
        compacting_segments.emplace(candidate->Id());
      }
      ASSERT_EQ(options.max_segments, candidates.size());
    }

    // last empty tier
    {
      irs::Compaction candidates;
      policy(candidates, reader, compacting_segments);
      ASSERT_TRUE(candidates.empty());
    }
  }

  // invalid options: min_segments > max_segments
  {
    irs::index_utils::CompactionTier options;
    options.floor_segment_bytes = 1;
    options.max_segments = std::numeric_limits<size_t>::max();
    options.min_segments = std::numeric_limits<size_t>::max();
    options.max_segments_bytes = std::numeric_limits<size_t>::max();

    irs::CompactingSegments compacting_segments;
    auto policy = irs::index_utils::MakePolicy(options);

    // can't find anything
    {
      irs::Compaction candidates;
      policy(candidates, reader, compacting_segments);
      ASSERT_TRUE(candidates.empty());
    }
  }
}

TEST(CompactionTierTest, CompactFloor) {
  // generate meta
  Segments meta;
  {
    size_t i = 0;
    for (; i < 5; ++i) {
      AddSegment(meta, std::to_string(i), 1, 1, 2 * i);
    }
    for (; i < 22; ++i) {
      AddSegment(meta, std::to_string(i), 1, 1, 2 * i);
    }
  }
  IndexReaderMock reader{meta};

  {
    irs::index_utils::CompactionTier options;
    options.floor_segment_bytes = 8;
    options.max_segments = reader.size();
    options.min_segments = 1;
    options.max_segments_bytes = std::numeric_limits<size_t>::max();

    irs::CompactingSegments compacting_segments;
    auto policy = irs::index_utils::MakePolicy(options);

    // 1st tier
    {
      irs::Compaction candidates;
      policy(candidates, reader, compacting_segments);
      // register candidates for compaction
      for (const auto* candidate : candidates) {
        compacting_segments.emplace(candidate->Id());
      }
      ASSERT_EQ(5, candidates.size());

      for (size_t i = 0; i < candidates.size(); ++i) {
        ASSERT_NE(candidates.end(),
                  std::find(candidates.begin(), candidates.end(), &reader[i]));
      }
    }

    // 2nd tier
    {
      irs::Compaction candidates;
      policy(candidates, reader, compacting_segments);
      // register candidates for compaction
      for (const auto* candidate : candidates) {
        compacting_segments.emplace(candidate->Id());
      }
      ASSERT_EQ(reader.size() - 5, candidates.size());
    }

    // last empty tier
    {
      irs::Compaction candidates;
      policy(candidates, reader, compacting_segments);
      ASSERT_TRUE(candidates.empty());
    }
  }

  // enormous floor value, treat all segments as equal
  {
    irs::index_utils::CompactionTier options;
    options.floor_segment_bytes = std::numeric_limits<uint32_t>::max();
    options.max_segments = std::numeric_limits<size_t>::max();
    options.min_segments = 1;
    options.max_segments_bytes = std::numeric_limits<size_t>::max();

    irs::CompactingSegments compacting_segments;
    auto policy = irs::index_utils::MakePolicy(options);

    // 1st tier
    {
      irs::Compaction candidates;
      policy(candidates, reader, compacting_segments);
      // register candidates for compaction
      for (const auto* candidate : candidates) {
        compacting_segments.emplace(candidate->Id());
      }
      ASSERT_EQ(reader.size(), candidates.size());
    }

    // last empty tier
    {
      irs::Compaction candidates;
      policy(candidates, reader, compacting_segments);
      ASSERT_TRUE(candidates.empty());
    }
  }
}

TEST(CompactionTierTest, PreferSegmentsWithRemovals) {
  // generate meta
  Segments meta;
  AddSegment(meta, "0", 10, 10, 10);
  AddSegment(meta, "1", 10, 10, 10);
  AddSegment(meta, "2", 11, 10, 11);
  AddSegment(meta, "3", 11, 10, 11);
  IndexReaderMock reader{meta};

  // ensure policy prefers segments with removals
  irs::index_utils::CompactionTier options;
  options.floor_segment_bytes = 1;
  options.max_segments = 2;
  options.min_segments = 1;
  options.max_segments_bytes = std::numeric_limits<size_t>::max();

  irs::CompactingSegments compacting_segments;
  auto policy = irs::index_utils::MakePolicy(options);

  const std::vector<std::vector<size_t>> expected_tiers{{2, 3}, {0, 1}};

  for (auto& expected_tier : expected_tiers) {
    irs::Compaction candidates;
    policy(candidates, reader, compacting_segments);
    AssertCandidates(reader, expected_tier, candidates);
    candidates.clear();
    policy(candidates, reader, compacting_segments);
    AssertCandidates(reader, expected_tier, candidates);
    // register candidates for compaction
    for (const auto* candidate : candidates) {
      compacting_segments.emplace(candidate->Id());
    }
  }

  // no more segments to compact
  {
    irs::Compaction candidates;
    policy(candidates, reader, compacting_segments);
    ASSERT_TRUE(candidates.empty());
  }
}

TEST(CompactionTierTest, Singleton) {
  irs::index_utils::CompactionTier options;
  options.floor_segment_bytes = 1;
  options.max_segments = std::numeric_limits<size_t>::max();
  options.min_segments = 1;
  options.max_segments_bytes = std::numeric_limits<size_t>::max();
  auto policy = irs::index_utils::MakePolicy(options);

  // singleton compaction without removals
  {
    irs::CompactingSegments compacting_segments;
    Segments meta;
    AddSegment(meta, "0", 100, 100, 150);
    IndexReaderMock reader{meta};

    // avoid having singletone merges without removals
    {
      irs::Compaction candidates;
      policy(candidates, reader, compacting_segments);
      ASSERT_TRUE(candidates.empty());
    }
  }

  // singleton compaction with removals
  {
    irs::CompactingSegments compacting_segments;
    Segments meta;
    AddSegment(meta, "0", 100, 99, 150);
    IndexReaderMock reader{meta};

    // 1st tier
    {
      irs::Compaction candidates;
      policy(candidates, reader, compacting_segments);
      AssertCandidates(reader, {0}, candidates);
      candidates.clear();
      policy(candidates, reader, compacting_segments);
      AssertCandidates(reader, {0}, candidates);
      // register candidates for compaction
      for (const auto* candidate : candidates) {
        compacting_segments.emplace(candidate->Id());
      }
    }

    {
      irs::Compaction candidates;
      policy(candidates, reader, compacting_segments);
      ASSERT_TRUE(candidates.empty());
    }
  }
}

TEST(CompactionTierTest, SingletonWaitsForEnoughRemovals) {
  irs::index_utils::CompactionTier options;
  options.floor_segment_bytes = 1;
  options.max_segments = std::numeric_limits<size_t>::max();
  options.min_segments = 1;
  options.max_segments_bytes = std::numeric_limits<size_t>::max();
  options.min_singleton_removals = 0.2;
  auto policy = irs::index_utils::MakePolicy(options);

  struct Case {
    irs::doc_id_t live;
    bool rewritten;
  };
  for (const auto& c :
       {Case{99, false}, Case{81, false}, Case{80, true}, Case{10, true}}) {
    SCOPED_TRACE(c.live);
    irs::CompactingSegments compacting_segments;
    Segments meta;
    AddSegment(meta, "0", 100, c.live, 150);
    IndexReaderMock reader{meta};
    irs::Compaction candidates;
    policy(candidates, reader, compacting_segments);
    if (c.rewritten) {
      AssertCandidates(reader, {0}, candidates);
    } else {
      ASSERT_TRUE(candidates.empty());
    }
  }

  Segments meta;
  AddSegment(meta, "0", 100, 99, 150);
  AddSegment(meta, "1", 100, 100, 150);
  IndexReaderMock reader{meta};
  irs::CompactingSegments compacting_segments;
  irs::Compaction candidates;
  policy(candidates, reader, compacting_segments);
  AssertCandidates(reader, {0, 1}, candidates);
}

TEST(CompactionTierTest, SingletonRewritesAtFewerDeletedRows) {
  irs::index_utils::CompactionTier options;
  options.floor_segment_bytes = 1;
  options.max_segments = std::numeric_limits<size_t>::max();
  options.min_segments = 1;
  options.max_segments_bytes = std::numeric_limits<size_t>::max();
  options.min_singleton_removals = 0.1;
  struct Case {
    double min_deletes;
    irs::doc_id_t live;
    bool rewritten;
  };
  for (const auto& c :
       {Case{0.02, 99, false}, Case{0.02, 98, true}, Case{0.02, 97, true},
        Case{1., 98, false}, Case{1., 90, true}, Case{0., 99, true},
        Case{0., 100, false}}) {
    SCOPED_TRACE(c.min_deletes);
    SCOPED_TRACE(c.live);
    options.min_singleton_deletes = c.min_deletes;
    irs::CompactingSegments compacting_segments;
    Segments meta;
    AddSegment(meta, "0", 100, c.live, 150);
    IndexReaderMock reader{meta};
    irs::Compaction candidates;
    irs::index_utils::MakePolicy(options)(candidates, reader,
                                          compacting_segments);
    if (c.rewritten) {
      AssertCandidates(reader, {0}, candidates);
    } else {
      ASSERT_TRUE(candidates.empty());
    }
  }
}

TEST(CompactionTierTest, LargeSegmentsMergeOnlyWithMoreDeletesThanAverage) {
  irs::index_utils::CompactionTier options;
  options.floor_segment_bytes = 1;
  options.max_segments = 10;
  options.min_segments = 1;
  options.max_segments_bytes = 100;
  const auto merged = [&](irs::doc_id_t first_live) {
    Segments meta;
    AddSegment(meta, "0", 100, first_live, 30);
    AddSegment(meta, "1", 100, 100, 30);
    AddSegment(meta, "2", 100, 100, 30);
    IndexReaderMock reader{meta};
    irs::CompactingSegments compacting_segments;
    irs::Compaction candidates;
    irs::index_utils::MakePolicy(options)(candidates, reader,
                                          compacting_segments);
    std::vector<uint64_t> ids;
    for (const auto* candidate : candidates) {
      ids.push_back(candidate->Id());
    }
    absl::c_sort(ids);
    return ids;
  };
  using Ids = std::vector<uint64_t>;
  EXPECT_EQ((Ids{1, 2, 3}), merged(100));
  EXPECT_EQ((Ids{1, 2, 3}), merged(90));
  options.large_segment_share = 0.25;
  EXPECT_EQ((Ids{}), merged(100));
  EXPECT_EQ((Ids{1}), merged(90));
}

TEST(CompactionTierTest, LargestShareKeepsBigSegmentsOutOfSmallMerges) {
  irs::index_utils::CompactionTier options;
  options.floor_segment_bytes = 10;
  options.max_segments = 10;
  options.min_segments = 1;
  options.max_segments_bytes = std::numeric_limits<size_t>::max();
  const auto merged = [&](std::vector<size_t> sizes) {
    Segments meta;
    for (size_t i = 0; i != sizes.size(); ++i) {
      AddSegment(meta, std::to_string(i), 100, 100, sizes[i]);
    }
    IndexReaderMock reader{meta};
    irs::CompactingSegments compacting_segments;
    irs::Compaction candidates;
    irs::index_utils::MakePolicy(options)(candidates, reader,
                                          compacting_segments);
    sizes.clear();
    for (const auto* candidate : candidates) {
      sizes.push_back(candidate->Base().Bytes());
    }
    absl::c_sort(sizes);
    return sizes;
  };
  using Sizes = std::vector<size_t>;
  EXPECT_EQ((Sizes{30, 710}), merged({30, 710}));
  options.max_largest_share = 0.5;
  EXPECT_EQ((Sizes{}), merged({30, 710}));
  EXPECT_EQ((Sizes{30, 30}), merged({30, 30, 710}));
  EXPECT_EQ((Sizes{500, 500}), merged({500, 500}));
  EXPECT_EQ((Sizes{300, 400, 500}), merged({300, 400, 500}));
  EXPECT_EQ((Sizes{1, 2, 3}), merged({1, 2, 3, 700}));
}

TEST(CompactionTierTest, LargeSegmentsAreNotRewrittenToRemoveOne) {
  irs::index_utils::CompactionTier options;
  options.floor_segment_bytes = 10;
  options.max_segments = 10;
  options.min_segments = 1;
  options.max_segments_bytes = 5000;
  const auto merged = [&](std::vector<size_t> sizes) {
    Segments meta;
    for (size_t i = 0; i != sizes.size(); ++i) {
      AddSegment(meta, std::to_string(i), 100, 100, sizes[i]);
    }
    IndexReaderMock reader{meta};
    irs::CompactingSegments compacting_segments;
    irs::Compaction candidates;
    irs::index_utils::MakePolicy(options)(candidates, reader,
                                          compacting_segments);
    sizes.clear();
    for (const auto* candidate : candidates) {
      sizes.push_back(candidate->Base().Bytes());
    }
    absl::c_sort(sizes);
    return sizes;
  };
  using Sizes = std::vector<size_t>;
  EXPECT_EQ((Sizes{}), merged({2400, 2400}));
  EXPECT_EQ((Sizes{}), merged({2400, 2400, 2400}));
  EXPECT_EQ((Sizes{1200, 1300}), merged({1200, 1300}));
  EXPECT_EQ((Sizes{1600, 1600, 1600}), merged({1600, 1600, 1600}));
  EXPECT_EQ((Sizes(10, 340)), merged(Sizes(10, 340)));
  EXPECT_EQ((Sizes{100, 100}), merged({100, 100, 2400, 2400}));
}

TEST(CompactionTierTest, NeighboursMergeInTheirOrder) {
  irs::index_utils::CompactionTier options;
  options.floor_segment_bytes = 10;
  options.max_segments = 10;
  options.max_segments_bytes = 5000;
  const auto merged = [&](const std::vector<size_t>& sizes,
                          const std::vector<uint64_t>& busy = {}) {
    Segments meta;
    for (size_t i = 0; i != sizes.size(); ++i) {
      AddSegment(meta, std::to_string(i), 100, 100, sizes[i]);
    }
    IndexReaderMock reader{meta};
    const irs::CompactingSegments compacting_segments{busy.begin(), busy.end()};
    irs::Compaction candidates;
    irs::index_utils::MakePolicy(options)(candidates, reader,
                                          compacting_segments);
    std::vector<uint64_t> ids;
    for (const auto* candidate : candidates) {
      ids.push_back(candidate->Id());
    }
    return ids;
  };
  using Ids = std::vector<uint64_t>;
  EXPECT_EQ((Ids{3, 2, 1}), merged({500, 400, 300}));
  EXPECT_EQ((Ids{1, 3, 4, 6}), merged({100, 4000, 100, 100, 4000, 100}));
  options.neighbours = true;
  EXPECT_EQ((Ids{1, 2, 3}), merged({500, 400, 300}));
  EXPECT_EQ((Ids{3, 4}), merged({100, 4000, 100, 100, 4000, 100}));
  EXPECT_EQ((Ids{1, 2}), merged({100, 100, 100, 100, 100}, {3}));
  EXPECT_EQ((Ids{3, 4, 5}), merged({100, 100, 100, 100, 100}, {2}));
  EXPECT_EQ((Ids{}), merged({100, 100, 100}, {2}));
  EXPECT_EQ((Ids{}), merged({100, 4000, 100}));
}

TEST(CompactionTierTest, Defaults) {
  irs::index_utils::CompactionTier options;
  auto policy = irs::index_utils::MakePolicy(options);

  {
    irs::CompactingSegments compacting_segments;

    Segments meta;
    AddSegment(meta, "0", 100, 100, 150);
    AddSegment(meta, "1", 100, 100, 100);
    AddSegment(meta, "2", 100, 100, 100);
    AddSegment(meta, "3", 100, 100, 100);
    AddSegment(meta, "4", 100, 100, 100);
    IndexReaderMock reader{meta};

    // 1st tier
    {
      irs::Compaction candidates;
      policy(candidates, reader, compacting_segments);
      AssertCandidates(reader, {0, 1, 2, 3, 4}, candidates);
      candidates.clear();
      policy(candidates, reader, compacting_segments);
      AssertCandidates(reader, {0, 1, 2, 3, 4}, candidates);
      // register candidates for compaction
      for (const auto* candidate : candidates) {
        compacting_segments.emplace(candidate->Id());
      }
    }

    // no more segments to compact
    {
      irs::Compaction candidates;
      policy(candidates, reader, compacting_segments);
      ASSERT_TRUE(candidates.empty());
    }
  }

  {
    irs::CompactingSegments compacting_segments;
    Segments meta;
    AddSegment(meta, "0", 100, 100, 150);
    AddSegment(meta, "1", 100, 100, 100);
    AddSegment(meta, "2", 100, 100, 100);
    AddSegment(meta, "3", 100, 100, 100);
    AddSegment(meta, "4", 100, 100, 100);
    AddSegment(meta, "5", 100, 100, 100);
    AddSegment(meta, "6", 100, 100, 100);
    AddSegment(meta, "7", 100, 100, 100);
    AddSegment(meta, "8", 100, 100, 100);
    AddSegment(meta, "9", 100, 100, 100);
    AddSegment(meta, "10", 100, 100, 100);
    IndexReaderMock reader{meta};

    // 1st tier
    {
      irs::Compaction candidates;
      policy(candidates, reader, compacting_segments);
      AssertCandidates(reader, {1, 2, 3, 4, 5, 6, 7, 8, 9, 10}, candidates);
      candidates.clear();
      policy(candidates, reader, compacting_segments);
      AssertCandidates(reader, {1, 2, 3, 4, 5, 6, 7, 8, 9, 10}, candidates);
      // register candidates for compaction
      for (const auto* candidate : candidates) {
        compacting_segments.emplace(candidate->Id());
      }
    }

    // no more segments to compact
    {
      irs::Compaction candidates;
      policy(candidates, reader, compacting_segments);
      ASSERT_TRUE(candidates.empty());
    }
  }
}

TEST(CompactionTierTest, NoCandidates) {
  irs::index_utils::CompactionTier options;
  options.floor_segment_bytes = 2097152;
  options.max_segments_bytes = 4294967296;
  options.min_segments = 5;  // min number of segments per tier to merge at once
  // max number of segments per tier to merge at once
  options.max_segments = 10;
  auto policy = irs::index_utils::MakePolicy(options);

  irs::CompactingSegments compacting_segments;
  Segments meta;
  AddSegment(meta, "0", 100, 100, 141747);
  AddSegment(meta, "1", 100, 100, 1548373791);
  AddSegment(meta, "2", 100, 100, 1699787770);
  AddSegment(meta, "3", 100, 100, 1861963739);
  AddSegment(meta, "4", 100, 100, 2013404723);
  IndexReaderMock reader{meta};

  irs::Compaction candidates;
  policy(candidates, reader, compacting_segments);
  ASSERT_TRUE(candidates.empty());  // candidates too large
}

TEST(CompactionTierTest, SkewedSegments) {
  {
    irs::index_utils::CompactionTier options;
    // min number of segments per tier to merge at once
    options.min_segments = 1;
    // max number of segments per tier to merge at once
    options.max_segments = 10;
    options.max_segments_bytes = 2500;  // max size of the merge
    // smaller segments will be treated as equal to this value
    options.floor_segment_bytes = 50;
    auto policy = irs::index_utils::MakePolicy(options);

    irs::CompactingSegments compacting_segments;
    Segments meta;
    AddSegment(meta, "0", 100, 100, 10);
    AddSegment(meta, "1", 100, 100, 40);
    AddSegment(meta, "2", 100, 100, 60);
    AddSegment(meta, "3", 100, 100, 70);
    AddSegment(meta, "4", 100, 100, 100);
    AddSegment(meta, "5", 100, 100, 150);
    AddSegment(meta, "6", 100, 100, 200);
    AddSegment(meta, "7", 100, 100, 500);
    AddSegment(meta, "8", 100, 100, 750);
    AddSegment(meta, "9", 100, 100, 1100);
    AddSegment(meta, "10", 100, 100, 90);
    AddSegment(meta, "11", 100, 100, 75);
    AddSegment(meta, "12", 100, 100, 1500);
    AddSegment(meta, "13", 100, 100, 10000);
    AddSegment(meta, "14", 100, 100, 5000);
    AddSegment(meta, "15", 100, 100, 1750);
    AddSegment(meta, "16", 100, 100, 690);
    IndexReaderMock reader{meta};

    const std::vector<std::vector<size_t>> expected_tiers{
      {0, 1, 2, 3, 4, 10, 11},
      {5, 6},
      {7, 8, 16},
    };

    for (auto& expected_tier : expected_tiers) {
      irs::Compaction candidates;
      policy(candidates, reader, compacting_segments);
      AssertCandidates(reader, expected_tier, candidates);
      candidates.clear();
      policy(candidates, reader, compacting_segments);
      AssertCandidates(reader, expected_tier, candidates);
      // register candidates for compaction
      for (const auto* candidate : candidates) {
        compacting_segments.emplace(candidate->Id());
      }
    }

    // no more segments to compact
    {
      irs::Compaction candidates;
      policy(candidates, reader, compacting_segments);
      ASSERT_TRUE(candidates.empty());
    }
  }

  {
    irs::index_utils::CompactionTier options;
    // min number of segments per tier to merge at once
    options.min_segments = 1;
    // max number of segments per tier to merge at once
    options.max_segments = 10;
    options.max_segments_bytes = 250000;  // max size of the merge
    // smaller segments will be treated as equal to this value
    options.floor_segment_bytes = 50;
    auto policy = irs::index_utils::MakePolicy(options);

    irs::CompactingSegments compacting_segments;
    Segments meta;
    AddSegment(meta, "0", 100, 100, 10);
    AddSegment(meta, "1", 100, 100, 100);
    AddSegment(meta, "2", 100, 100, 500);
    AddSegment(meta, "3", 100, 100, 1000);
    AddSegment(meta, "4", 100, 100, 2000);
    AddSegment(meta, "5", 100, 100, 4000);
    AddSegment(meta, "6", 100, 100, 12000);
    AddSegment(meta, "7", 100, 100, 30000);
    AddSegment(meta, "8", 100, 100, 50000);
    AddSegment(meta, "9", 100, 100, 100000);
    IndexReaderMock reader{meta};

    const std::vector<std::vector<size_t>> expected_tiers{
      {0, 1},
      {2, 3},
      {4, 5},
      {6, 7, 8},
    };

    for (auto& expected_tier : expected_tiers) {
      irs::Compaction candidates;
      policy(candidates, reader, compacting_segments);
      AssertCandidates(reader, expected_tier, candidates);
      candidates.clear();
      policy(candidates, reader, compacting_segments);
      AssertCandidates(reader, expected_tier, candidates);
      // register candidates for compaction
      for (const auto* candidate : candidates) {
        compacting_segments.emplace(candidate->Id());
      }
    }

    // no more segments to compact
    {
      irs::Compaction candidates;
      policy(candidates, reader, compacting_segments);
      ASSERT_TRUE(candidates.empty());
    }
  }

  {
    irs::index_utils::CompactionTier options;
    // min number of segments per tier to merge at once
    options.min_segments = 1;
    // max number of segments per tier to merge at once
    options.max_segments = 2;
    options.max_segments_bytes = 250000;  // max size of the merge
    // smaller segments will be treated as equal to this value
    options.floor_segment_bytes = 50;
    auto policy = irs::index_utils::MakePolicy(options);

    irs::CompactingSegments compacting_segments;
    Segments meta;
    AddSegment(meta, "0", 100, 100, 10);
    AddSegment(meta, "1", 100, 100, 100);
    AddSegment(meta, "2", 100, 100, 500);
    AddSegment(meta, "3", 100, 100, 1000);
    AddSegment(meta, "4", 100, 100, 2000);
    AddSegment(meta, "5", 100, 100, 4000);
    AddSegment(meta, "6", 100, 100, 12000);
    AddSegment(meta, "7", 100, 100, 30000);
    AddSegment(meta, "8", 100, 100, 50000);
    AddSegment(meta, "9", 100, 100, 100000);
    IndexReaderMock reader{meta};

    const std::vector<std::vector<size_t>> expected_tiers{
      {0, 1}, {2, 3}, {4, 5}, {6, 7}};

    for (auto& expected_tier : expected_tiers) {
      irs::Compaction candidates;
      policy(candidates, reader, compacting_segments);
      AssertCandidates(reader, expected_tier, candidates);
      candidates.clear();
      policy(candidates, reader, compacting_segments);
      AssertCandidates(reader, expected_tier, candidates);
      // register candidates for compaction
      for (const auto* candidate : candidates) {
        compacting_segments.emplace(candidate->Id());
      }
    }

    // no more segments to compact
    {
      irs::Compaction candidates;
      policy(candidates, reader, compacting_segments);
      ASSERT_TRUE(candidates.empty());
    }
  }

  {
    irs::index_utils::CompactionTier options;
    // min number of segments per tier to merge at once
    options.min_segments = 3;
    // max number of segments per tier to merge at once
    options.max_segments = 10;
    options.max_segments_bytes = 250000;  // max size of the merge
    // smaller segments will be treated as equal to this value
    options.floor_segment_bytes = 50;
    auto policy = irs::index_utils::MakePolicy(options);

    irs::CompactingSegments compacting_segments;
    Segments meta;
    AddSegment(meta, "0", 100, 100, 10);
    AddSegment(meta, "1", 100, 100, 100);
    AddSegment(meta, "2", 100, 100, 500);
    AddSegment(meta, "3", 100, 100, 1000);
    AddSegment(meta, "4", 100, 100, 2000);
    AddSegment(meta, "5", 100, 100, 4000);
    AddSegment(meta, "6", 100, 100, 12000);
    AddSegment(meta, "7", 100, 100, 30000);
    AddSegment(meta, "8", 100, 100, 50000);
    AddSegment(meta, "9", 100, 100, 100000);
    IndexReaderMock reader{meta};

    const std::vector<std::vector<size_t>> expected_tiers{
      {2, 3, 4}, {6, 7, 8}
      // no more candidates since 10, 100, 4000, 100000 means exponensial grow
    };

    for (auto& expected_tier : expected_tiers) {
      irs::Compaction candidates;
      policy(candidates, reader, compacting_segments);
      AssertCandidates(reader, expected_tier, candidates);
      candidates.clear();
      policy(candidates, reader, compacting_segments);
      AssertCandidates(reader, expected_tier, candidates);
      // register candidates for compaction
      for (const auto* candidate : candidates) {
        compacting_segments.emplace(candidate->Id());
      }
    }

    // no more segments to compact
    {
      irs::Compaction candidates;
      policy(candidates, reader, compacting_segments);
      ASSERT_TRUE(candidates.empty());
    }
  }

  {
    irs::index_utils::CompactionTier options;
    // min number of segments per tier to merge at once
    options.min_segments = 1;
    // max number of segments per tier to merge at once
    options.max_segments = 10;
    options.max_segments_bytes = 250000;  // max size of the merge
    // smaller segments will be treated as equal to this value
    options.floor_segment_bytes = 50;
    auto policy = irs::index_utils::MakePolicy(options);

    irs::CompactingSegments compacting_segments;
    Segments meta;
    AddSegment(meta, "0", 100, 100, 10);
    AddSegment(meta, "1", 100, 100, 100);
    AddSegment(meta, "2", 100, 100, 500);
    AddSegment(meta, "3", 100, 100, 1000);
    AddSegment(meta, "4", 100, 100, 2000);
    AddSegment(meta, "5", 100, 100, 4000);
    AddSegment(meta, "6", 100, 100, 12000);
    AddSegment(meta, "7", 100, 100, 30000);
    AddSegment(meta, "8", 100, 100, 50000);
    AddSegment(meta, "9", 100, 100, 100000);
    AddSegment(meta, "10", 100, 100, 51);
    AddSegment(meta, "11", 100, 100, 151);
    AddSegment(meta, "12", 100, 100, 637);
    AddSegment(meta, "13", 100, 100, 351);
    AddSegment(meta, "14", 100, 100, 2351);
    AddSegment(meta, "15", 100, 100, 1351);
    AddSegment(meta, "16", 100, 100, 1351);
    AddSegment(meta, "17", 100, 100, 20);
    IndexReaderMock reader{meta};

    const std::vector<std::vector<size_t>> expected_tiers{
      {0, 10, 17}, {1, 11}, {2, 3, 12, 13, 15, 16}, {4, 14}, {5, 6}, {7, 8},
    };

    for (auto& expected_tier : expected_tiers) {
      irs::Compaction candidates;
      policy(candidates, reader, compacting_segments);
      AssertCandidates(reader, expected_tier, candidates);
      candidates.clear();
      policy(candidates, reader, compacting_segments);
      AssertCandidates(reader, expected_tier, candidates);
      // register candidates for compaction
      for (const auto* candidate : candidates) {
        compacting_segments.emplace(candidate->Id());
      }
    }

    // no more segments to compact
    {
      irs::Compaction candidates;
      policy(candidates, reader, compacting_segments);
      ASSERT_TRUE(candidates.empty());
    }
  }

  {
    irs::index_utils::CompactionTier options;
    // min number of segments per tier to merge at once
    options.min_segments = 1;
    // max number of segments per tier to merge at once
    options.max_segments = 10;
    options.max_segments_bytes = 250000;  // max size of the merge
    // smaller segments will be treated as equal to this value
    options.floor_segment_bytes = 1;
    options.min_score = 0;  // default min score
    auto policy = irs::index_utils::MakePolicy(options);

    irs::CompactingSegments compacting_segments;
    Segments meta;
    AddSegment(meta, "0", 100, 100, 1);
    AddSegment(meta, "1", 100, 100, 9886);
    IndexReaderMock reader{meta};

    const std::vector<std::vector<size_t>> expected_tiers{{0, 1}};

    for (auto& expected_tier : expected_tiers) {
      irs::Compaction candidates;
      policy(candidates, reader, compacting_segments);
      AssertCandidates(reader, expected_tier, candidates);
      candidates.clear();
      policy(candidates, reader, compacting_segments);
      AssertCandidates(reader, expected_tier, candidates);
      // register candidates for compaction
      for (const auto* candidate : candidates) {
        compacting_segments.emplace(candidate->Id());
      }
    }
    ASSERT_EQ(reader.size(), compacting_segments.size());

    // no segments to compact
    {
      irs::Compaction candidates;
      policy(candidates, reader, compacting_segments);
      ASSERT_TRUE(candidates.empty());
    }
  }

  {
    irs::index_utils::CompactionTier options;
    // min number of segments per tier to merge at once
    options.min_segments = 1;
    // max number of segments per tier to merge at once
    options.max_segments = 10;
    options.max_segments_bytes = 250000;  // max size of the merge
    // smaller segments will be treated as equal to this value
    options.floor_segment_bytes = 1;
    options.min_score = 0.001;  // filter out irrelevant merges
    auto policy = irs::index_utils::MakePolicy(options);

    irs::CompactingSegments compacting_segments;
    Segments meta;
    AddSegment(meta, "0", 100, 100, 1);
    AddSegment(meta, "1", 100, 100, 9886);
    IndexReaderMock reader{meta};

    // no segments to compact
    {
      irs::Compaction candidates;
      policy(candidates, reader, compacting_segments);
      ASSERT_TRUE(candidates.empty());
    }
  }

  {
    irs::index_utils::CompactionTier options;
    // min number of segments per tier to merge at once
    options.min_segments = 1;
    // max number of segments per tier to merge at once
    options.max_segments = 10;
    options.max_segments_bytes = 250000;  // max size of the merge
    // smaller segments will be treated as equal to this value
    options.floor_segment_bytes = 1;
    options.min_score = 0;  // default min score
    auto policy = irs::index_utils::MakePolicy(options);

    irs::CompactingSegments compacting_segments;
    Segments meta;
    AddSegment(meta, "0", 100, 100, 1);
    AddSegment(meta, "1", 100, 100, 9886);
    AddSegment(meta, "2", 100, 100, 2);
    IndexReaderMock reader{meta};

    const std::vector<std::vector<size_t>> expected_tiers{
      {0, 2},
    };

    for (auto& expected_tier : expected_tiers) {
      irs::Compaction candidates;
      policy(candidates, reader, compacting_segments);
      AssertCandidates(reader, expected_tier, candidates);
      candidates.clear();
      policy(candidates, reader, compacting_segments);
      AssertCandidates(reader, expected_tier, candidates);
      // register candidates for compaction
      for (const auto* candidate : candidates) {
        compacting_segments.emplace(candidate->Id());
      }
    }

    // no segments to compact
    {
      irs::Compaction candidates;
      policy(candidates, reader, compacting_segments);
      ASSERT_TRUE(candidates.empty());
    }
  }

  {
    irs::index_utils::CompactionTier options;
    // min number of segments per tier to merge at once
    options.min_segments = 1;
    // max number of segments per tier to merge at once
    options.max_segments = 10;
    options.max_segments_bytes = 250000;  // max size of the merge
    // smaller segments will be treated as equal to this value
    options.floor_segment_bytes = 1;
    options.min_score = 0.001;  // filter our irrelevant merges
    auto policy = irs::index_utils::MakePolicy(options);

    irs::CompactingSegments compacting_segments;
    Segments meta;
    AddSegment(meta, "0", 100, 100, 1);
    AddSegment(meta, "1", 100, 100, 9886);
    AddSegment(meta, "2", 100, 100, 2);
    IndexReaderMock reader{meta};

    const std::vector<std::vector<size_t>> expected_tiers{
      {0, 2},
    };

    for (auto& expected_tier : expected_tiers) {
      irs::Compaction candidates;
      policy(candidates, reader, compacting_segments);
      AssertCandidates(reader, expected_tier, candidates);
      candidates.clear();
      policy(candidates, reader, compacting_segments);
      AssertCandidates(reader, expected_tier, candidates);
      // register candidates for compaction
      for (const auto* candidate : candidates) {
        compacting_segments.emplace(candidate->Id());
      }
    }

    // no segments to compact
    {
      irs::Compaction candidates;
      policy(candidates, reader, compacting_segments);
      ASSERT_TRUE(candidates.empty());
    }
  }

  {
    irs::index_utils::CompactionTier options;
    // min number of segments per tier to merge at once
    options.min_segments = 1;
    // max number of segments per tier to merge at once
    options.max_segments = 10;
    // max size of the merge
    options.max_segments_bytes = std::numeric_limits<size_t>::max();
    // smaller segments will be treated as equal to this value
    options.floor_segment_bytes = 50;
    auto policy = irs::index_utils::MakePolicy(options);

    Segments meta;
    {
      constexpr size_t kSizes[] = {
        90,    100,  110,    95,     105,   150,    145,   155,   160,
        165,   1000, 900,    1100,   1150,  950,    10000, 10100, 9900,
        10250, 9800, 110000, 110100, 19900, 110250, 19800};

      for (auto begin = std::begin(kSizes), end = std::end(kSizes);
           begin != end; ++begin) {
        const auto i = std::distance(begin, end);
        AddSegment(meta, std::to_string(i), 100, 100, *begin);
      }
    }
    IndexReaderMock reader{meta};

    const std::vector<std::vector<size_t>> expected_tiers{
      {0, 1, 2, 3, 4, 5, 6, 7, 8, 9},
      {10, 11, 12, 13, 14},
      {15, 16, 17, 18, 19},
      {22, 24},
      {20, 21, 23},
    };

    irs::CompactingSegments compacting_segments;
    for (auto& expected_tier : expected_tiers) {
      irs::Compaction candidates;
      policy(candidates, reader, compacting_segments);
      AssertCandidates(reader, expected_tier, candidates);
      candidates.clear();
      policy(candidates, reader, compacting_segments);
      AssertCandidates(reader, expected_tier, candidates);
      // register candidates for compaction
      for (const auto* candidate : candidates) {
        compacting_segments.emplace(candidate->Id());
      }
    }
    ASSERT_EQ(reader.size(), compacting_segments.size());

    // no more segments to compact
    {
      irs::Compaction candidates;
      policy(candidates, reader, compacting_segments);
      ASSERT_TRUE(candidates.empty());
    }
  }

  // enusre policy honors removals
  {
    irs::index_utils::CompactionTier options;
    // min number of segments per tier to merge at once
    options.min_segments = 1;
    // max number of segments per tier to merge at once
    options.max_segments = 10;
    // max size of the merge
    options.max_segments_bytes = std::numeric_limits<size_t>::max();
    // smaller segments will be treated as equal to this value
    options.floor_segment_bytes = 50;
    auto policy = irs::index_utils::MakePolicy(options);

    Segments meta;
    {
      constexpr size_t kSizes[] = {
        90,    100,  110,    95,     105,   150,    145,   155,   160,
        165,   1000, 900,    1100,   1150,  950,    10000, 10100, 9900,
        10250, 9800, 110000, 110100, 19900, 110250, 19800,
      };

      for (auto begin = std::begin(kSizes), end = std::end(kSizes);
           begin != end; ++begin) {
        const auto i = std::distance(begin, end);
        AddSegment(meta, std::to_string(i), 100, 100, *begin);
      }

      meta[10] = tests::MakeSegment(meta[10].segment->Id(), 100, 1,
                                    meta[10].segment->Bytes());
    }
    IndexReaderMock reader{meta};

    const std::vector<std::vector<size_t>> expected_tiers{
      {0, 10},          {1, 2, 3, 4, 5, 6, 7, 8, 9},
      {11, 12, 13, 14}, {15, 16, 17, 18, 19},
      {22, 24},         {20, 21, 23},
    };

    irs::CompactingSegments compacting_segments;
    for (auto& expected_tier : expected_tiers) {
      irs::Compaction candidates;
      policy(candidates, reader, compacting_segments);
      AssertCandidates(reader, expected_tier, candidates);
      candidates.clear();
      policy(candidates, reader, compacting_segments);
      AssertCandidates(reader, expected_tier, candidates);
      // register candidates for compaction
      for (const auto* candidate : candidates) {
        compacting_segments.emplace(candidate->Id());
      }
    }
    ASSERT_EQ(reader.size(), compacting_segments.size());

    // no more segments to compact
    {
      irs::Compaction candidates;
      policy(candidates, reader, compacting_segments);
      ASSERT_TRUE(candidates.empty());
    }
  }

  {
    irs::index_utils::CompactionTier options;
    // min number of segments per tier to merge at once
    options.min_segments = 1;
    // max number of segments per tier to merge at once
    options.max_segments = 10;
    // max size of the merge
    options.max_segments_bytes = std::numeric_limits<size_t>::max();
    // smaller segments will be treated as equal to this value
    options.floor_segment_bytes = 50;
    auto policy = irs::index_utils::MakePolicy(options);

    Segments meta;
    {
      constexpr size_t kSizes[] = {
        90,    100,  110,    95,     105,   150,    145,   155,   160,
        165,   1000, 900,    1100,   1150,  950,    10000, 10100, 9900,
        10250, 9800, 110000, 110100, 19900, 110250, 19800,
      };

      for (auto begin = std::begin(kSizes), end = std::end(kSizes);
           begin != end; ++begin) {
        const auto i = std::distance(begin, end);
        AddSegment(meta, std::to_string(i), 100, 100, *begin);
      }

      meta[10] = tests::MakeSegment(meta[10].segment->Id(), 100, 1,
                                    meta[10].segment->Bytes());
    }
    IndexReaderMock reader{meta};

    const std::vector<std::vector<size_t>> expected_tiers{
      {0, 10},          {1, 2, 3, 4, 5, 6, 7, 8, 9},
      {11, 12, 13, 14}, {15, 16, 17, 18, 19},
      {22, 24},         {20, 21, 23},
    };

    irs::CompactingSegments compacting_segments;
    for (auto& expected_tier : expected_tiers) {
      irs::Compaction candidates;
      policy(candidates, reader, compacting_segments);
      AssertCandidates(reader, expected_tier, candidates);
      candidates.clear();
      policy(candidates, reader, compacting_segments);
      AssertCandidates(reader, expected_tier, candidates);
      // register candidates for compaction
      for (const auto* candidate : candidates) {
        compacting_segments.emplace(candidate->Id());
      }
    }
    ASSERT_EQ(reader.size(), compacting_segments.size());

    // no more segments to compact
    {
      irs::Compaction candidates;
      policy(candidates, reader, compacting_segments);
      ASSERT_TRUE(candidates.empty());
    }
  }
}
