////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2016 by EMC Corporation, All Rights Reserved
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
/// Copyright holder is EMC Corporation
///
/// @author Andrey Abramov
/// @author Vasiliy Nabatchikov
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <functional>
#include <span>
#include <vector>

#include "iresearch/index/segment_view.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"

namespace irs {

using Compaction = std::vector<const SegmentView*>;
using CompactingSegments = containers::FlatHashSet<uint64_t>;
using CompactionPolicy =
  std::function<void(Compaction& candidates, std::span<const SegmentView> index,
                     const CompactingSegments& compacting)>;

}  // namespace irs
namespace irs::index_utils {

// merge segment if:
//   {threshold} > segment_bytes / (all_segment_bytes / #segments)
struct CompactionBytes {
  float threshold = 0;
};

CompactionPolicy MakePolicy(const CompactionBytes& options);

// merge segment if:
//   {threshold} >= (segment_bytes + sum_of_merge_candidate_segment_bytes) /
//   all_segment_bytes
struct CompactionBytesAccum {
  float threshold = 0;
};

CompactionPolicy MakePolicy(const CompactionBytesAccum& options);

// merge first {threshold} segments
struct CompactionCount {
  size_t threshold = std::numeric_limits<size_t>::max();
};

CompactionPolicy MakePolicy(const CompactionCount& options);

// merge segment if:
//   {threshold} >= segment_docs{valid} / (all_segment_docs{valid} / #segments)
struct CompactionDocsLive {
  float threshold = 0;
};

CompactionPolicy MakePolicy(const CompactionDocsLive& options);

// merge segment if:
//   {threshold} > #segment_docs{valid} / (#segment_docs{valid} +
//   #segment_docs{removed})
struct CompactionDocsFill {
  float threshold = 0;
};

CompactionPolicy MakePolicy(const CompactionDocsFill& options);

struct CompactionTier {
  // minimum allowed number of segments to compact at once
  size_t min_segments = 1;
  // maximum allowed number of segments to compact at once
  size_t max_segments = 10;
  // maxinum allowed size of all compacted segments
  size_t max_segments_bytes = size_t(5) * (1 << 30);
  // treat all smaller segments as equal for compaction selection
  size_t floor_segment_bytes = size_t(2) * (1 << 20);
  // filter out candidates with score less than min_score
  double min_score = 0.;
  double min_singleton_removals = 0.;
  double min_singleton_deletes = 1.;
  double max_largest_share = 1.;
  double large_segment_share = 0.5;
  bool neighbours = false;
};

CompactionPolicy MakePolicy(const CompactionTier& options);

}  // namespace irs::index_utils
