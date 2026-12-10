////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2020 ArangoDB GmbH, Cologne, Germany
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
/// @author Andrei Lobov
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include "iresearch/search/filters/filter.hpp"
#include "iresearch/utils/containers/tracked_strings.hpp"
#include "iresearch/utils/string.hpp"
#include "iresearch/utils/tracked.hpp"

namespace irs {

class ByNGramSimilarity;

size_t MinMatchCount(size_t terms_count, float threshold) noexcept;

struct ByNGramSimilarityOptions {
  using FilterType = ByNGramSimilarity;

  explicit ByNGramSimilarityOptions(TrackedAllocator<> alloc) : ngrams{alloc} {}

  containers::TrackedStrings ngrams;
  float threshold{1.F};

  bool operator==(const ByNGramSimilarityOptions& rhs) const noexcept {
    return ngrams == rhs.ngrams && threshold == rhs.threshold;
  }
};

class ByNGramSimilarity : public FilterWithField<ByNGramSimilarityOptions> {
 public:
  using FilterWithField::FilterWithField;

  static QueryBuilder::ptr PrepareSegment(
    const SegmentView& segment, const PrepareContext& ctx,
    irs::field_id field_name, DictRef dict,
    const containers::TrackedStrings& ngrams, float threshold, score_t boost);

  QueryBuilder::ptr PrepareSegment(const SegmentView& segment,
                                   const PrepareContext& ctx) const final {
    return PrepareSegment(segment, ctx, field_id(), dict(), options().ngrams,
                          options().threshold, GetBoost());
  }

  PrepareCollector::ptr MakeCollectorImpl(const Scorer* scorer,
                                          StatsArena& stats,
                                          uint32_t threads) const final;

  void ExplainStats(const PrepareCollector* collector,
                    explain::StatsIndex& out) const final;
};

}  // namespace irs
