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
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include "iresearch/index/iterators.hpp"
#include "iresearch/search/detail/search_range.hpp"
#include "iresearch/search/filters/filter.hpp"
#include "iresearch/utils/string.hpp"
#include "iresearch/utils/tracked.hpp"

namespace irs {

class ByRange;
struct FilterVisitor;

struct ByRangeFilterOptions {
  using range_type = SearchRange<TrackedBstring>;

  explicit ByRangeFilterOptions(TrackedAllocator<> alloc) : range{alloc} {}

  range_type range;

  bool operator==(const ByRangeFilterOptions& rhs) const noexcept {
    return range == rhs.range;
  }
};

struct ByRangeOptions : ByRangeFilterOptions {
  using FilterType = ByRange;
  using filter_options = ByRangeFilterOptions;

  explicit ByRangeOptions(TrackedAllocator<> alloc)
    : ByRangeFilterOptions{alloc} {}

  ScoreMergeType merge{ScoreMergeType::Max};

  bool operator==(const ByRangeOptions& rhs) const noexcept {
    return filter_options::operator==(rhs) && merge == rhs.merge;
  }
};

struct RangeMinAcceptor {
  const ByRangeFilterOptions::range_type* range;

  bool operator()(bytes_view term) const noexcept {
    switch (range->min_type) {
      case BoundType::Unbounded:
        return true;
      case BoundType::Inclusive:
        return term >= range->min;
      case BoundType::Exclusive:
        return term > range->min;
    }
    return false;
  }
};

struct RangeMaxAcceptor {
  const ByRangeFilterOptions::range_type* range;

  bool operator()(bytes_view term) const noexcept {
    switch (range->max_type) {
      case BoundType::Unbounded:
        return true;
      case BoundType::Inclusive:
        return term <= range->max;
      case BoundType::Exclusive:
        return term < range->max;
    }
    return false;
  }
};

struct RangeAcceptor {
  RangeMinAcceptor min;
  RangeMaxAcceptor max;

  bool operator()(bytes_view term) const noexcept {
    return min(term) && max(term);
  }
};

class ByRange : public FilterWithField<ByRangeOptions> {
 public:
  explicit ByRange(TrackedAllocator<> alloc) noexcept : FilterWithField{alloc} {
    SetScorer(&DefaultConstScore());
  }

  static void visit(const SegmentView& segment, const TermReader& reader,
                    const ByRangeOptions& options, FilterVisitor& visitor,
                    ArenaAllocator& arena);

  QueryBuilder::ptr PrepareSegment(const SegmentView& segment,
                                   const PrepareContext& ctx) const final;
  static QueryBuilder::ptr PrepareSegment(const SegmentView& segment,
                                          const PrepareContext& ctx,
                                          const TermReader* reader,
                                          const options_type& options);

  PrepareCollector::ptr MakeCollectorImpl(const Scorer* scorer,
                                          StatsArena& stats,
                                          uint32_t threads) const final;

  TermPredicate::ptr CompileTermPredicate() const final;

  TermIterator::ptr CompileTermIterator(const TermReader& reader,
                                        ArenaAllocator& arena) const final;
};

}  // namespace irs
