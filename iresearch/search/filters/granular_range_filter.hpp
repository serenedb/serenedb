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

#include "iresearch/search/detail/search_range.hpp"
#include "iresearch/search/filters/filter.hpp"
#include "iresearch/utils/numeric_utils.hpp"
#include "iresearch/utils/string.hpp"
#include "iresearch/utils/tracked.hpp"

namespace irs {

class ByGranularRange;
struct FilterVisitor;

struct ByGranularRangeOptions {
  using FilterType = ByGranularRange;

  using range_type = SearchRange<TrackedBstring>;

  explicit ByGranularRangeOptions(TrackedAllocator<> alloc) : range{alloc} {}

  range_type range;

  bool operator==(const ByGranularRangeOptions& rhs) const noexcept = default;
};

template<typename T>
void SetGranularNumericTerm(TrackedBstring& boundary, T value) {
  byte_type buf[numeric_utils::kNumericTermMaxSize];
  boundary.assign(numeric_utils::EncodeNumericTerm(buf, value));
}

class ByGranularRange : public FilterWithField<ByGranularRangeOptions> {
 public:
  explicit ByGranularRange(TrackedAllocator<> alloc) noexcept
    : FilterWithField{alloc} {
    SetScorer(&DefaultConstScore());
    *mutable_dict() = NumericLayout::kNumbers;
  }

  QueryBuilder::ptr PrepareSegment(const SegmentView& segment,
                                   const PrepareContext& ctx) const final;
  static QueryBuilder::ptr PrepareSegment(const SegmentView& segment,
                                          const PrepareContext& ctx,
                                          const TermReader* reader,
                                          const options_type& options);

  PrepareCollector::ptr MakeCollectorImpl(const Scorer* scorer,
                                          StatsArena& stats,
                                          uint32_t threads) const final;
};

}  // namespace irs
