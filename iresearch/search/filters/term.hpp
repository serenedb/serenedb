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
#include "iresearch/search/filters/filter.hpp"
#include "iresearch/utils/string/string.hpp"

namespace irs {

class ByTerm;

struct ByTermOptions {
  using FilterType = ByTerm;

  bstring term;

  bool operator==(const ByTermOptions& rhs) const noexcept = default;
};

struct TermAcceptor {
  bytes_view term;

  bool operator()(bytes_view value) const noexcept { return value == term; }
};

class ByTerm : public FilterWithField<ByTermOptions> {
 public:
  QueryBuilder::ptr PrepareSegment(const SegmentView& segment,
                                   const PrepareContext& ctx) const final {
    auto sub_ctx = ctx;
    sub_ctx.boost *= GetBoost();
    return PrepareSegment(segment, sub_ctx, segment.Field(field_id(), dict()),
                          options().term);
  }
  static QueryBuilder::ptr PrepareSegment(const SegmentView& segment,
                                          const PrepareContext& ctx,
                                          const TermReader* reader,
                                          const bytes_view term);

  bool Prefetch(const SegmentView& segment) const final;

  PrepareCollector::ptr MakeCollectorImpl(const Scorer* scorer,
                                          StatsArena& stats,
                                          uint32_t threads) const final {
    return std::make_unique<ByTermsCollector>(scorer, 1, stats, threads);
  }

  void ExplainStats(const PrepareCollector* collector,
                    explain::StatsIndex& out) const final;

  TermPredicate::ptr CompileTermPredicate() const final;

  TermIterator::ptr CompileTermIterator(const TermReader& reader) const final {
    return std::make_unique<ByTermIterator>(reader, options().term);
  }
};

}  // namespace irs
