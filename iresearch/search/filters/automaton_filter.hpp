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

#pragma once

#include <memory>
#include <utility>

#include "iresearch/index/iterators.hpp"
#include "iresearch/search/detail/term_acceptor.hpp"
#include "iresearch/search/filters/filter.hpp"
#include "iresearch/utils/string.hpp"
#include "iresearch/utils/tracked.hpp"

namespace irs {

class AutomatonFilter;
struct FilterVisitor;

struct AutomatonOptions {
  using FilterType = AutomatonFilter;

  TrackedBstring pattern;
  TermAcceptorSource::ptr source;
  PatternKind kind{PatternKind::RegexpPerl};
  ScoreMergeType merge{ScoreMergeType::Max};

  explicit AutomatonOptions(TrackedAllocator<> alloc)
    : pattern{TrackedAllocator<byte_type>{alloc}} {}
  AutomatonOptions(TrackedAllocator<> alloc, bytes_view pattern,
                   PatternKind kind);
  AutomatonOptions(TrackedAllocator<> alloc, bytes_view pattern,
                   TermAcceptorSource::ptr source);

  bool operator==(const AutomatonOptions& rhs) const noexcept {
    return pattern == rhs.pattern && kind == rhs.kind && merge == rhs.merge;
  }
};

class AutomatonFilter final : public FilterWithField<AutomatonOptions> {
 public:
  explicit AutomatonFilter(TrackedAllocator<> alloc) noexcept
    : FilterWithField{alloc} {
    SetScorer(&DefaultConstScore());
  }

  static field_visitor visitor(TermAcceptorSource::ptr source,
                               ArenaAllocator& arena);

  QueryBuilder::ptr PrepareSegment(const SegmentView& segment,
                                   const PrepareContext& ctx) const final;

  PrepareCollector::ptr MakeCollectorImpl(const Scorer* scorer,
                                          StatsArena& stats,
                                          uint32_t threads) const final;

  TermPredicate::ptr CompileTermPredicate() const final;

  TermIterator::ptr CompileTermIterator(const TermReader& reader,
                                        ArenaAllocator& arena) const final;
};

}  // namespace irs
