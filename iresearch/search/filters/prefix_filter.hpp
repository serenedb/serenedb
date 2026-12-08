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

#include <duckdb/common/types/string_type.hpp>
#include <span>

#include "iresearch/index/iterators.hpp"
#include "iresearch/search/filters/filter.hpp"
#include "iresearch/utils/containers/tracked_strings.hpp"
#include "iresearch/utils/string.hpp"
#include "iresearch/utils/tracked.hpp"

namespace irs {

class ByPrefix;
struct FilterVisitor;

struct ByPrefixFilterOptions {
  explicit ByPrefixFilterOptions(TrackedAllocator<> alloc)
    : term{TrackedAllocator<byte_type>{alloc}} {}

  TrackedBstring term;

  bool operator==(const ByPrefixFilterOptions& rhs) const noexcept {
    return term == rhs.term;
  }
};

struct ByPrefixOptions : ByPrefixFilterOptions {
  using FilterType = ByPrefix;
  using filter_options = ByPrefixFilterOptions;

  explicit ByPrefixOptions(TrackedAllocator<> alloc)
    : ByPrefixFilterOptions{alloc} {}

  ScoreMergeType merge{ScoreMergeType::Max};

  bool operator==(const ByPrefixOptions& rhs) const noexcept {
    return filter_options::operator==(rhs) && merge == rhs.merge;
  }
};

struct PrefixAcceptor {
  bytes_view prefix;

  bool operator()(bytes_view term) const noexcept {
    return term.starts_with(prefix);
  }
};

class ByPrefix : public FilterWithField<ByPrefixOptions> {
 public:
  explicit ByPrefix(TrackedAllocator<> alloc) noexcept
    : FilterWithField{alloc} {
    SetScorer(&DefaultConstScore());
  }

  static void visit(const SegmentView& segment, const TermReader& reader,
                    const ByPrefixOptions& options, FilterVisitor& visitor,
                    ArenaAllocator& arena);

  QueryBuilder::ptr PrepareSegment(const SegmentView& segment,
                                   const PrepareContext& ctx) const final;
  static QueryBuilder::ptr PrepareSegment(const SegmentView& segment,
                                          const PrepareContext& ctx,
                                          const TermReader* reader,
                                          const ByPrefixOptions& options) {
    return PrepareSegment(segment, ctx, reader, options.term, options.merge);
  }
  static QueryBuilder::ptr PrepareSegment(const SegmentView& segment,
                                          const PrepareContext& ctx,
                                          const TermReader* reader,
                                          bytes_view prefix,
                                          ScoreMergeType merge);

  PrepareCollector::ptr MakeCollectorImpl(const Scorer* scorer,
                                          StatsArena& stats,
                                          uint32_t threads) const final;

  TermPredicate::ptr CompileTermPredicate() const final;

  TermIterator::ptr CompileTermIterator(const TermReader& reader,
                                        ArenaAllocator& arena) const final;
};

class ByPrefixes;

class ByPrefixesFilterOptions {
 public:
  explicit ByPrefixesFilterOptions(TrackedAllocator<> alloc)
    : _prefixes{alloc} {}

  void SetPrefixes(containers::TrackedStrings prefixes);

  std::span<const duckdb::string_t> Prefixes() const noexcept {
    return {_prefixes.begin(), _prefixes.end()};
  }

  bool operator==(const ByPrefixesFilterOptions&) const = default;

 private:
  containers::TrackedStrings _prefixes;
};

struct ByPrefixesOptions : ByPrefixesFilterOptions {
  using FilterType = ByPrefixes;
  using filter_options = ByPrefixesFilterOptions;

  explicit ByPrefixesOptions(TrackedAllocator<> alloc)
    : ByPrefixesFilterOptions{alloc} {}

  bool operator==(const ByPrefixesOptions&) const = default;
};

class ByPrefixes : public FilterWithField<ByPrefixesOptions> {
 public:
  explicit ByPrefixes(TrackedAllocator<> alloc) noexcept
    : FilterWithField{alloc} {
    SetScorer(&DefaultConstScore());
  }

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
