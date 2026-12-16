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

#include "prefix_filter.hpp"

#include <absl/algorithm/container.h>

#include <iterator>
#include <optional>
#include <span>
#include <vector>

#include "iresearch/analysis/token_attributes.hpp"
#include "iresearch/index/iterators.hpp"
#include "iresearch/index/segment_view.hpp"
#include "iresearch/search/detail/multiterm_collector.hpp"
#include "iresearch/search/detail/term_iterator.hpp"
#include "iresearch/search/filters/all_filter.hpp"
#include "iresearch/search/filters/filter_visitor.hpp"
#include "iresearch/search/queries/multiterm_query.hpp"
#include "iresearch/utils/shared.hpp"

namespace irs {
namespace {

class ByPrefixIterator : public SeekFirstTermIterator<ByPrefixIterator> {
 public:
  ByPrefixIterator(ArenaAllocator& arena, const TermReader& reader,
                   bytes_view prefix)
    : SeekFirstTermIterator{reader.IteratorUntil(
        UpperBoundOf(prefix, arena.Account()), arena)},
      _prefix{prefix} {}

  bool Start() { return SeekResult::End != _impl->seek_ge(_prefix); }

  bool next() final {
    return Step() && PrefixAcceptor{_prefix}(_impl->value());
  }

 private:
  bytes_view _prefix;
};

class ByPrefixesIterator : public SeekFirstTermIterator<ByPrefixesIterator> {
 public:
  ByPrefixesIterator(ArenaAllocator& arena, const TermReader& reader,
                     std::span<const duckdb::string_t> prefixes)
    : SeekFirstTermIterator{reader.iterator(arena)}, _prefixes{prefixes} {}

  bool Start() {
    return !_prefixes.empty() &&
           SeekResult::End != _impl->seek_ge(_prefixes.front().AsBytesView());
  }

  bool next() final {
    if (!Step()) {
      return false;
    }
    while (true) {
      const auto term = _impl->value();
      const bytes_view prefix = _prefixes[_current].AsBytesView();
      if (term.starts_with(prefix)) {
        return true;
      }
      if (term < prefix) {
        if (SeekResult::End == _impl->seek_ge(prefix)) {
          return false;
        }
      } else if (++_current == _prefixes.size()) {
        return false;
      }
    }
  }

 private:
  std::span<const duckdb::string_t> _prefixes;
  size_t _current{0};
};

struct PrefixesAcceptor {
  std::span<const duckdb::string_t> prefixes;

  bool operator()(bytes_view term) const noexcept {
    const auto it = absl::c_upper_bound(
      prefixes, term, [](bytes_view lhs, const duckdb::string_t& rhs) {
        return lhs < rhs.AsBytesView();
      });
    return it != prefixes.begin() &&
           term.starts_with(std::prev(it)->AsBytesView());
  }
};

}  // namespace

void ByPrefixesFilterOptions::SetPrefixes(containers::TrackedStrings prefixes) {
  prefixes.Sort();
  std::optional<duckdb::string_t> last;
  prefixes.EraseIf([&](const duckdb::string_t& prefix) {
    if (last && prefix.AsView().starts_with(last->AsView())) {
      return true;
    }
    last = prefix;
    return false;
  });
  _prefixes = std::move(prefixes);
}

QueryBuilder::ptr ByPrefix::PrepareSegment(const SegmentView& segment,
                                           const PrepareContext& ctx) const {
  auto sub_ctx = ctx;
  sub_ctx.boost *= GetBoost();
  return PrepareSegment(segment, sub_ctx, segment.Field(field_id(), dict()),
                        options().term, options().merge);
}

QueryBuilder::ptr ByPrefix::PrepareSegment(const SegmentView& segment,
                                           const PrepareContext& ctx,
                                           const TermReader* reader,
                                           bytes_view prefix,
                                           ScoreMergeType merge) {
  if (!reader) {
    return QueryBuilder::Empty(ctx.memory);
  }
  auto query = MakeArenaUnique<MultiTermQuery>(ctx.memory, ctx.memory, segment,
                                               ctx.boost, merge);
  MultiTermVisitor mtv{ctx, query->State(), *reader};
  auto local = ArenaAllocator{ctx.memory.Account()};
  ByPrefixIterator terms{local, *reader, prefix};
  if (!terms.next()) {
    return QueryBuilder::Empty(ctx.memory);
  }
  VisitTerms(terms, mtv);
  return MultiTermQuery::Finish(std::move(query), ctx);
}

PrepareCollector::ptr ByPrefix::MakeCollectorImpl(const Scorer* scorer,
                                                  StatsArena& stats,
                                                  uint32_t threads) const {
  return MakeMultiTermCollector(scorer, stats, threads);
}

void ByPrefix::visit(const SegmentView& segment, const TermReader& reader,
                     const ByPrefixOptions& options, FilterVisitor& visitor,
                     ArenaAllocator& arena) {
  ByPrefixIterator terms{arena, reader, options.term};
  if (!terms.next()) {
    return;
  }
  visitor.Prepare(segment, reader, terms.GetImpl());
  VisitTerms(terms, visitor);
}

TermPredicate::ptr ByPrefix::CompileTermPredicate() const {
  return MakeTermPredicate(get_allocator(), PrefixAcceptor{options().term});
}

TermIterator::ptr ByPrefix::CompileTermIterator(const TermReader& reader,
                                                ArenaAllocator& arena) const {
  return MakeArenaUnique<ByPrefixIterator>(arena, arena, reader,
                                           options().term);
}

QueryBuilder::ptr ByPrefixes::PrepareSegment(const SegmentView& segment,
                                             const PrepareContext& ctx) const {
  const auto* reader = segment.Field(field_id(), dict());
  if (!reader) {
    return QueryBuilder::Empty(ctx.memory);
  }
  auto sub_ctx = ctx;
  sub_ctx.boost *= GetBoost();
  auto query = MakeArenaUnique<MultiTermQuery>(
    ctx.memory, ctx.memory, segment, sub_ctx.boost, ScoreMergeType::Max);
  MultiTermVisitor mtv{sub_ctx, query->State(), *reader};
  auto local = ArenaAllocator{ctx.memory.Account()};
  ByPrefixesIterator terms{local, *reader, options().Prefixes()};
  if (!terms.next()) {
    return QueryBuilder::Empty(ctx.memory);
  }
  VisitTerms(terms, mtv);
  return MultiTermQuery::Finish(std::move(query), sub_ctx);
}

PrepareCollector::ptr ByPrefixes::MakeCollectorImpl(const Scorer* scorer,
                                                    StatsArena& stats,
                                                    uint32_t threads) const {
  return MakeMultiTermCollector(scorer, stats, threads);
}

TermPredicate::ptr ByPrefixes::CompileTermPredicate() const {
  return MakeTermPredicate(get_allocator(),
                           PrefixesAcceptor{options().Prefixes()});
}

TermIterator::ptr ByPrefixes::CompileTermIterator(const TermReader& reader,
                                                  ArenaAllocator& arena) const {
  return MakeArenaUnique<ByPrefixesIterator>(arena, arena, reader,
                                             options().Prefixes());
}

}  // namespace irs
