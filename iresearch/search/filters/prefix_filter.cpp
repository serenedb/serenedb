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
#include <memory>
#include <span>
#include <vector>

#include "iresearch/analysis/token_attributes.hpp"
#include "iresearch/index/iterators.hpp"
#include "iresearch/index/segment_view.hpp"
#include "iresearch/search/detail/multiterm_collector.hpp"
#include "iresearch/search/detail/term_budget.hpp"
#include "iresearch/search/detail/term_iterator.hpp"
#include "iresearch/search/filters/all_filter.hpp"
#include "iresearch/search/filters/filter_visitor.hpp"
#include "iresearch/search/queries/multiterm_query.hpp"
#include "iresearch/utils/shared.hpp"

namespace irs {
namespace {

class ByPrefixIterator : public SeekFirstTermIterator<ByPrefixIterator> {
 public:
  ByPrefixIterator(const TermReader& reader, bytes_view prefix)
    : SeekFirstTermIterator{reader.IteratorUntil(UpperBoundOf(prefix))},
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
  ByPrefixesIterator(const TermReader& reader,
                     std::span<const bstring> prefixes)
    : SeekFirstTermIterator{reader.iterator()}, _prefixes{prefixes} {}

  bool Start() {
    return !_prefixes.empty() &&
           SeekResult::End != _impl->seek_ge(_prefixes.front());
  }

  bool next() final {
    if (!Step()) {
      return false;
    }
    while (true) {
      const auto term = _impl->value();
      const bytes_view prefix = _prefixes[_current];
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
  std::span<const bstring> _prefixes;
  size_t _current{0};
};

struct PrefixesAcceptor {
  std::span<const bstring> prefixes;

  bool operator()(bytes_view term) const noexcept {
    const auto it = absl::c_upper_bound(
      prefixes, term, [](bytes_view lhs, bytes_view rhs) { return lhs < rhs; });
    return it != prefixes.begin() && term.starts_with(*std::prev(it));
  }
};

}  // namespace

void ByPrefixesFilterOptions::SetPrefixes(std::vector<bstring> prefixes) {
  absl::c_sort(prefixes);
  size_t kept = 0;
  for (size_t i = 0; i < prefixes.size(); ++i) {
    if (kept != 0 && bytes_view{prefixes[i]}.starts_with(prefixes[kept - 1])) {
      continue;
    }
    if (kept != i) {
      prefixes[kept] = std::move(prefixes[i]);
    }
    ++kept;
  }
  prefixes.resize(kept);
  _prefixes = std::move(prefixes);
}

QueryBuilder::ptr ByPrefix::PrepareSegment(const SegmentView& segment,
                                           const PrepareContext& ctx) const {
  auto sub_ctx = ctx;
  sub_ctx.boost *= GetBoost();
  return PrepareField(segment, sub_ctx, [&](const TermReader* reader) {
    return PrepareSegment(segment, sub_ctx, reader, options());
  });
}

QueryBuilder::ptr ByPrefix::PrepareSegment(const SegmentView& segment,
                                           const PrepareContext& ctx,
                                           const TermReader* reader,
                                           const ByPrefixOptions& options) {
  if (!reader) {
    return QueryBuilder::Empty();
  }
  auto query =
    std::make_unique<MultiTermQuery>(segment, ctx.boost, options.merge);
  MultiTermVisitor mtv{ctx, query->State(), *reader};
  ByPrefixIterator terms{*reader, options.term};
  if (!terms.next()) {
    return QueryBuilder::Empty();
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
                     const ByPrefixOptions& options, FilterVisitor& visitor) {
  ByPrefixIterator terms{reader, options.term};
  if (!terms.next()) {
    return;
  }
  visitor.Prepare(segment, reader, terms.GetImpl());
  VisitTerms(terms, visitor);
}

TermPredicate::ptr ByPrefix::CompileTermPredicate() const {
  return MakeTermPredicate(PrefixAcceptor{options().term});
}

TermIterator::ptr ByPrefix::CompileTermIterator(
  const TermReader& reader) const {
  return std::make_unique<ByPrefixIterator>(reader, options().term);
}

uint64_t ByPrefix::TermsToRead(const TermReader& reader) const {
  return reader.CountTerms(options().term, UpperBoundOf(options().term));
}

void ByPrefix::AccountTerms(const SegmentView& segment,
                            TermBudget& budget) const {
  if (const auto* reader = Reader(segment)) {
    budget.Read(*reader, options().term, UpperBoundOf(options().term), nullptr);
  }
}

QueryBuilder::ptr ByPrefixes::PrepareSegment(const SegmentView& segment,
                                             const PrepareContext& ctx) const {
  auto sub_ctx = ctx;
  sub_ctx.boost *= GetBoost();
  return PrepareField(
    segment, sub_ctx, [&](const TermReader* reader) -> QueryBuilder::ptr {
      if (!reader) {
        return QueryBuilder::Empty();
      }
      auto query = std::make_unique<MultiTermQuery>(segment, sub_ctx.boost,
                                                    ScoreMergeType::Max);
      MultiTermVisitor mtv{sub_ctx, query->State(), *reader};
      ByPrefixesIterator terms{*reader, options().Prefixes()};
      if (!terms.next()) {
        return QueryBuilder::Empty();
      }
      VisitTerms(terms, mtv);
      return MultiTermQuery::Finish(std::move(query), sub_ctx);
    });
}

PrepareCollector::ptr ByPrefixes::MakeCollectorImpl(const Scorer* scorer,
                                                    StatsArena& stats,
                                                    uint32_t threads) const {
  return MakeMultiTermCollector(scorer, stats, threads);
}

TermPredicate::ptr ByPrefixes::CompileTermPredicate() const {
  return MakeTermPredicate(PrefixesAcceptor{options().Prefixes()});
}

TermIterator::ptr ByPrefixes::CompileTermIterator(
  const TermReader& reader) const {
  return std::make_unique<ByPrefixesIterator>(reader, options().Prefixes());
}

}  // namespace irs
