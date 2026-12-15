////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2019 ArangoDB GmbH, Cologne, Germany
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
////////////////////////////////////////////////////////////////////////////////

#include "levenshtein_filter.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <array>
#include <cstring>
#include <memory>
#include <optional>
#include <span>
#include <type_traits>
#include <vector>

#include "iresearch/index/segment_view.hpp"
#include "iresearch/search/detail/all_terms_visitor.hpp"
#include "iresearch/search/detail/multiterm_collector.hpp"
#include "iresearch/search/detail/term_iterator.hpp"
#include "iresearch/search/detail/top_terms_selector.hpp"
#include "iresearch/search/filters/automaton_filter.hpp"
#include "iresearch/search/filters/field_target.hpp"
#include "iresearch/search/filters/filter_visitor.hpp"
#include "iresearch/search/filters/term_filter.hpp"
#include "iresearch/search/queries/multiterm_query.hpp"
#include "iresearch/utils/dispatch.hpp"
#include "iresearch/utils/down_cast.hpp"
#include "iresearch/utils/levenshtein_default_pdp.hpp"
#include "iresearch/utils/levenshtein_utils.hpp"
#include "iresearch/utils/noncopyable.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"
#include "iresearch/utils/shared.hpp"
#include "iresearch/utils/std.hpp"
#include "iresearch/utils/utf8_utils.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace irs {
namespace {

IRS_FORCE_INLINE score_t Similarity(uint32_t distance, uint32_t size) noexcept {
  static_assert(sizeof(score_t) == sizeof(uint32_t));

  return 1.f - static_cast<score_t>(distance) /
                 static_cast<score_t>(std::max(size, uint32_t{1}));
}

struct AggregatedStatsVisitor : util::Noncopyable {
  AggregatedStatsVisitor(MultiTermState& state,
                         BlendedTermsCollector* collector, uint32_t thread,
                         const byte_type* stats) noexcept
    : state{state}, collector{collector}, thread{thread}, stats{stats} {}

  void operator()(const SegmentView&, const TermReader& field, uint32_t) const {
    state.Prepare(&field);
  }

  void operator()(const PostingMeta& cookie) const {
    if (collector) {
      collector->Collect(thread, term, cookie);
    }
    state.Push(cookie, boost, stats);
  }

  MultiTermState& state;
  BlendedTermsCollector* collector;
  uint32_t thread;
  const byte_type* stats;
  bytes_view term;
  score_t boost{kNoBoost};
};

class LevenshteinIterator : public WrappedTermIterator {
 public:
  LevenshteinIterator(ArenaAllocator& arena, const TermReader& reader,
                      const LevenshteinAutomatonOptions& options)
    : LevenshteinIterator{[&] -> SeekTermIterator::ptr {
                            SDB_ENSURE(options.source,
                                       "filter has no acceptor");
                            return options.source->Iterator(reader, arena);
                          }(),
                          options} {}

  LevenshteinIterator(SeekTermIterator::ptr impl,
                      const LevenshteinAutomatonOptions& options)
    : WrappedTermIterator{std::move(impl)},
      _payload{irs::get<PayAttr>(*_impl)},
      _no_distance{options.no_distance},
      _bytes{options.bytes},
      _target_size{options.utf8_target_size} {
    if (_payload && _payload->value.empty()) {
      _payload = nullptr;
    }
  }

  score_t Boost() const noexcept { return _boost.value; }

  bool next() final {
    if (!_impl->next()) {
      return false;
    }
    Score();
    return true;
  }

  bool SeekGe(bytes_view target) {
    if (_impl->seek_ge(target) == SeekResult::End) {
      return false;
    }
    Score();
    return true;
  }

  Attribute* GetMutable(TypeInfo::type_id id) noexcept final {
    if (irs::Type<TermBoost>::id() == id) {
      return &_boost;
    }
    return _impl->GetMutable(id);
  }

 private:
  void Score() noexcept {
    const byte_type distance =
      _payload ? _payload->value.front() : _no_distance;
    _boost.value = Similarity(distance, Utf8SizeUpTo(_impl->value()));
  }

  uint32_t Utf8SizeUpTo(bytes_view term) const noexcept {
    if (_bytes) {
      return static_cast<uint32_t>(std::min<size_t>(term.size(), _target_size));
    }
    const auto* it = term.data();
    const auto* end = it + term.size();
    uint32_t size = 0;
    for (; it != end && size != _target_size; it = utf8_utils::Next(it, end)) {
      ++size;
    }
    return size;
  }

  const PayAttr* _payload;
  byte_type _no_distance;
  bool _bytes;
  uint32_t _target_size;
  TermBoost _boost;
};

template<typename Visitor>
void VisitImpl(ArenaAllocator& arena, const SegmentView& segment,
               const TermReader& reader,
               const LevenshteinAutomatonOptions& options, Visitor&& visitor) {
  SDB_ASSERT(options.parametric);
  LevenshteinIterator it{arena, reader, options};
  if (!it.next()) {
    return;
  }
  visitor.Prepare(segment, reader, it.GetImpl());
  VisitTerms(it, visitor);
}

template<typename OnTerms, typename OnTerm>
void WalkTopTerms(ArenaAllocator& arena, const TermReader& reader,
                  const LevenshteinAutomatonOptions& options, size_t limit,
                  OnTerms&& on_terms, OnTerm&& on_term) {
  SDB_ASSERT(options.parametric);
  std::optional<LevenshteinIterator> it{std::in_place, arena, reader, options};
  if (!it->next()) {
    return;
  }
  on_terms(it->GetImpl());
  const auto prefix = options.parametric->LowerBound();
  const auto term = bytes_view{options.target}.substr(prefix.size());
  std::shared_ptr<const LevenshteinPrefixAcceptor> narrow;
  TrackedBstring past{TrackedAllocator<byte_type>{arena.Account()}};
  auto distance = static_cast<uint8_t>(options.no_distance - 1);
  std::array<size_t, ParametricDescription::kMaxDistance + 1> reached{};
  const auto reaches = [&](score_t boost, uint8_t d) {
    const auto best = Similarity(d, options.utf8_target_size);
    return options.with_ties ? boost > best : boost >= best;
  };
  for (;;) {
    const auto boost = it->Boost();
    on_term(boost);
    for (auto d = distance; reaches(boost, d); --d) {
      ++reached[d];
      if (d == 0) {
        break;
      }
    }
    auto narrowed = distance;
    while (narrowed != 0 && reached[narrowed] >= limit) {
      --narrowed;
    }
    if (narrowed != distance) {
      const auto& description =
        options.provider(narrowed, options.with_transpositions);
      if (description) {
        distance = narrowed;
        AssignAfterKey(past, it->value());
        const auto alloc = arena.Account();
        auto acceptor = MakeLevenshteinPrefixAcceptor(
          MakeLevenshteinAcceptor(description, prefix, term, options.bytes,
                                  alloc),
          alloc);
        it.emplace(options.starts_with
                     ? reader.iterator(*acceptor, arena)
                     : reader.iterator(*acceptor->Inner(), arena),
                   options);
        narrow = std::move(acceptor);
        if (!it->SeekGe(past)) {
          return;
        }
        on_terms(it->GetImpl());
        continue;
      }
    }
    if (!it->next()) {
      return;
    }
  }
}

template<typename Selector>
void SelectTopTerms(ArenaAllocator& arena, const SegmentView& segment,
                    const TermReader& reader,
                    const LevenshteinAutomatonOptions& options, size_t limit,
                    AggregatedStatsVisitor& aggregate_stats) {
  Selector selector{limit, arena};
  WalkTopTerms(
    arena, reader, options, limit,
    [&](TermIterator& terms) { selector.Prepare(segment, reader, terms); },
    [&](score_t key) { selector.Visit(key); });
  selector.Visit([&aggregate_stats](TopTermState<score_t>& s) {
    aggregate_stats.boost = std::max(0.f, s.key);
    aggregate_stats.term = s.term;
    s.Visit(aggregate_stats);
  });
}

template<typename Selector>
std::span<const TopTerm<score_t>*> SelectTerms(
  ArenaAllocator& arena, const TermReader& reader,
  const LevenshteinAutomatonOptions& options, size_t limit) {
  auto* selector = ArenaNew<Selector>(arena, limit, arena);
  WalkTopTerms(
    arena, reader, options, limit,
    [&](TermIterator& terms) { selector->Prepare(reader, terms); },
    [&](score_t key) { selector->Visit(key); });
  ArenaAppender<const TopTerm<score_t>*> selected{arena};
  selector->Visit(
    [&](const TopTerm<score_t>& term) { selected.push_back(&term); });
  const auto terms = selected.Finish();
  absl::c_sort(terms, [](const auto* lhs, const auto* rhs) {
    return lhs->term < rhs->term;
  });
  return terms;
}

class SelectedTermsIterator : public TermIterator {
 public:
  SelectedTermsIterator(SeekTermIterator::ptr impl,
                        std::span<const TopTerm<score_t>*> terms) noexcept
    : _impl{std::move(impl)}, _terms{terms} {}

  bytes_view value() const noexcept final { return _impl->value(); }

  const PostingMeta& cookie() const final { return _impl->cookie(); }

  TermPostings& postings(IndexFeatures features) final {
    return _impl->postings(features);
  }

  Attribute* GetMutable(TypeInfo::type_id id) noexcept final {
    if (irs::Type<TermBoost>::id() == id) {
      return &_boost;
    }
    return _impl->GetMutable(id);
  }

  bool next() final {
    while (_next != _terms.size()) {
      const auto& selected = *_terms[_next++];
      if (_impl->seek(selected.term)) {
        _boost.value = selected.key;
        return true;
      }
    }
    return false;
  }

 private:
  SeekTermIterator::ptr _impl;
  std::span<const TopTerm<score_t>*> _terms;
  size_t _next{0};
  TermBoost _boost;
};

uint32_t Utf8TargetSize(bytes_view prefix, bytes_view term, bool bytes) {
  return std::max(
    1U, static_cast<uint32_t>(LevenshteinAcceptor::Length(prefix, bytes) +
                              LevenshteinAcceptor::Length(term, bytes)));
}

QueryBuilder::ptr PrepareLevenshteinSegment(
  const SegmentView& segment, const PrepareContext& ctx, irs::field_id field,
  DictRef dict, const LevenshteinAutomatonOptions& options, size_t terms_limit,
  score_t boost) {
  const auto* reader = segment.Field(field, dict);
  if (!reader) {
    return QueryBuilder::Empty(ctx.memory);
  }

  auto query = MakeArenaUnique<MultiTermQuery>(
    ctx.memory, ctx.memory, segment, ctx.boost * boost, options.merge);
  auto* collector =
    ctx.collector ? &irs::utils::downCast<BlendedTermsCollector>(*ctx.collector)
                  : nullptr;
  if (collector) {
    collector->Field(ctx.thread).Collect(*reader);
  }

  const auto stats = ctx.Record().stats;
  auto local = ArenaAllocator{ctx.memory.Account()};
  if (!terms_limit) {
    AllTermsVisitor term_collector{query->State(), collector, ctx.thread,
                                   stats};
    VisitImpl(local, segment, *reader, options, term_collector);
  } else {
    AggregatedStatsVisitor aggregate_stats{query->State(), collector,
                                           ctx.thread, stats};
    if (options.with_ties) {
      SelectTopTerms<TiedTermsSelector<TopTermState<score_t>>>(
        local, segment, *reader, options, terms_limit, aggregate_stats);
    } else {
      SelectTopTerms<TopTermsSelector<TopTermState<score_t>>>(
        local, segment, *reader, options, terms_limit, aggregate_stats);
    }
  }

  return MultiTermQuery::Finish(std::move(query), ctx);
}

Filter::ptr MakeLevenshteinFilter(const FieldTarget& target,
                                  const ByEditDistanceOptions& opts,
                                  const ParametricDescription& d,
                                  size_t max_terms) {
  auto filter = target.Make<LevenshteinAutomatonFilter>();
  *filter->mutable_options() = LevenshteinAutomatonOptions{
    target.alloc,     d,          opts.provider, opts.with_transpositions,
    opts.starts_with, opts.bytes, opts.prefix,   opts.term,
    max_terms};
  filter->mutable_options()->merge = target.merge;
  return filter;
}

}  // namespace

QueryBuilder::ptr ByEditDistance::PrepareSegment(const SegmentView&,
                                                 const PrepareContext&) const {
  THROW_SQL_ERROR(
    ERR_MSG("ByEditDistance must be lowered by the optimizer before prepare"));
}

QueryBuilder::ptr LevenshteinAutomatonFilter::PrepareSegment(
  const SegmentView& segment, const PrepareContext& ctx, irs::field_id id,
  DictRef dict, const LevenshteinAutomatonOptions& options, score_t boost) {
  SDB_ASSERT(options.parametric);
  return PrepareLevenshteinSegment(segment, ctx, id, dict, options,
                                   options.max_terms, boost);
}

field_visitor LevenshteinAutomatonFilter::visitor(
  const LevenshteinAutomatonOptions& options, ArenaAllocator& arena) {
  if (!options.parametric) {
    return [](const SegmentView&, const TermReader&, FilterVisitor&) {};
  }

  return
    [options, arena = &arena](const SegmentView& segment,
                              const TermReader& field, FilterVisitor& visitor) {
      return VisitImpl(*arena, segment, field, options, visitor);
    };
}

QueryBuilder::ptr LevenshteinAutomatonFilter::PrepareSegment(
  const SegmentView& segment, const PrepareContext& ctx) const {
  return PrepareSegment(segment, ctx, field_id(), dict(), options(),
                        GetBoost());
}

PrepareCollector::ptr LevenshteinAutomatonFilter::MakeCollectorImpl(
  const Scorer* scorer, StatsArena& stats, uint32_t threads) const {
  return MakeArenaUnique<BlendedTermsCollector>(stats.Arena(), scorer, stats,
                                                threads);
}

LevenshteinAutomatonOptions::LevenshteinAutomatonOptions(
  TrackedAllocator<> alloc, const ParametricDescription& d,
  ByEditDistanceAllOptions::pdp_f provider, bool with_transpositions,
  bool starts_with, bool bytes, bytes_view prefix, bytes_view term,
  size_t max_terms)
  : target{TrackedAllocator<byte_type>{alloc}},
    parametric{MakeLevenshteinAcceptor(d, prefix, term, bytes, alloc)},
    source{MakeFuzzySource(parametric, starts_with, alloc)},
    provider{provider ? provider : &DefaultPDP},
    utf8_target_size{Utf8TargetSize(prefix, term, bytes)},
    no_distance{static_cast<byte_type>(d.max_distance() + 1)},
    with_transpositions{with_transpositions},
    starts_with{starts_with},
    bytes{bytes},
    max_terms{max_terms} {
  target.reserve(prefix.size() + term.size());
  target += prefix;
  target += term;
}

Filter::ptr LowerLevenshtein(TrackedAllocator<> alloc, irs::field_id id,
                             DictRef dict, const ByEditDistanceOptions& opts,
                             score_t boost) {
  const FieldTarget target{.alloc = alloc,
                           .id = id,
                           .dict = dict,
                           .boost = boost,
                           .merge = opts.merge};
  return ExecuteLevenshtein(
    opts.max_distance, opts.provider, opts.with_transpositions, opts.prefix,
    opts.term, [&] -> Filter::ptr { return MakeTrackedObject<Empty>(alloc); },
    [&] { return LowerExactLevenshtein(target, opts); },
    [&](const ParametricDescription& d, bytes_view, bytes_view) {
      return MakeLevenshteinFilter(target, opts, d, opts.max_terms);
    });
}

Filter::ptr LowerScoredExactLevenshtein(const FieldTarget& target,
                                        const ByEditDistanceOptions& opts) {
  SDB_ASSERT(opts.max_distance == 0 && opts.starts_with);
  return MakeLevenshteinFilter(target, opts,
                               DefaultPDP(0, opts.with_transpositions), 0);
}

Filter::ptr LowerExactLevenshtein(const FieldTarget& target,
                                  const ByEditDistanceOptions& opts) {
  return Resolve(opts.starts_with, [&]<bool kStartsWith> -> Filter::ptr {
    auto filter =
      target.Make<std::conditional_t<kStartsWith, ByPrefix, ByTerm>>();
    auto& options = *filter->mutable_options();
    if constexpr (kStartsWith) {
      options.term.reserve(opts.prefix.size() + opts.term.size());
      options.term += opts.prefix;
      options.term += opts.term;
      options.merge = target.merge;
    } else {
      auto* out = options.term.Extend(opts.prefix.size() + opts.term.size());
      std::memcpy(out, opts.prefix.data(), opts.prefix.size());
      std::memcpy(out + opts.prefix.size(), opts.term.data(), opts.term.size());
    }
    return filter;
  });
}

TermPredicate::ptr LevenshteinAutomatonFilter::CompileTermPredicate() const {
  if (!options().source) {
    return nullptr;
  }
  return options().source->Predicate(get_allocator());
}

TermPredicate::ptr ByEditDistance::CompileTermPredicate() const {
  auto lowered =
    LowerLevenshtein(get_allocator(), field_id(), dict(), options(), kNoBoost);
  if (!lowered) {
    return nullptr;
  }
  auto predicate = lowered->CompileTermPredicate();
  if (!predicate) {
    return nullptr;
  }
  return MakeTermPredicate(
    get_allocator(),
    [lowered = std::move(lowered), predicate = std::move(predicate)](
      bytes_view term) { return predicate->Accepts(term); });
}

TermIterator::ptr LevenshteinAutomatonFilter::CompileTermIterator(
  const TermReader& reader, ArenaAllocator& arena) const {
  if (!options().parametric) {
    return nullptr;
  }
  const auto limit = options().max_terms;
  if (limit == 0) {
    return MakeArenaUnique<LevenshteinIterator>(arena, arena, reader,
                                                options());
  }
  const auto selected = options().with_ties
                          ? SelectTerms<TiedTermsSelector<TopTerm<score_t>>>(
                              arena, reader, options(), limit)
                          : SelectTerms<TopTermsSelector<TopTerm<score_t>>>(
                              arena, reader, options(), limit);
  return MakeArenaUnique<SelectedTermsIterator>(arena, reader.iterator(arena),
                                                selected);
}

}  // namespace irs
