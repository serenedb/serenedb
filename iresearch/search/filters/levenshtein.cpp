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

#include "iresearch/search/filters/levenshtein.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <array>
#include <memory>
#include <optional>
#include <type_traits>
#include <vector>

#include "iresearch/index/segment/view.hpp"
#include "iresearch/search/filters/automaton.hpp"
#include "iresearch/search/filters/field_target.hpp"
#include "iresearch/search/filters/term.hpp"
#include "iresearch/search/filters/visitor.hpp"
#include "iresearch/search/queries/multiterm.hpp"
#include "iresearch/search/terms/all_terms_visitor.hpp"
#include "iresearch/search/terms/iterator.hpp"
#include "iresearch/search/terms/multiterm_collector.hpp"
#include "iresearch/search/terms/top_terms_selector.hpp"
#include "iresearch/utils/automaton/levenshtein_default_pdp.hpp"
#include "iresearch/utils/automaton/levenshtein_description.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/distance/string/units.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/icu/utf8_utils.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "iresearch/utils/meta/dispatch.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/meta/noncopyable.hpp"
#include "iresearch/utils/meta/std.hpp"

namespace irs {
namespace {

IRS_FORCE_INLINE score_t Similarity(uint32_t distance, uint32_t size) noexcept {
  static_assert(sizeof(score_t) == sizeof(uint32_t));

  return 1.f - static_cast<score_t>(distance) /
                 static_cast<score_t>(std::max(size, uint32_t{1}));
}

uint32_t SizeOf(bytes_view text, TextUnit unit) noexcept {
  return static_cast<uint32_t>(
    string_distance::CountUnits(unit, ViewCast<char>(text)));
}

struct AggregatedStatsVisitor : util::Noncopyable {
  AggregatedStatsVisitor(MultiTermState& state,
                         BlendedTermsCollector* collector, uint32_t thread,
                         const byte_type* stats, bool positions) noexcept
    : state{state},
      collector{collector},
      thread{thread},
      positions{positions},
      stats{stats} {}

  void operator()(const SegmentView&, const TermReader& field, uint32_t) const {
    state.Prepare(&field);
  }

  void operator()(const PostingMeta& cookie) const {
    if (collector) {
      collector->Collect(thread, term, cookie);
    }
    if (positions) {
      state.Push(cookie, state.Reader()->LookupRecord(term).pos, boost, stats);
    } else {
      state.Push(cookie, boost, stats);
    }
  }

  MultiTermState& state;
  BlendedTermsCollector* collector;
  uint32_t thread;
  bool positions;
  const byte_type* stats;
  bytes_view term;
  score_t boost{kNoBoost};
};

class LevenshteinIterator : public WrappedTermIterator {
 public:
  LevenshteinIterator(const TermReader& reader,
                      const LevenshteinAutomatonOptions& options)
    : LevenshteinIterator{[&] -> SeekTermIterator::ptr {
                            SDB_ENSURE(options.source,
                                       "filter has no acceptor");
                            return options.source->Iterator(reader);
                          }(),
                          options} {}

  LevenshteinIterator(SeekTermIterator::ptr&& impl,
                      const LevenshteinAutomatonOptions& options)
    : WrappedTermIterator{std::move(impl)},
      _payload{irs::get<PayAttr>(*_impl)},
      _no_distance{options.no_distance},
      _unit{options.unit},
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
    const auto compared =
      _impl->value().substr(0, size_t{utf8_utils::kMaxCharSize} * _target_size);
    _boost.value =
      Similarity(distance, std::min(SizeOf(compared, _unit), _target_size));
  }

  const PayAttr* _payload;
  byte_type _no_distance;
  TextUnit _unit;
  uint32_t _target_size;
  TermBoost _boost;
};

template<typename Visitor>
void VisitImpl(const SegmentView& segment, const TermReader& reader,
               const LevenshteinAutomatonOptions& options, Visitor&& visitor) {
  SDB_ASSERT(options.parametric);
  VisitTermsOf<LevenshteinIterator>(segment, reader, visitor, options);
}

template<typename OnTerms, typename OnTerm>
void WalkTopTerms(const TermReader& reader,
                  const LevenshteinAutomatonOptions& options, size_t limit,
                  OnTerms&& on_terms, OnTerm&& on_term) {
  SDB_ASSERT(options.parametric);
  std::optional<LevenshteinIterator> it{std::in_place, reader, options};
  if (!it->next()) {
    return;
  }
  on_terms(it->GetImpl());
  const auto prefix = options.parametric->LowerBound();
  const auto term = bytes_view{options.target}.substr(prefix.size());
  std::shared_ptr<const LevenshteinPrefixAcceptor> narrow;
  bstring past;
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
        auto acceptor = MakeLevenshteinPrefixAcceptor(
          MakeLevenshteinAcceptor(description, prefix, term, options.unit));
        it.emplace(options.starts_with ? reader.iterator(*acceptor)
                                       : reader.iterator(*acceptor->Inner()),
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
void SelectTopTerms(const SegmentView& segment, const TermReader& reader,
                    const LevenshteinAutomatonOptions& options, size_t limit,
                    AggregatedStatsVisitor& aggregate_stats) {
  Selector selector{limit};
  WalkTopTerms(
    reader, options, limit,
    [&](TermIterator& terms) { selector.Prepare(segment, reader, terms); },
    [&](score_t key) { selector.Visit(key); });
  selector.Visit([&](TopTermState<score_t>& s) {
    if (!bytes_view{s.term}.starts_with(options.chosen_prefix)) {
      return;
    }
    aggregate_stats.boost = std::max(0.f, s.key);
    aggregate_stats.term = s.term;
    s.Visit(aggregate_stats);
  });
}

template<typename Selector>
TrackedVector<TopTerm<score_t>> SelectTerms(
  const TermReader& reader, const LevenshteinAutomatonOptions& options,
  size_t limit) {
  Selector selector{limit};
  WalkTopTerms(
    reader, options, limit,
    [&](TermIterator& terms) { selector.Prepare(reader, terms); },
    [&](score_t key) { selector.Visit(key); });
  TrackedVector<TopTerm<score_t>> selected;
  selector.Visit([&](TopTerm<score_t>& term) {
    if (bytes_view{term.term}.starts_with(options.chosen_prefix)) {
      selected.push_back(std::move(term));
    }
  });
  absl::c_sort(selected, [](const auto& lhs, const auto& rhs) {
    return lhs.term < rhs.term;
  });
  return selected;
}

class SelectedTermsIterator : public TermIterator {
 public:
  SelectedTermsIterator(SeekTermIterator::ptr&& impl,
                        TrackedVector<TopTerm<score_t>>&& terms) noexcept
    : _impl{std::move(impl)}, _terms{std::move(terms)} {}

  bytes_view value() const noexcept final { return _impl->value(); }

  const PostingMeta& cookie() const final { return _impl->cookie(); }
  PostingPositions positions() const final { return _impl->positions(); }

  Attribute* GetMutable(TypeInfo::type_id id) noexcept final {
    if (irs::Type<TermBoost>::id() == id) {
      return &_boost;
    }
    return _impl->GetMutable(id);
  }

  bool next() final {
    while (_next != _terms.size()) {
      const auto& selected = _terms[_next++];
      if (_impl->seek(selected.term)) {
        _boost.value = selected.key;
        return true;
      }
    }
    return false;
  }

 private:
  SeekTermIterator::ptr _impl;
  TrackedVector<TopTerm<score_t>> _terms;
  size_t _next{0};
  TermBoost _boost;
};

QueryBuilder::ptr PrepareLevenshteinSegment(
  const SegmentView& segment, const PrepareContext& ctx, irs::field_id field,
  DictRef dict, const LevenshteinAutomatonOptions& options, size_t terms_limit,
  score_t boost) {
  const auto* reader = segment.Field(field, dict);
  if (!reader) {
    return QueryBuilder::Empty();
  }

  auto query = std::make_unique<MultiTermQuery>(segment, ctx.boost * boost,
                                                options.merge, ctx.memory);
  auto* collector =
    ctx.collector ? &irs::utils::downCast<BlendedTermsCollector>(*ctx.collector)
                  : nullptr;
  if (collector) {
    collector->Field(ctx.thread).Collect(*reader);
  }

  const auto stats = ctx.Record().stats;
  if (!terms_limit) {
    AllTermsVisitor term_collector{query->State(), collector, ctx.thread, stats,
                                   ctx.needs_terms};
    VisitImpl(segment, *reader, options, term_collector);
  } else {
    AggregatedStatsVisitor aggregate_stats{query->State(), collector,
                                           ctx.thread, stats, ctx.needs_terms};
    if (options.with_ties) {
      SelectTopTerms<TiedTermsSelector<TopTermState<score_t>>>(
        segment, *reader, options, terms_limit, aggregate_stats);
    } else {
      SelectTopTerms<TopTermsSelector<TopTermState<score_t>>>(
        segment, *reader, options, terms_limit, aggregate_stats);
    }
  }

  return MultiTermQuery::Finish(std::move(query), ctx);
}

Filter::ptr MakeLevenshteinFilter(const FieldTarget& target,
                                  const ByEditDistanceOptions& opts,
                                  const ParametricDescription& d,
                                  size_t max_terms) {
  auto filter = target.Make<LevenshteinAutomatonFilter>();
  *filter->mutable_options() =
    LevenshteinAutomatonOptions{d,
                                opts.provider,
                                opts.with_transpositions,
                                opts.starts_with,
                                opts.unit,
                                opts.prefix,
                                opts.term,
                                max_terms};
  filter->mutable_options()->merge = target.merge;
  filter->mutable_options()->chosen_prefix = opts.chosen_prefix;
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
  const LevenshteinAutomatonOptions& options) {
  if (!options.parametric) {
    return [](const SegmentView&, const TermReader&, FilterVisitor&) {};
  }

  return [options](const SegmentView& segment, const TermReader& field,
                   FilterVisitor& visitor) {
    return VisitImpl(segment, field, options, visitor);
  };
}

QueryBuilder::ptr LevenshteinAutomatonFilter::PrepareSegment(
  const SegmentView& segment, const PrepareContext& ctx) const {
  return PrepareSegment(segment, ctx, field_id(), dict(), options(),
                        GetBoost());
}

PrepareCollector::ptr LevenshteinAutomatonFilter::MakeCollectorImpl(
  const Scorer* scorer, StatsArena& stats, uint32_t threads) const {
  return std::make_unique<BlendedTermsCollector>(scorer, stats, threads);
}

LevenshteinAutomatonOptions::LevenshteinAutomatonOptions(
  const ParametricDescription& d, ByEditDistanceAllOptions::pdp_f provider,
  bool with_transpositions, bool starts_with, TextUnit unit, bytes_view prefix,
  bytes_view term, size_t max_terms)
  : parametric{MakeLevenshteinAcceptor(d, prefix, term, unit)},
    source{MakeFuzzySource(parametric, starts_with)},
    provider{provider ? provider : &DefaultPDP},
    utf8_target_size{
      std::max(uint32_t{1}, SizeOf(prefix, unit) + SizeOf(term, unit))},
    no_distance{static_cast<byte_type>(d.max_distance() + 1)},
    with_transpositions{with_transpositions},
    starts_with{starts_with},
    unit{unit},
    max_terms{max_terms} {
  target.reserve(prefix.size() + term.size());
  target += prefix;
  target += term;
}

Filter::ptr LowerLevenshtein(irs::field_id id, DictRef dict,
                             const ByEditDistanceOptions& opts, score_t boost) {
  const FieldTarget target{
    .id = id, .dict = dict, .boost = boost, .merge = opts.merge};
  return ExecuteLevenshtein(
    opts.max_distance, opts.provider, opts.with_transpositions, opts.prefix,
    opts.term, [] -> Filter::ptr { return std::make_unique<Empty>(); },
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
    options.term.reserve(opts.prefix.size() + opts.term.size());
    options.term += opts.prefix;
    options.term += opts.term;
    if constexpr (kStartsWith) {
      options.merge = target.merge;
    }
    return filter;
  });
}

TermPredicate::ptr LevenshteinAutomatonFilter::CompileTermPredicate() const {
  if (!options().source || options().max_terms != 0) {
    return nullptr;
  }
  return options().source->Predicate();
}

TermPredicate::ptr LevenshteinAutomatonFilter::CompileTermPredicateOver(
  const TermReader& reader) const {
  if (options().max_terms == 0) {
    return CompileTermPredicate();
  }
  const auto terms = CompileTermIterator(reader);
  if (!terms) {
    return nullptr;
  }
  std::vector<bstring> kept;
  while (terms->next()) {
    kept.emplace_back(terms->value());
  }
  return MakeTermPredicate([kept = std::move(kept)](bytes_view term) {
    return absl::c_binary_search(kept, term);
  });
}

TermPredicate::ptr ByEditDistance::CompileTermPredicate() const {
  auto lowered = LowerLevenshtein(field_id(), dict(), options(), kNoBoost);
  if (!lowered) {
    return nullptr;
  }
  auto predicate = lowered->CompileTermPredicate();
  if (!predicate) {
    return nullptr;
  }
  return MakeTermPredicate([lowered = std::move(lowered),
                            predicate = std::move(predicate)](bytes_view term) {
    return predicate->Accepts(term);
  });
}

TermIterator::ptr LevenshteinAutomatonFilter::CompileTermIterator(
  const TermReader& reader) const {
  if (!options().parametric) {
    return nullptr;
  }
  const auto limit = options().max_terms;
  if (limit == 0) {
    return std::make_unique<LevenshteinIterator>(reader, options());
  }
  auto selected = options().with_ties
                    ? SelectTerms<TiedTermsSelector<TopTerm<score_t>>>(
                        reader, options(), limit)
                    : SelectTerms<TopTermsSelector<TopTerm<score_t>>>(
                        reader, options(), limit);
  return std::make_unique<SelectedTermsIterator>(reader.iterator(),
                                                 std::move(selected));
}

}  // namespace irs
