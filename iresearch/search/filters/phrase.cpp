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

#include "iresearch/search/filters/phrase.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/str_format.h>

#include <algorithm>
#include <memory>
#include <span>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/index/field_meta.hpp"
#include "iresearch/index/segment/reader.hpp"
#include "iresearch/index/segment/view.hpp"
#include "iresearch/search/filters/boolean.hpp"
#include "iresearch/search/filters/field_target.hpp"
#include "iresearch/search/filters/levenshtein.hpp"
#include "iresearch/search/filters/prefix.hpp"
#include "iresearch/search/filters/range.hpp"
#include "iresearch/search/filters/split_walk.hpp"
#include "iresearch/search/filters/term.hpp"
#include "iresearch/search/filters/visitor.hpp"
#include "iresearch/search/filters/wildcard.hpp"
#include "iresearch/search/match/compiled_phrase.hpp"
#include "iresearch/search/match/phrase_matcher.hpp"
#include "iresearch/search/queries/boolean.hpp"
#include "iresearch/search/queries/multiterm.hpp"
#include "iresearch/search/queries/phrase.hpp"
#include "iresearch/search/queries/phrase_state.hpp"
#include "iresearch/search/queries/prepared_state_visitor.hpp"
#include "iresearch/search/queries/term.hpp"
#include "iresearch/search/queries/token_phrase.hpp"
#include "iresearch/search/scorers/collectors.hpp"
#include "iresearch/search/terms/iterator.hpp"
#include "iresearch/search/terms/top_terms_selector.hpp"
#include "iresearch/utils/automaton/regexp_acceptor.hpp"
#include "iresearch/utils/automaton/wildcard_pattern.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/containers/reserve.hpp"
#include "iresearch/utils/debug/unreachable.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/icu/utf8_utils.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/meta/type_limits.hpp"

namespace irs {
namespace {

struct TopTerms {
  static bytes_view Term(const TopTerm<score_t>& term) noexcept {
    return term.term;
  }
  static score_t Boost(const TopTerm<score_t>& term) noexcept {
    return term.key;
  }
};

void VisitTopTerms(const SegmentView& segment, const TermReader& field,
                   std::span<const TopTerm<score_t>> terms,
                   FilterVisitor& visitor) {
  SeekTermsIterator<const TopTerm<score_t>*, TopTerms> itr{
    field, terms.data(), terms.data() + terms.size()};
  visitor.Prepare(segment, field, itr.GetImpl());
  if (!itr.next()) {
    return;
  }
  VisitTerms(itr, visitor);
}

struct TopTermsVisitor final : FilterVisitor {
  explicit TopTermsVisitor(size_t size) : _impl{size} { SDB_ASSERT(size); }

  void Prepare(const SegmentView& segment, const TermReader& field,
               TermIterator& terms) final {
    _impl.Prepare(segment, field, terms);
  }

  bool Visit(score_t boost) final {
    _impl.Visit(boost);
    return true;
  }

  field_visitor ToVisitor() {
    std::vector<TopTerm<score_t>> terms;
    _impl.Visit(
      [&](TopTerm<score_t>& term) { terms.push_back(std::move(term)); });
    absl::c_sort(terms,
                 [](const TopTerm<score_t>& lhs, const TopTerm<score_t>& rhs) {
                   return lhs.term < rhs.term;
                 });
    return [terms = std::move(terms)](const SegmentView& segment,
                                      const TermReader& field,
                                      FilterVisitor& visitor) {
      return VisitTopTerms(segment, field, terms, visitor);
    };
  }

 private:
  TopTermsSelector<TopTerm<score_t>> _impl;
};

struct PrefixBounds {
  bytes_view prefix;

  bool Start(SeekTermIterator& terms) const {
    return SeekResult::End != terms.seek_ge(prefix);
  }

  bool Contains(bytes_view term) const noexcept {
    return term.starts_with(prefix);
  }
};

struct RangeBounds {
  const ByRangeOptions::range_type* range;

  bool Start(SeekTermIterator& terms) const {
    switch (range->min_type) {
      case BoundType::Unbounded:
        return terms.next();
      case BoundType::Inclusive:
        return seek_min<true>(terms, range->min);
      case BoundType::Exclusive:
        return seek_min<false>(terms, range->min);
    }
    return false;
  }

  bool Contains(bytes_view term) const noexcept {
    return RangeMaxAcceptor{range}(term);
  }
};

std::shared_ptr<const RegexpAcceptor> WordAcceptor(bytes_view separator) {
  if (separator.empty()) {
    return nullptr;
  }
  const auto* it = separator.data();
  const auto* end = it + separator.size();
  const auto cp = utf8_utils::ToChar32(it, end);
  if (cp == utf8_utils::kInvalidChar32 || it != end) {
    return nullptr;
  }
  const auto pattern = absl::StrFormat("[^\\x{%x}]*", cp);
  auto acceptor = PatternCache::Instance().Get(
    ViewCast<byte_type>(std::string_view{pattern}), PatternKind::RegexpPerl);
  return acceptor->ok() ? std::move(acceptor) : nullptr;
}

template<typename Bounds>
class WordIterator final : public SeekFirstTermIterator<WordIterator<Bounds>> {
  using Base = SeekFirstTermIterator<WordIterator<Bounds>>;
  using Base::_impl;

 public:
  WordIterator(const TermReader& reader, Bounds bounds, bytes_view separator)
    : Base{reader.iterator()}, _bounds{bounds}, _separator{separator} {}

  bool Start() { return _bounds.Start(*_impl); }

  bool next() final { return this->Step() && SkipShingles(); }

 private:
  bool SkipShingles() {
    while (true) {
      const auto term = _impl->value();
      if (!_bounds.Contains(term)) {
        return false;
      }
      const auto at = term.find(_separator);
      if (at == bytes_view::npos) {
        return true;
      }
      AssignUpperBoundOf(_upper, term.substr(0, at + _separator.size()));
      if (_upper.empty() || SeekResult::End == _impl->seek_ge(_upper)) {
        return false;
      }
    }
  }

  Bounds _bounds;
  bytes_view _separator;
  bstring _upper;
};

class WordTermsVisitor final : public FilterVisitor {
 public:
  WordTermsVisitor(FilterVisitor& words, bytes_view separator) noexcept
    : _words{words}, _separator{separator} {}

  void Prepare(const SegmentView& segment, const TermReader& field,
               TermIterator& terms) final {
    _terms = &terms;
    _words.Prepare(segment, field, terms);
  }

  bool Visit(score_t boost) final {
    SDB_ASSERT(_terms);
    if (_terms->value().contains(_separator)) {
      return true;
    }
    return _words.Visit(boost);
  }

 private:
  FilterVisitor& _words;
  bytes_view _separator;
  TermIterator* _terms = nullptr;
};

struct GetVisitor {
  bytes_view separator;

  field_visitor Words(field_visitor visitor) const {
    if (separator.empty()) {
      return visitor;
    }
    return [visitor = std::move(visitor), separator = separator](
             const SegmentView& segment, const TermReader& field,
             FilterVisitor& out) mutable {
      WordTermsVisitor words{out, separator};
      visitor(segment, field, words);
    };
  }

  template<typename Bounds>
  field_visitor WordWalk(Bounds bounds) const {
    return [bounds, separator = separator](const SegmentView& segment,
                                           const TermReader& field,
                                           FilterVisitor& visitor) {
      VisitTermsOf<WordIterator<Bounds>>(segment, field, visitor, bounds,
                                         separator);
    };
  }

  field_visitor operator()(const ByPrefixOptions& options) const {
    if (!separator.empty()) {
      return WordWalk(PrefixBounds{options.term});
    }
    return [&](const SegmentView& segment, const TermReader& field,
               FilterVisitor& visitor) {
      return ByPrefix::visit(segment, field, options, visitor);
    };
  }
  field_visitor operator()(const auto&) const { SDB_UNREACHABLE(); }

  field_visitor operator()(const LevenshteinAutomatonOptions& options) const {
    if (options.max_terms != 0) {
      return {};
    }
    return Words(LevenshteinAutomatonFilter::visitor(options));
  }

  field_visitor operator()(const ByRangeOptions& options) const {
    if (!separator.empty()) {
      return WordWalk(RangeBounds{&options.range});
    }
    return [&](const SegmentView& segment, const TermReader& field,
               FilterVisitor& visitor) {
      return ByRange::visit(segment, field, options, visitor);
    };
  }
};

struct PhraseWords {
  void Append(std::span<PhraseWords> parts) {
    containers::AppendParts(metas, parts, &PhraseWords::metas);
    containers::AppendParts(positions, parts, &PhraseWords::positions);
    containers::AppendParts(boosts, parts, &PhraseWords::boosts);
    containers::AppendParts(terms, parts, &PhraseWords::terms);
  }

  std::vector<PostingMeta> metas;
  std::vector<PostingPositions> positions;
  std::vector<score_t> boosts;
  std::vector<bstring> terms;
};

class PhraseTermVisitor final : public FilterVisitor,
                                private util::Noncopyable {
 public:
  PhraseTermVisitor(PhraseWords& words, ExpandedSlotsCollector::Terms* expanded,
                    bool boosted, bool keeps_terms) noexcept
    : _words{words},
      _expanded{expanded},
      _boosted{boosted},
      _keeps_terms{keeps_terms} {}

  void Prepare(const SegmentView&, const TermReader&,
               TermIterator& terms) noexcept final {
    _terms = &terms;
  }

  bool Visit(score_t boost) final {
    SDB_ASSERT(_terms);

    const auto& meta = _terms->cookie();
    const auto term = _terms->value();
    if (_expanded) {
      _expanded->try_emplace(term).first->second.Collect(meta);
    }
    if (_keeps_terms) {
      _words.terms.emplace_back(term.data(), term.size());
    }
    _words.metas.emplace_back(meta);
    _words.positions.emplace_back(_terms->positions());
    if (_boosted) {
      _words.boosts.emplace_back(std::max(0.f, boost));
    }
    return true;
  }

 private:
  PhraseWords& _words;
  ExpandedSlotsCollector::Terms* _expanded;
  TermIterator* _terms = nullptr;
  bool _boosted;
  bool _keeps_terms;
};

bool IsEmpty(irs::field_id field, const ByPhraseOptions& options) noexcept {
  return !irs::field_limits::valid(field) || options.empty();
}

struct SlotCounts {
  size_t terms = 0;
  size_t expanded = 0;
  bool boosted = false;
};

SlotCounts CountSlots(const ByPhraseOptions& options) {
  SlotCounts counts;
  for (const auto& word : options) {
    switch (ByPhraseOptions::KindOf(word.part)) {
      case SlotKind::Term:
        ++counts.terms;
        break;
      case SlotKind::Set:
        counts.terms += std::get<TermSetOptions>(word.part).terms.size();
        break;
      case SlotKind::Expansion:
        ++counts.expanded;
        counts.boosted |=
          std::holds_alternative<LevenshteinAutomatonOptions>(word.part);
        break;
    }
  }
  return counts;
}

PhraseQuery::Positions MakePositions(const ByPhraseOptions& options) {
  PhraseQuery::Positions positions(options.size());
  auto position = positions.begin();
  uint64_t look_back = 0;
  for (const auto& word : options) {
    position->offs_max = word.offs_max;
    position->offs_min = word.offs_min;
    look_back += ByPhraseOptions::WidthOf(word);
    SDB_ASSERT(options.max_width() != 0 || look_back <= pos_limits::max());
    position->lead_offset = static_cast<PosAttr::value_t>(
      std::min<uint64_t>(look_back, pos_limits::max()));
    ++position;
  }
  return positions;
}

void ApplyTermGroups(const ByPhraseOptions& options,
                     std::span<const std::vector<bstring>> part_terms,
                     std::span<TermInterval> positions) {
  const auto n = positions.size();
  for (size_t i = 0; i != n; ++i) {
    positions[i].term_group = static_cast<uint32_t>(i);
  }
  const auto find = [&](uint32_t x) {
    return detail::slop::FindGroup(
      [&](uint32_t i) -> uint32_t& { return positions[i].term_group; }, x);
  };

  containers::FlatHashMap<bytes_view, uint32_t> first_owner;
  const auto add_term = [&](bytes_view term, uint32_t slot) {
    const auto [it, inserted] = first_owner.emplace(term, slot);
    if (!inserted) {
      const auto a = find(it->second);
      const auto b = find(slot);
      if (a != b) {
        positions[b].term_group = a;
      }
    }
  };

  uint32_t slot = 0;
  for (const auto& word : options) {
    switch (ByPhraseOptions::KindOf(word.part)) {
      case SlotKind::Term:
        add_term(ByPhraseOptions::TermOf(word.part), slot);
        break;
      case SlotKind::Set:
        for (const auto& term : std::get<TermSetOptions>(word.part).terms) {
          add_term(term, slot);
        }
        break;
      case SlotKind::Expansion:
        for (const auto& term : part_terms[slot]) {
          add_term(term, slot);
        }
        break;
    }
    ++slot;
  }

  for (size_t i = 0; i != n; ++i) {
    positions[i].term_group = find(static_cast<uint32_t>(i));
  }
}

QueryBuilder::ptr MakeTokenPhraseQuery(
  const SegmentView& segment, const PrepareContext& ctx,
  const TermReader& reader, const PhraseState& state,
  const ByPhraseOptions& options, const ColumnReader& column,
  std::vector<std::vector<bstring>> part_terms) {
  SDB_ASSERT(state.Slots() == options.size());
  const bool covered = absl::c_any_of(options, [](const auto& info) {
    return std::holds_alternative<ShingleOptions>(info.part);
  });
  auto stats = covered ? PhraseWordStats(options, reader)
                       : std::vector<PhraseWordStat>(options.size());
  std::vector<const PostingMeta*> word_metas(covered ? 0 : options.size());
  auto sub = ctx;
  sub.collector = nullptr;
  BooleanBuilder builder{segment, 0, kNoBoost, ScoreMergeType::Noop};
  containers::FlatHashSet<bytes_view> words;
  for (size_t slot = 0; const auto& info : options) {
    const auto begin = state.offsets[slot];
    const auto end = state.offsets[slot + 1];
    if (end - begin == 1) {
      const bool term = ByPhraseOptions::KindOf(info.part) == SlotKind::Term;
      if (term && !covered) {
        const auto& meta = state.metas[begin];
        stats[slot] = {.docs = meta.docs_count, .freq = meta.freq};
        word_metas[slot] = &meta;
      }
      if (!term || words.emplace(ByPhraseOptions::TermOf(info.part)).second) {
        builder.AddTerm(&reader, state.metas[begin], kNoBoost, Occur::Must, {});
      }
    } else {
      auto terms = std::make_unique<MultiTermQuery>(segment, kNoBoost,
                                                    ScoreMergeType::Noop);
      terms->State().Prepare(&reader);
      for (auto i = begin; i != end; ++i) {
        terms->State().Push(state.metas[i], kNoBoost);
      }
      builder.Add(MultiTermQuery::Finish(std::move(terms), sub), Occur::Must);
    }
    ++slot;
  }
  auto approx = builder.Finish();
  SDB_ASSERT(approx && !QueryBuilder::IsEmpty(*approx));
  auto query = std::make_unique<TokenPhraseQuery>(
    segment, reader, std::move(approx), options.tokenizer(), column, options,
    std::move(part_terms), stats, word_metas, ctx.boost);
  query->SetStats(ctx.Record());
  return query;
}

QueryBuilder::ptr PhrasePrepareSegment(const SegmentView& segment,
                                       const PrepareContext& ctx,
                                       irs::field_id field, DictRef dict,
                                       const ByPhraseOptions& options) {
  const auto phrase_size = options.size();
  auto* collector = ctx.collector
                      ? &irs::utils::downCast<SlotsCollector>(*ctx.collector)
                      : nullptr;
  const auto is_ord_empty = !collector || !collector->GetScorer();

  PhraseState state;
  const auto* reader = segment.Field(field, dict);
  state.reader = reader;
  const ColumnReader* column = nullptr;
  if (!detail::ResolvePhrase(reader, state.handles)) {
    if (!field_limits::valid(options.text()) || !reader) {
      return QueryBuilder::Empty();
    }
    column = segment.Column(options.text());
    if (!column) {
      return QueryBuilder::Empty();
    }
  }
  if (collector) {
    collector->Field(ctx.thread).Collect(*reader);
  }

  const auto counts = CountSlots(options);

  std::vector<field_visitor> expand_visitors;
  std::vector<field_visitor*> all_terms_visitors;
  std::vector<TopTermsVisitor> top_terms_visitors;
  std::vector<std::vector<bstring>> part_terms;
  if (counts.expanded != 0) {
    expand_visitors.reserve(counts.expanded);
    const GetVisitor get{options.word_separator()};
    for (const auto& word : options) {
      if (ByPhraseOptions::KindOf(word.part) != SlotKind::Expansion ||
          std::holds_alternative<AutomatonOptions>(word.part)) {
        continue;
      }
      auto& visitor = expand_visitors.emplace_back(std::visit(get, word.part));
      if (!visitor) {
        auto& opts = std::get<LevenshteinAutomatonOptions>(word.part);
        visitor = get.Words(LevenshteinAutomatonFilter::visitor(opts));
        all_terms_visitors.push_back(&visitor);
        top_terms_visitors.emplace_back(opts.max_terms);
      }
    }

    if (!all_terms_visitors.empty()) {
      auto it = top_terms_visitors.begin();
      for (auto* visitor : all_terms_visitors) {
        (*visitor)(segment, *reader, *it++);
      }
      it = top_terms_visitors.begin();
      for (auto* visitor : all_terms_visitors) {
        *visitor = it++->ToVisitor();
      }
    }

    if (options.slop() != 0 || column) {
      part_terms.resize(phrase_size);
    }
  }

  PhraseWords words;
  words.metas.reserve(counts.terms);
  words.positions.reserve(counts.terms);
  const bool boosted = counts.boosted && !is_ord_empty && !column;
  if (boosted) {
    words.boosts.reserve(counts.terms);
  }
  state.offsets.reserve(phrase_size + 1);
  state.offsets.emplace_back(0);

  auto terms = reader->iterator();
  auto expand = expand_visitors.begin();

  bool any_empty = false;
  size_t counter_idx = 0;
  size_t expanded_idx = 0;
  size_t slot = 0;
  for (const auto& word : options) {
    switch (ByPhraseOptions::KindOf(word.part)) {
      case SlotKind::Term: {
        if (terms->seek(ByPhraseOptions::TermOf(word.part))) {
          const auto& meta = terms->cookie();
          if (collector) {
            collector->Term(ctx.thread, counter_idx).Collect(meta);
          }
          words.metas.emplace_back(meta);
          words.positions.emplace_back(terms->positions());
          if (boosted) {
            words.boosts.emplace_back(kNoBoost);
          }
        }
        ++counter_idx;
      } break;
      case SlotKind::Set: {
        const auto& set = std::get<TermSetOptions>(word.part).terms;
        size_t i = 0;
        for (const auto& term : set) {
          if (terms->seek(term)) {
            const auto& meta = terms->cookie();
            if (collector) {
              collector->Term(ctx.thread, counter_idx + i).Collect(meta);
            }
            words.metas.emplace_back(meta);
            words.positions.emplace_back(terms->positions());
            if (boosted) {
              words.boosts.emplace_back(kNoBoost);
            }
          }
          ++i;
        }
        counter_idx += set.size();
      } break;
      case SlotKind::Expansion: {
        auto* const expanded =
          collector ? &irs::utils::downCast<ExpandedSlotsCollector>(*collector)
                         .Expanded(ctx.thread, expanded_idx)
                    : nullptr;
        const bool keeps_terms = !part_terms.empty();
        if (const auto* pattern = std::get_if<AutomatonOptions>(&word.part)) {
          const auto separator = options.word_separator();
          SplitWalk(ctx, *pattern, *reader, words,
                    [&](SeekTermIterator& matches, PhraseWords& found) {
                      if (!matches.next()) {
                        return;
                      }
                      PhraseTermVisitor visitor{found, expanded, boosted,
                                                keeps_terms};
                      WordTermsVisitor single{visitor, separator};
                      auto& out = separator.empty()
                                    ? static_cast<FilterVisitor&>(visitor)
                                    : single;
                      out.Prepare(segment, *reader, matches);
                      VisitTerms(matches, out);
                    });
        } else {
          PhraseTermVisitor visitor{words, expanded, boosted, keeps_terms};
          (*expand++)(segment, *reader, visitor);
        }
        if (keeps_terms) {
          part_terms[slot] = std::exchange(words.terms, {});
        }
        ++expanded_idx;
      } break;
    }
    state.offsets.emplace_back(static_cast<uint32_t>(words.metas.size()));
    any_empty |= state.offsets[slot] == state.offsets[slot + 1];
    if (any_empty && is_ord_empty) {
      return QueryBuilder::Empty();
    }
    ++slot;
  }
  if (any_empty) {
    return QueryBuilder::Empty();
  }

  state.metas = std::move(words.metas);
  state.positions = std::move(words.positions);
  if (absl::c_any_of(words.boosts,
                     [](score_t boost) { return boost != kNoBoost; })) {
    state.boosts = std::move(words.boosts);
  }

  if (column) {
    return MakeTokenPhraseQuery(segment, ctx, *reader, state, options, *column,
                                std::move(part_terms));
  }

  if (phrase_size == 1 && state.metas.size() == 1) {
    return MakeTermQuery(segment, state.reader, state.metas.front(), ctx.boost,
                         ctx.Record(), false, state.positions.front());
  }

  auto positions = MakePositions(options);
  if (options.slop() != 0) {
    ApplyTermGroups(options, part_terms, positions);
  }

  const auto boost = ctx.boost;
  if (state.Fixed()) {
    auto query = std::make_unique<FixedPhraseQuery>(
      segment, std::move(state), std::move(positions), boost, options.slop(),
      options.max_width());
    query->SetStats(ctx.Record());
    return query;
  }

  auto query = std::make_unique<VariadicPhraseQuery>(
    segment, std::move(state), std::move(positions), boost, options.slop(),
    options.max_width());
  query->SetStats(ctx.Record());
  query->client = ctx.client;
  return query;
}

}  // namespace

void ByPhraseOptions::CheckWidth() const {
  if (_max_width != 0) {
    return;
  }
  uint64_t width = 0;
  for (const auto& info : _phrase) {
    width += WidthOf(info);
  }
  if (width > pos_limits::max()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("phrase is too wide: its gaps add up to ", width,
                            " positions (at most ", pos_limits::max(), ")"),
                    ERR_HINT("Narrow the gaps: a column value holds at most ",
                             pos_limits::max(), " token positions."));
  }
}

uint64_t ByPhraseOptions::LeastWidth() const noexcept {
  uint64_t width = !_phrase.empty();
  for (const auto& info : _phrase) {
    width += info.offs_min;
  }
  return width;
}

void ByPhraseOptions::LimitWidth(PosAttr::value_t width) {
  const auto least = LeastWidth();
  if (width < least) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("maxwidth ", width,
              " is narrower than the phrase, which spans at least ", least,
              " positions"),
      ERR_HINT("Positions are counted after analysis: a removed stop word "
               "takes none, and a word split into several tokens takes one "
               "per token."));
  }
  const auto slack = width - least;
  bool exact = true;
  for (auto& info : _phrase) {
    info.offs_max = static_cast<PosAttr::value_t>(
      std::min<uint64_t>(info.offs_max, uint64_t{info.offs_min} + slack));
    exact &= info.offs_min == info.offs_max;
  }
  _max_width = exact ? 0 : width;
}

QueryBuilder::ptr ByPhrase::PrepareSegment(const SegmentView& segment,
                                           const PrepareContext& ctx) const {
  auto sub_ctx = ctx;
  sub_ctx.Boost(GetBoost());
  if (IsEmpty(field_id(), options())) {
    return QueryBuilder::Empty();
  }
  SDB_ASSERT(options().slop() == 0 || !options().HasIntervals(),
             "slop and intervals are mutually exclusive");
  SDB_ASSERT(options().slop() == 0 || options().max_width() == 0);
  return PhrasePrepareSegment(segment, sub_ctx, field_id(), dict(), options());
}

bool ByPhrase::Prefetch(const SegmentView& segment) const {
  const auto* reader = segment.Field(field_id());
  if (!reader) {
    return false;
  }
  bool fetching = false;
  for (const auto& info : options()) {
    if (ByPhraseOptions::KindOf(info.part) == SlotKind::Term) {
      fetching |= reader->Prefetch(ByPhraseOptions::TermOf(info.part));
    }
  }
  return fetching;
}

PrepareCollector::ptr ByPhrase::MakeCollectorImpl(const Scorer* scorer,
                                                  StatsArena& stats,
                                                  uint32_t threads) const {
  if (IsEmpty(field_id(), options())) {
    return nullptr;
  }
  const auto counts = CountSlots(options());
  if (counts.expanded == 0) {
    return std::make_unique<SlotsCollector>(scorer, counts.terms, stats,
                                            threads);
  }
  return std::make_unique<ExpandedSlotsCollector>(
    scorer, counts.terms, counts.expanded, stats, threads);
}

void ByPhrase::ExplainStats(const PrepareCollector* collector,
                            explain::StatsIndex& out) const {
  if (!collector) {
    return;
  }
  std::vector<bytes_view> terms;
  for (const auto& word : options()) {
    switch (ByPhraseOptions::KindOf(word.part)) {
      case SlotKind::Term:
        terms.push_back(ByPhraseOptions::TermOf(word.part));
        break;
      case SlotKind::Set:
        terms.append_range(std::get<TermSetOptions>(word.part).terms);
        break;
      case SlotKind::Expansion:
        break;
    }
  }
  collector->Describe(field_id(), [&](size_t i) { return terms[i]; }, out);
}

void ByPhrase::ExplainTerms(const SegmentView& segment,
                            explain::TermNames& out) const {
  for (const auto& word : options()) {
    PartFilter(field_id(), dict(), word.part, false)
      ->ExplainTerms(segment, out);
  }
}

Filter::ptr PartFilter(field_id field, DictRef dict,
                       ByPhraseOptions::PhrasePart part, bool max_synonyms) {
  return std::visit(
    [&]<typename Options>(Options& options) -> Filter::ptr {
      if constexpr (std::is_same_v<Options, TermSetOptions>) {
        if (options.terms.empty()) {
          return Filter::empty();
        }
        auto node = std::make_unique<BooleanFilter>();
        for (const auto& term : options.terms) {
          node->Add(TermClause{.field = field, .dict = dict, .term = term},
                    Occur::Should);
        }
        node->SetMinShouldMatch(1);
        if (max_synonyms) {
          node->SetMergeType(ScoreMergeType::Max);
        }
        return node;
      } else if constexpr (std::is_same_v<Options, ShingleOptions>) {
        auto node = std::make_unique<ByTerm>();
        *node->mutable_field_id() = field;
        *node->mutable_dict() = dict;
        node->mutable_options()->term = std::move(options.term);
        return node;
      } else {
        auto node = std::make_unique<typename Options::FilterType>();
        *node->mutable_field_id() = field;
        *node->mutable_dict() = dict;
        *node->mutable_options() = std::move(options);
        return node;
      }
    },
    part);
}

template<typename Options>
static ByPhraseOptions::PhrasePart PatternPart(const Options& options) {
  using PhrasePart = ByPhraseOptions::PhrasePart;
  bstring buf;
  return ExecutePattern(
    buf, options,
    [](bytes_view term) -> PhrasePart { return ByTermOptions{bstring{term}}; },
    [](bytes_view prefix) -> PhrasePart {
      return ByPrefixOptions{{bstring{prefix}}};
    },
    [&](bytes_view pattern) -> PhrasePart {
      return AutomatonOptions{pattern, PatternOf(options)};
    });
}

bool ByPhraseOptions::LowerParts() {
  bool changed = false;
  for (auto& info : _phrase) {
    if (const auto* t = std::get_if<TermSetOptions>(&info.part);
        t != nullptr && t->terms.size() == 1) {
      info.part = ByTermOptions{*t->terms.begin()};
      changed = true;
    } else if (const auto* w = std::get_if<ByWildcardOptions>(&info.part); w) {
      info.part = PatternPart(*w);
      changed = true;
    } else if (const auto* r = std::get_if<ByRegexpOptions>(&info.part); r) {
      info.part = PatternPart(*r);
      changed = true;
    } else if (const auto* e = std::get_if<ByEditDistanceOptions>(&info.part);
               e) {
      const auto max_terms = e->max_terms;
      info.part = ExecuteLevenshtein(
        e->max_distance, e->provider, e->with_transpositions, e->prefix,
        e->term, [] -> PhrasePart { return TermSetOptions{}; },
        [&] -> PhrasePart {
          bstring whole;
          whole.reserve(e->prefix.size() + e->term.size());
          whole += e->prefix;
          whole += e->term;
          if (e->starts_with) {
            return ByPrefixOptions{{std::move(whole)}};
          }
          return ByTermOptions{std::move(whole)};
        },
        [e, max_terms](const ParametricDescription& d, bytes_view prefix,
                       bytes_view term) -> PhrasePart {
          return LevenshteinAutomatonOptions{d,
                                             e->provider,
                                             e->with_transpositions,
                                             e->starts_with,
                                             e->unit,
                                             prefix,
                                             term,
                                             max_terms};
        });
      changed = true;
    }
  }
  if (_word_separator.empty()) {
    return changed;
  }
  std::shared_ptr<const RegexpAcceptor> words;
  for (auto& info : _phrase) {
    auto* automaton = std::get_if<AutomatonOptions>(&info.part);
    if (!automaton || !automaton->source) {
      continue;
    }
    auto pattern = automaton->source->Automaton();
    if (!pattern) {
      continue;
    }
    if (!words) {
      words = WordAcceptor(_word_separator);
      if (!words) {
        break;
      }
    }
    const std::shared_ptr<const RegexpAcceptor> parts[] = {std::move(pattern),
                                                           words};
    automaton->source = MakeJointSource(parts, nullptr);
    changed = true;
  }
  return changed;
}

}  // namespace irs
