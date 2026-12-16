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

#include "phrase_filter.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/str_format.h>

#include <algorithm>
#include <array>
#include <cstring>
#include <memory>
#include <span>
#include <string_view>

#include "iresearch/index/field_meta.hpp"
#include "iresearch/index/segment_reader.hpp"
#include "iresearch/index/segment_view.hpp"
#include "iresearch/search/detail/collectors.hpp"
#include "iresearch/search/detail/compiled_phrase.hpp"
#include "iresearch/search/detail/phrase_matcher.hpp"
#include "iresearch/search/detail/term_iterator.hpp"
#include "iresearch/search/detail/top_terms_selector.hpp"
#include "iresearch/search/filters/boolean_filter.hpp"
#include "iresearch/search/filters/filter_visitor.hpp"
#include "iresearch/search/filters/levenshtein_filter.hpp"
#include "iresearch/search/filters/prefix_filter.hpp"
#include "iresearch/search/filters/range_filter.hpp"
#include "iresearch/search/filters/term_filter.hpp"
#include "iresearch/search/filters/wildcard_filter.hpp"
#include "iresearch/search/queries/boolean_query.hpp"
#include "iresearch/search/queries/multiterm_query.hpp"
#include "iresearch/search/queries/phrase_query.hpp"
#include "iresearch/search/queries/phrase_state.hpp"
#include "iresearch/search/queries/prepared_state_visitor.hpp"
#include "iresearch/search/queries/term_query.hpp"
#include "iresearch/search/queries/token_phrase_query.hpp"
#include "iresearch/utils/down_cast.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"
#include "iresearch/utils/regexp_acceptor.hpp"
#include "iresearch/utils/system_compiler.hpp"
#include "iresearch/utils/type_limits.hpp"
#include "iresearch/utils/utf8_utils.hpp"
#include "iresearch/utils/wildcard_utils.hpp"

namespace irs {
namespace {

struct TopTerms {
  static bytes_view Term(const TopTerm<score_t>* term) noexcept {
    return term->term;
  }
  static score_t Boost(const TopTerm<score_t>* term) noexcept {
    return term->key;
  }
};

void VisitTopTerms(const SegmentView& segment, const TermReader& field,
                   std::span<const TopTerm<score_t>* const> terms,
                   FilterVisitor& visitor, ArenaAllocator& arena) {
  SeekTermsIterator<const TopTerm<score_t>* const*, TopTerms> itr{
    arena, field, terms.data(), terms.data() + terms.size()};
  visitor.Prepare(segment, field, itr.GetImpl());
  if (!itr.next()) {
    return;
  }
  VisitTerms(itr, visitor);
}

struct TopTermsVisitor final : FilterVisitor {
  TopTermsVisitor(size_t size, ArenaAllocator& arena)
    : _impl{size, arena}, _size{size} {
    SDB_ASSERT(size);
  }

  void Prepare(const SegmentView& segment, const TermReader& field,
               TermIterator& terms) final {
    _impl.Prepare(segment, field, terms);
  }

  bool Visit(score_t boost) final {
    _impl.Visit(boost);
    return true;
  }

  field_visitor ToVisitor(ArenaAllocator& arena) {
    const std::span terms = arena.Span<const TopTerm<score_t>*>(_size);
    size_t count = 0;
    _impl.Visit([&](const TopTerm<score_t>& term) {
      SDB_ASSERT(count < terms.size());
      terms[count++] = &term;
    });
    const auto sorted = terms.first(count);
    absl::c_sort(sorted,
                 [](const TopTerm<score_t>* lhs, const TopTerm<score_t>* rhs) {
                   return lhs->term < rhs->term;
                 });
    return [sorted, arena = &arena](const SegmentView& segment,
                                    const TermReader& field,
                                    FilterVisitor& visitor) {
      return VisitTopTerms(segment, field, sorted, visitor, *arena);
    };
  }

 private:
  TopTermsSelector<TopTerm<score_t>> _impl;
  size_t _size;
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

std::shared_ptr<const RegexpAcceptor> WordAcceptor(bytes_view separator,
                                                   TrackedAllocator<> alloc) {
  if (separator.empty()) {
    return nullptr;
  }
  const auto* it = separator.data();
  const auto* end = it + separator.size();
  const auto cp = utf8_utils::ToChar32(it, end);
  if (cp == utf8_utils::kInvalidChar32 || it != end) {
    return nullptr;
  }
  std::array<char, 32> pattern;
  const auto size =
    absl::SNPrintF(pattern.data(), pattern.size(), "[^\\x{%x}]*", cp);
  SDB_ASSERT(size > 0 && static_cast<size_t>(size) < pattern.size());
  auto acceptor =
    PatternCache::Instance().Get(ViewCast<byte_type>(std::string_view{
                                   pattern.data(), static_cast<size_t>(size)}),
                                 PatternKind::RegexpPerl, alloc);
  return acceptor->ok() ? std::move(acceptor) : nullptr;
}

template<typename Bounds>
class WordIterator final : public SeekFirstTermIterator<WordIterator<Bounds>> {
  using Base = SeekFirstTermIterator<WordIterator<Bounds>>;
  using Base::_impl;

 public:
  WordIterator(ArenaAllocator& arena, const TermReader& reader, Bounds bounds,
               bytes_view separator)
    : Base{reader.iterator(arena)},
      _bounds{bounds},
      _separator{separator},
      _upper{TrackedAllocator<byte_type>{arena.Account()}} {}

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
  TrackedBstring _upper;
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
    if (_terms->value().find(_separator) != bytes_view::npos) {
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
  ArenaAllocator* arena = nullptr;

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
    return [bounds, separator = separator, arena = arena](
             const SegmentView& segment, const TermReader& field,
             FilterVisitor& visitor) {
      WordIterator<Bounds> terms{*arena, field, bounds, separator};
      if (!terms.next()) {
        return;
      }
      visitor.Prepare(segment, field, terms.GetImpl());
      VisitTerms(terms, visitor);
    };
  }

  field_visitor operator()(const ByPrefixOptions& options) const {
    if (!separator.empty()) {
      return WordWalk(PrefixBounds{options.term});
    }
    return [&, arena = arena](const SegmentView& segment,
                              const TermReader& field, FilterVisitor& visitor) {
      return ByPrefix::visit(segment, field, options, visitor, *arena);
    };
  }
  field_visitor operator()(const auto&) const { SDB_UNREACHABLE(); }

  field_visitor operator()(const AutomatonOptions& options) const {
    SDB_ASSERT(options.source);
    return Words(AutomatonFilter::visitor(options.source, *arena));
  }

  field_visitor operator()(const LevenshteinAutomatonOptions& options) const {
    if (options.max_terms != 0) {
      return {};
    }
    return Words(LevenshteinAutomatonFilter::visitor(options, *arena));
  }

  field_visitor operator()(const ByRangeOptions& options) const {
    if (!separator.empty()) {
      return WordWalk(RangeBounds{&options.range});
    }
    return [&, arena = arena](const SegmentView& segment,
                              const TermReader& field, FilterVisitor& visitor) {
      return ByRange::visit(segment, field, options, visitor, *arena);
    };
  }
};

struct PhraseTerms {
  explicit PhraseTerms(ArenaAllocator& arena) noexcept
    : metas{arena}, boosts{arena} {}

  ArenaAppender<PostingMeta> metas;
  ArenaAppender<score_t> boosts;
};

struct VisitedTerms {
  ArenaAppender<duckdb::string_t>* terms = nullptr;
  ArenaAllocator* bytes = nullptr;
};

class PhraseTermVisitor final : public FilterVisitor,
                                private util::Noncopyable {
 public:
  PhraseTermVisitor(PhraseTerms& state, bool boosted) noexcept
    : _state(state), _boosted{boosted} {}

  void Prepare(const SegmentView&, const TermReader&,
               TermIterator& terms) noexcept final {
    _terms = &terms;
  }

  bool Visit(score_t boost) final {
    SDB_ASSERT(_terms);

    boost = std::max(0.f, boost);

    const auto& meta = _terms->cookie();
    const auto term = _terms->value();
    if (_expanded) {
      _expanded->CollectExpanded(_thread, _slot, term, meta);
    }
    _has_boosts |= (boost != kNoBoost);

    if (_visited.terms) {
      _visited.terms->push_back(ArenaString(*_visited.bytes, term));
    }
    _state.metas.emplace_back(meta);
    if (_boosted) {
      _state.boosts.emplace_back(boost);
    }
    return true;
  }

  void Reset(ExpandedSlotsCollector* expanded, uint32_t thread, size_t slot,
             VisitedTerms visited) noexcept {
    _terms = nullptr;
    _expanded = expanded;
    _thread = thread;
    _slot = slot;
    _visited = visited;
  }

  bool HasBoosts() const noexcept { return _has_boosts; }

 private:
  PhraseTerms& _state;
  ExpandedSlotsCollector* _expanded = nullptr;
  uint32_t _thread = 0;
  size_t _slot = 0;
  VisitedTerms _visited;
  TermIterator* _terms = nullptr;
  bool _boosted;
  bool _has_boosts = false;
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

PhraseQuery::Positions MakePositions(QueryMemory& memory,
                                     const ByPhraseOptions& options) {
  PhraseQuery::Positions positions{memory, options.size()};
  auto position = positions.begin();
  PosAttr::value_t look_back = 0;
  for (const auto& word : options) {
    position->offs_max = word.offs_max;
    position->offs_min = word.offs_min;
    position->lead_offset = look_back += ByPhraseOptions::WidthOf(word);
    SDB_ASSERT(look_back <= pos_limits::max());
    ++position;
  }
  return positions;
}

void ApplyTermGroups(const ByPhraseOptions& options, ExpandedTerms part_terms,
                     std::span<TermInterval> positions,
                     ArenaAllocator& scratch) {
  const auto n = positions.size();
  for (size_t i = 0; i != n; ++i) {
    positions[i].term_group = static_cast<uint32_t>(i);
  }
  const auto find = [&](uint32_t x) {
    return detail::slop::FindGroup(
      [&](uint32_t i) -> uint32_t& { return positions[i].term_group; }, x);
  };

  ArenaFlatHashMap<bytes_view, uint32_t> first_owner{scratch};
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
          add_term(term.AsBytesView(), slot);
        }
        break;
      case SlotKind::Expansion:
        for (const auto& term : part_terms[slot]) {
          add_term(term.AsBytesView(), slot);
        }
        break;
    }
    ++slot;
  }

  for (size_t i = 0; i != n; ++i) {
    positions[i].term_group = find(static_cast<uint32_t>(i));
  }
}

template<typename T>
std::span<T> Zeroed(ArenaAllocator& arena, size_t n) {
  const std::span values = arena.Span<T>(n);
  absl::c_fill(values, T{});
  return values;
}

QueryBuilder::ptr MakeTokenPhraseQuery(const SegmentView& segment,
                                       const PrepareContext& ctx,
                                       const TermReader& reader,
                                       const PhraseState& state,
                                       const ByPhraseOptions& options,
                                       const ColumnReader& column,
                                       ExpandedTerms part_terms) {
  SDB_ASSERT(state.Slots() == options.size());
  const bool covered = absl::c_any_of(options, [](const auto& info) {
    return std::holds_alternative<ShingleOptions>(info.part);
  });
  auto& memory = ctx.memory;
  auto scratch = ArenaAllocator{memory.Account()};
  const auto stats = covered ? PhraseWordStats(scratch, options, reader)
                             : Zeroed<PhraseWordStat>(scratch, options.size());
  const auto word_metas =
    Zeroed<const PostingMeta*>(scratch, covered ? 0 : options.size());
  auto sub = ctx;
  sub.collector = nullptr;
  BooleanBuilder builder{memory, segment, 0, kNoBoost, ScoreMergeType::Noop};
  ArenaFlatHashSet<bytes_view> words{scratch};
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
      auto terms = MakeArenaUnique<MultiTermQuery>(
        memory, memory, segment, kNoBoost, ScoreMergeType::Noop);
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
  auto query = MakeArenaUnique<TokenPhraseQuery>(
    memory, segment, reader, std::move(approx), options.tokenizer(), column,
    options, part_terms, stats, word_metas, ctx.boost, memory);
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
      return QueryBuilder::Empty(ctx.memory);
    }
    column = segment.Column(options.text());
    if (!column) {
      return QueryBuilder::Empty(ctx.memory);
    }
  }
  if (collector) {
    collector->Field(ctx.thread).Collect(*reader);
  }

  const auto counts = CountSlots(options);

  auto scratch = ArenaAllocator{ctx.memory.Account()};
  ArenaVector<field_visitor> expand_visitors{scratch};
  ArenaVector<TopTermsVisitor> top_terms_visitors{scratch};
  std::span<std::span<const duckdb::string_t>> part_terms;
  if (counts.expanded != 0) {
    expand_visitors.reserve(counts.expanded);
    top_terms_visitors.reserve(counts.expanded);
    const std::span all_terms_visitors =
      scratch.Span<field_visitor*>(counts.expanded);
    const GetVisitor get{.separator = options.word_separator(),
                         .arena = &scratch};
    for (const auto& word : options) {
      if (ByPhraseOptions::KindOf(word.part) != SlotKind::Expansion) {
        continue;
      }
      auto& visitor = expand_visitors.emplace_back(std::visit(get, word.part));
      if (!visitor) {
        auto& opts = std::get<LevenshteinAutomatonOptions>(word.part);
        visitor = get.Words(LevenshteinAutomatonFilter::visitor(opts, scratch));
        all_terms_visitors[top_terms_visitors.size()] = &visitor;
        top_terms_visitors.emplace_back(opts.max_terms, scratch);
      }
    }

    for (size_t i = 0; i != top_terms_visitors.size(); ++i) {
      (*all_terms_visitors[i])(segment, *reader, top_terms_visitors[i]);
    }
    for (size_t i = 0; i != top_terms_visitors.size(); ++i) {
      *all_terms_visitors[i] = top_terms_visitors[i].ToVisitor(scratch);
    }

    if (options.slop() != 0 || column) {
      part_terms = scratch.Span<std::span<const duckdb::string_t>>(phrase_size);
      absl::c_fill(part_terms, std::span<const duckdb::string_t>{});
    }
  }

  const bool boosted = counts.boosted && !is_ord_empty && !column;
  ArenaAllocator& state_arena = column ? scratch : ctx.memory;
  PhraseTerms collected{state_arena};
  collected.metas.reserve(counts.terms);
  if (boosted) {
    collected.boosts.reserve(counts.terms);
  }
  const std::span offsets = state_arena.Span<uint32_t>(phrase_size + 1);
  offsets[0] = 0;
  ArenaAppender<duckdb::string_t> visited{scratch};
  auto& visited_bytes = column ? ctx.memory : scratch;

  PhraseTermVisitor ptv{collected, boosted};
  auto terms = reader->iterator(scratch);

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
          collected.metas.emplace_back(meta);
          if (boosted) {
            collected.boosts.emplace_back(kNoBoost);
          }
        }
        ++counter_idx;
      } break;
      case SlotKind::Set: {
        const auto& set = std::get<TermSetOptions>(word.part).terms;
        size_t i = 0;
        for (const auto& term : set) {
          if (terms->seek(term.AsBytesView())) {
            const auto& meta = terms->cookie();
            if (collector) {
              collector->Term(ctx.thread, counter_idx + i).Collect(meta);
            }
            collected.metas.emplace_back(meta);
            if (boosted) {
              collected.boosts.emplace_back(kNoBoost);
            }
          }
          ++i;
        }
        counter_idx += set.size();
      } break;
      case SlotKind::Expansion: {
        ptv.Reset(collector
                    ? &irs::utils::downCast<ExpandedSlotsCollector>(*collector)
                    : nullptr,
                  ctx.thread, expanded_idx,
                  part_terms.empty()
                    ? VisitedTerms{}
                    : VisitedTerms{.terms = &visited, .bytes = &visited_bytes});
        expand_visitors[expanded_idx](segment, *reader, ptv);
        if (!part_terms.empty()) {
          part_terms[slot] = visited.Finish();
        }
        ++expanded_idx;
      } break;
    }
    offsets[slot + 1] = static_cast<uint32_t>(collected.metas.size());
    any_empty |= offsets[slot] == offsets[slot + 1];
    if (any_empty && is_ord_empty) {
      return QueryBuilder::Empty(ctx.memory);
    }
    ++slot;
  }
  if (any_empty) {
    return QueryBuilder::Empty(ctx.memory);
  }

  state.metas = collected.metas.View();
  if (ptv.HasBoosts()) {
    state.boosts = collected.boosts.View();
  }
  state.offsets = offsets;

  if (column) {
    return MakeTokenPhraseQuery(segment, ctx, *reader, state, options, *column,
                                part_terms);
  }

  if (phrase_size == 1 && state.metas.size() == 1) {
    return MakeTermQuery(ctx.memory, segment, state.reader, state.metas.front(),
                         ctx.boost, ctx.Record());
  }

  auto positions = MakePositions(ctx.memory, options);
  if (options.slop() != 0) {
    ApplyTermGroups(options, part_terms, positions, scratch);
  }

  const auto boost = ctx.boost;
  if (state.Fixed()) {
    auto query = MakeArenaUnique<FixedPhraseQuery>(
      ctx.memory, segment, state, std::move(positions), boost, options.slop());
    query->SetStats(ctx.Record());
    return query;
  }

  auto query = MakeArenaUnique<VariadicPhraseQuery>(
    ctx.memory, segment, state, std::move(positions), boost, options.slop());
  query->SetStats(ctx.Record());
  return query;
}

}  // namespace

void ByPhraseOptions::CheckWidth() const {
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

QueryBuilder::ptr ByPhrase::PrepareSegment(const SegmentView& segment,
                                           const PrepareContext& ctx) const {
  auto sub_ctx = ctx;
  sub_ctx.Boost(GetBoost());
  if (IsEmpty(field_id(), options())) {
    return QueryBuilder::Empty(ctx.memory);
  }
  SDB_ASSERT(options().slop() == 0 || !options().HasIntervals(),
             "slop and intervals are mutually exclusive");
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
    return MakeArenaUnique<SlotsCollector>(stats.Arena(), scorer, counts.terms,
                                           stats, threads);
  }
  return MakeArenaUnique<ExpandedSlotsCollector>(
    stats.Arena(), scorer, counts.terms, counts.expanded, stats, threads);
}

void ByPhrase::ExplainStats(const PrepareCollector* collector,
                            explain::StatsIndex& out) const {
  if (collector == nullptr) {
    return;
  }
  ArenaAllocator local{out.Arena().Account()};
  ArenaAppender<bytes_view> terms{local};
  for (const auto& word : options()) {
    switch (ByPhraseOptions::KindOf(word.part)) {
      case SlotKind::Term:
        terms.push_back(ByPhraseOptions::TermOf(word.part));
        break;
      case SlotKind::Set:
        for (const auto& term : std::get<TermSetOptions>(word.part).terms) {
          terms.push_back(term.AsBytesView());
        }
        break;
      case SlotKind::Expansion:
        break;
    }
  }
  const auto words = terms.Finish();
  collector->Describe(field_id(), [&](size_t i) { return words[i]; }, out);
}

void ByPhrase::ExplainTerms(const SegmentView& segment,
                            explain::TermNames& out) const {
  for (const auto& word : options()) {
    PartFilter(get_allocator(), field_id(), dict(), word.part, false)
      ->ExplainTerms(segment, out);
  }
}

Filter::ptr PartFilter(TrackedAllocator<> alloc, field_id field, DictRef dict,
                       ByPhraseOptions::PhrasePart part, bool max_synonyms) {
  return std::visit(
    [&]<typename Options>(Options& options) -> Filter::ptr {
      if constexpr (std::is_same_v<Options, TermSetOptions>) {
        if (options.terms.empty()) {
          return MakeTrackedObject<Empty>(alloc);
        }
        auto node = MakeTrackedObject<BooleanFilter>(alloc);
        for (size_t i = 0; i != options.terms.size(); ++i) {
          node->Add(TermClause{.field = field, .dict = dict},
                    options.terms.Take(i), Occur::Should);
        }
        node->SetMinShouldMatch(1);
        if (max_synonyms) {
          node->SetMergeType(ScoreMergeType::Max);
        }
        return node;
      } else if constexpr (std::is_same_v<Options, ShingleOptions>) {
        auto node = MakeTrackedObject<ByTerm>(alloc);
        *node->mutable_field_id() = field;
        *node->mutable_dict() = dict;
        node->mutable_options()->term = std::move(options.term);
        return node;
      } else {
        auto node = MakeTrackedObject<typename Options::FilterType>(alloc);
        *node->mutable_field_id() = field;
        *node->mutable_dict() = dict;
        *node->mutable_options() = std::move(options);
        return node;
      }
    },
    part);
}

bool ByPhraseOptions::LowerParts() {
  bool changed = false;
  const auto alloc = get_allocator();
  const TrackedAllocator<byte_type> bytes{alloc};
  for (auto& info : _phrase) {
    if (auto* t = std::get_if<TermSetOptions>(&info.part);
        t != nullptr && t->terms.size() == 1) {
      auto term = t->terms.Take(0);
      ByTermOptions lowered{alloc};
      lowered.term = std::move(term);
      info.part = std::move(lowered);
      changed = true;
    } else if (const auto* w = std::get_if<ByWildcardOptions>(&info.part); w) {
      TrackedBstring buf{bytes};
      info.part = ExecuteWildcard(
        buf, bytes_view{w->term}, w->bytes,
        [&](bytes_view term) -> PhrasePart { return TermOptions(alloc, term); },
        [&](bytes_view prefix) -> PhrasePart {
          ByPrefixOptions lowered{alloc};
          lowered.term.assign(prefix);
          return lowered;
        },
        [&, kind = WildcardPattern(w->bytes)](bytes_view term) -> PhrasePart {
          return AutomatonOptions{alloc, term, kind};
        });
      changed = true;
    } else if (const auto* r = std::get_if<ByRegexpOptions>(&info.part); r) {
      TrackedBstring buf{bytes};
      const auto kind = RegexpPattern(r->syntax, r->bytes);
      info.part = ExecuteRegexp(
        buf, bytes_view{r->pattern}, r->syntax,
        [&](bytes_view term) -> PhrasePart { return TermOptions(alloc, term); },
        [&](bytes_view prefix) -> PhrasePart {
          ByPrefixOptions lowered{alloc};
          lowered.term.assign(prefix);
          return lowered;
        },
        [&, kind](bytes_view pattern) -> PhrasePart {
          return AutomatonOptions{alloc, pattern, kind};
        });
      changed = true;
    } else if (const auto* e = std::get_if<ByEditDistanceOptions>(&info.part);
               e) {
      const auto max_terms = e->max_terms;
      info.part = ExecuteLevenshtein(
        e->max_distance, e->provider, e->with_transpositions, e->prefix,
        e->term, [&] -> PhrasePart { return TermSetOptions{alloc}; },
        [&] -> PhrasePart {
          if (e->starts_with) {
            ByPrefixOptions whole{alloc};
            whole.term.reserve(e->prefix.size() + e->term.size());
            whole.term += e->prefix;
            whole.term += e->term;
            return whole;
          }
          ByTermOptions whole{alloc};
          auto* out = whole.term.Extend(e->prefix.size() + e->term.size());
          std::memcpy(out, e->prefix.data(), e->prefix.size());
          std::memcpy(out + e->prefix.size(), e->term.data(), e->term.size());
          return whole;
        },
        [&, e, max_terms](const ParametricDescription& d, bytes_view prefix,
                          bytes_view term) -> PhrasePart {
          return LevenshteinAutomatonOptions{
            alloc,          d,        e->provider, e->with_transpositions,
            e->starts_with, e->bytes, prefix,      term,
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
      words = WordAcceptor(_word_separator, alloc);
      if (!words) {
        break;
      }
    }
    const std::shared_ptr<const RegexpAcceptor> parts[] = {std::move(pattern),
                                                           words};
    automaton->source = MakeJointSource(parts, nullptr, alloc);
    changed = true;
  }
  return changed;
}

}  // namespace irs
