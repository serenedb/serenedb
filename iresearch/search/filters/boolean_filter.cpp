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

#include "boolean_filter.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <array>
#include <utility>
#include <vector>

#include "iresearch/formats/posting/doc_input.hpp"
#include "iresearch/search/detail/bitset_build.hpp"
#include "iresearch/search/filters/all_filter.hpp"
#include "iresearch/search/filters/query_profile.hpp"
#include "iresearch/search/filters/term_filter.hpp"
#include "iresearch/search/queries/boolean_query.hpp"
#include "iresearch/utils/containers/fixed.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace irs {
namespace {

template<typename OnTerms, typename OnFilter>
void WalkClauses(const BooleanFilter& node, OnTerms on_terms,
                 OnFilter on_filter) {
  for (const auto occur : kAllOccur) {
    const auto terms = node.Terms(occur);
    for (size_t begin = 0; begin != terms.size();) {
      size_t end = begin + 1;
      while (end != terms.size() && SameField(terms[end], terms[begin]) &&
             terms[end].scorer == terms[begin].scorer) {
        ++end;
      }
      on_terms(terms.subspan(begin, end - begin), occur);
      begin = end;
    }
    for (const auto& filter : node.Filters(occur)) {
      on_filter(*filter, occur);
    }
  }
}

const Scorer* ClauseScorer(const Scorer* scorer, const Scorer* own) {
  const auto* winner = ResolveScorer(own, scorer);
  return IsUnscored(*winner) ? nullptr : winner;
}

class AllOfPredicate final : public TermPredicate {
 public:
  explicit AllOfPredicate(std::vector<TermPredicate::ptr>&& preds) noexcept
    : _preds{preds.size(), [&](TermPredicate::ptr& slot, size_t i) noexcept {
               slot = std::move(preds[i]);
             }} {}

  bool Accepts(bytes_view term) const final {
    return absl::c_all_of(_preds,
                          [&](const auto& p) { return p->Accepts(term); });
  }

 private:
  containers::Fixed<TermPredicate::ptr> _preds;
};

class MinMatchPredicate final : public TermPredicate {
 public:
  MinMatchPredicate(std::vector<TermPredicate::ptr>&& preds,
                    size_t min_match) noexcept
    : _preds{preds.size(),
             [&](TermPredicate::ptr& slot, size_t i) noexcept {
               slot = std::move(preds[i]);
             }},
      _min_match{min_match} {}

  bool Accepts(bytes_view term) const final {
    size_t matched = 0;
    for (const auto& p : _preds) {
      if (p->Accepts(term) && ++matched == _min_match) {
        return true;
      }
    }
    return false;
  }

 private:
  containers::Fixed<TermPredicate::ptr> _preds;
  size_t _min_match;
};

class NegatedPredicate final : public TermPredicate {
 public:
  explicit NegatedPredicate(TermPredicate::ptr pred) noexcept
    : _pred{std::move(pred)} {}

  bool Accepts(bytes_view term) const final { return !_pred->Accepts(term); }

 private:
  TermPredicate::ptr _pred;
};

class TermsIterator : public WrappedTermIterator {
 public:
  TermsIterator(const TermReader& reader, std::span<const TermClause> terms)
    : WrappedTermIterator{reader.iterator()}, _terms{terms} {}

  bool next() final {
    for (; _next != _terms.size(); ++_next) {
      if (_impl->seek(_terms[_next].term)) {
        ++_next;
        return true;
      }
    }
    return false;
  }

 private:
  std::span<const TermClause> _terms;
  size_t _next = 0;
};

bool SingleField(std::span<const TermClause> terms) noexcept {
  return absl::c_all_of(terms, [&](const TermClause& clause) noexcept {
    return SameField(clause, terms.front());
  });
}

TermPredicate::ptr CombinePredicates(std::vector<TermPredicate::ptr>&& preds) {
  if (preds.empty()) {
    return nullptr;
  }
  if (preds.size() == 1) {
    return std::move(preds.front());
  }
  return std::make_unique<AllOfPredicate>(std::move(preds));
}

class TermSetPredicate final : public TermPredicate {
 public:
  explicit TermSetPredicate(std::span<const TermClause> terms) noexcept
    : _terms{terms} {}

  bool Accepts(bytes_view term) const final {
    const auto it =
      std::lower_bound(_terms.begin(), _terms.end(), term,
                       [](const TermClause& lhs, bytes_view rhs) noexcept {
                         return bytes_view{lhs.term} < rhs;
                       });
    return it != _terms.end() && bytes_view{it->term} == term;
  }

 private:
  std::span<const TermClause> _terms;
};

bool CompileBucketInto(const Clauses& clauses,
                       std::vector<TermPredicate::ptr>& preds,
                       bool fuse_terms) {
  if (fuse_terms && clauses.terms.size() > 1 && SingleField(clauses.terms)) {
    preds.push_back(std::make_unique<TermSetPredicate>(clauses.terms));
  } else {
    for (const auto& term : clauses.terms) {
      preds.push_back(MakeTermPredicate(TermAcceptor{term.term}));
    }
  }
  return absl::c_all_of(clauses.filters, [&](const auto& filter) {
    auto pred = filter->CompileTermPredicate();
    if (!pred) {
      return false;
    }
    preds.push_back(std::move(pred));
    return true;
  });
}

}  // namespace

void BooleanFilter::Add(TermClause clause, Occur occur) {
  auto& terms = Bucket(occur).terms;
  constexpr TermClauseLess kLess{};
  if (occur == Occur::MustNot) {
    clause.scorer = nullptr;
    clause.boost = kNoBoost;
    const auto it = absl::c_lower_bound(terms, clause, kLess);
    if (it != terms.end() && !kLess(clause, *it)) {
      return;
    }
    terms.insert(it, std::move(clause));
    return;
  }
  terms.insert(absl::c_upper_bound(terms, clause, kLess), std::move(clause));
}

void BooleanFilter::Add(Filter::ptr filter, Occur occur) {
  SDB_ASSERT(filter);
  if (filter->type() == irs::Type<ByTerm>::id()) {
    auto& term = irs::utils::downCast<ByTerm>(*filter);
    Add(TermClause{.field = term.field_id(),
                   .dict = term.dict(),
                   .scorer = term.GetScorer(),
                   .term = std::move(term.mutable_options()->term),
                   .boost = term.GetBoost()},
        occur);
    return;
  }
  if (occur == Occur::MustNot) {
    filter->SetScorer(nullptr);
    filter->SetBoost(kNoBoost);
  }
  Bucket(occur).filters.emplace_back(std::move(filter));
}

void BooleanFilter::SetMinShouldMatch(uint32_t value) noexcept {
  SDB_ASSERT(value <= _should.size());
  SDB_ASSERT(value != 0 || !_must.empty() || _should.empty());
  _min_should_match = value;
}

TermPredicate::ptr BooleanFilter::CompileTermPredicate() const {
  if (_must.empty() && _should.empty() && _must_not.empty()) {
    return nullptr;
  }

  std::vector<TermPredicate::ptr> preds;
  preds.reserve(_must.size() + _must_not.size() + 1);

  if (!CompileBucketInto(_must, preds, false)) {
    return nullptr;
  }

  std::vector<TermPredicate::ptr> excluded;
  excluded.reserve(_must_not.size());
  if (!CompileBucketInto(_must_not, excluded, true)) {
    return nullptr;
  }
  for (auto& pred : excluded) {
    preds.push_back(std::make_unique<NegatedPredicate>(std::move(pred)));
  }

  if (!_should.empty()) {
    if (_min_should_match == 0 || _min_should_match > _should.size()) {
      return nullptr;
    }
    std::vector<TermPredicate::ptr> optional;
    optional.reserve(_should.size());
    if (!CompileBucketInto(_should, optional, _min_should_match == 1)) {
      return nullptr;
    }
    if (optional.size() == 1) {
      preds.push_back(std::move(optional.front()));
    } else {
      preds.push_back(std::make_unique<MinMatchPredicate>(std::move(optional),
                                                          _min_should_match));
    }
  }

  return CombinePredicates(std::move(preds));
}

TermIterator::ptr BooleanFilter::CompileTermIterator(
  const TermReader& reader) const {
  if (_must.empty() && _must_not.empty() && _min_should_match == 1 &&
      _should.filters.empty() && !_should.terms.empty() &&
      SingleField(_should.terms)) {
    return memory::make_managed<TermsIterator>(reader, _should.terms);
  }
  if (_must.empty() || !_should.empty()) {
    return Filter::CompileTermIterator(reader);
  }
  std::vector<TermPredicate::ptr> preds;
  preds.reserve(_must.size() + _must_not.size());
  TermIterator::ptr lead;
  std::span<const Filter::ptr> rest{_must.filters};
  if (!_must.terms.empty()) {
    const std::span terms{_must.terms};
    lead = memory::make_managed<TermsIterator>(reader, terms.first(1));
    for (const auto& term : terms.subspan(1)) {
      preds.push_back(MakeTermPredicate(TermAcceptor{term.term}));
    }
  } else {
    lead = _must.filters.front()->CompileTermIterator(reader);
    rest = rest.subspan(1);
  }
  if (!lead) {
    return Filter::CompileTermIterator(reader);
  }
  for (const auto& child : rest) {
    auto pred = child->CompileTermPredicate();
    if (!pred) {
      return Filter::CompileTermIterator(reader);
    }
    preds.push_back(std::move(pred));
  }
  for (const auto& term : _must_not.terms) {
    preds.push_back(std::make_unique<NegatedPredicate>(
      MakeTermPredicate(TermAcceptor{term.term})));
  }
  for (const auto& child : _must_not.filters) {
    auto pred = child->CompileTermPredicate();
    if (!pred) {
      return Filter::CompileTermIterator(reader);
    }
    preds.push_back(std::make_unique<NegatedPredicate>(std::move(pred)));
  }
  auto predicate = CombinePredicates(std::move(preds));
  if (!predicate) {
    return lead;
  }
  return memory::make_managed<FilteredTermIterator>(std::move(lead),
                                                    std::move(predicate));
}

bool BooleanFilter::Valid() const noexcept {
  if (_must.empty() && _should.empty() && _must_not.empty()) {
    return false;
  }
  if (_min_should_match > _should.size()) {
    return false;
  }
  return !_must.empty() || _should.empty() || _min_should_match >= 1;
}

bool BooleanFilter::equals(const Filter& rhs) const noexcept {
  if (!Filter::equals(rhs)) {
    return false;
  }
  const auto& typed_rhs = irs::utils::downCast<BooleanFilter>(rhs);
  if (_min_should_match != typed_rhs._min_should_match ||
      _merge_type != typed_rhs._merge_type) {
    return false;
  }
  const auto same = [](const Filter::ptr& lhs, const Filter::ptr& rhs) {
    return (lhs == nullptr) == (rhs == nullptr) && (!lhs || *lhs == *rhs);
  };
  return absl::c_all_of(kAllOccur, [&](Occur occur) {
    const auto& lhs = Bucket(occur);
    const auto& other = typed_rhs.Bucket(occur);
    return lhs.terms == other.terms &&
           absl::c_equal(lhs.filters, other.filters, same);
  });
}

PrepareCollector::ptr BooleanFilter::MakeCollectorImpl(const Scorer* scorer,
                                                       StatsArena& stats,
                                                       uint32_t threads) const {
  auto compound = std::make_unique<CompoundCollector>(scorer);
  WalkClauses(
    *this,
    [&](std::span<const TermClause> run, Occur occur) {
      const auto* const own = ClauseScorer(scorer, run.front().scorer);
      if (occur == Occur::MustNot || own == nullptr) {
        compound->Add(nullptr);
        return;
      }
      compound->Add(
        std::make_unique<ByTermsCollector>(own, run.size(), stats, threads));
    },
    [&](const Filter& filter, Occur occur) {
      compound->Add(occur == Occur::MustNot
                      ? nullptr
                      : filter.MakeCollector(*scorer, stats, threads));
    });
  return compound;
}

void BooleanFilter::ExplainStats(const PrepareCollector* collector,
                                 explain::StatsIndex& out) const {
  if (collector == nullptr) {
    return;
  }
  const auto& compound = utils::downCast<CompoundCollector>(*collector);
  size_t idx = 0;
  WalkClauses(
    *this,
    [&](std::span<const TermClause> run, Occur) {
      if (const auto* child = compound.Child(idx++)) {
        child->Describe(
          run.front().field, [&](size_t i) { return bytes_view{run[i].term}; },
          out);
      }
    },
    [&](const Filter& filter, Occur) {
      filter.ExplainStats(compound.Child(idx++), out);
    });
}

void BooleanFilter::ExplainTerms(const SegmentView& segment,
                                 explain::TermNames& out) const {
  WalkClauses(
    *this,
    [&](std::span<const TermClause> run, Occur occur) {
      if (occur == Occur::MustNot) {
        return;
      }
      const auto& front = run.front();
      if (const auto* reader = segment.Field(front.field, front.dict)) {
        TermsIterator terms{*reader, run};
        out.AddAll(*reader, terms);
      }
    },
    [&](const Filter& filter, Occur occur) {
      if (occur != Occur::MustNot) {
        filter.ExplainTerms(segment, out);
      }
    });
}

bool BooleanFilter::Prefetch(const SegmentView& segment) const {
  bool fetching = false;
  for (const auto occur : kAllOccur) {
    const auto& bucket = Bucket(occur);
    for (const auto& clause : bucket.terms) {
      if (const auto* reader = segment.Field(clause.field)) {
        fetching |= reader->Prefetch(clause.term);
      }
    }
    for (const auto& child : bucket.filters) {
      fetching |= child->Prefetch(segment);
    }
  }
  return fetching;
}

namespace {

template<typename TermBuilder, typename FilterBuilder>
void PrepareClauses(const BooleanFilter& node, const SegmentView& segment,
                    const PrepareContext& ctx, score_t composite_boost,
                    CompoundCollector* compound, TermBuilder&& term_builder,
                    FilterBuilder&& filter_builder) {
  PrepareContext child = ctx;
  child.columns = nullptr;
  uint32_t idx = 0;
  std::array<uint32_t, kNumOccur> filter_idx{};
  const auto advance = [&] {
    child.collector = compound ? compound->Child(idx++) : nullptr;
  };
  const TermClause* opened = nullptr;
  const TermReader* reader = nullptr;
  WalkClauses(
    node,
    [&](std::span<const TermClause> run, Occur occur) {
      advance();
      auto* const builder = term_builder(run.front(), occur);
      if (!builder) {
        return;
      }
      if (!opened || !SameField(*opened, run.front())) {
        opened = &run.front();
        reader = segment.Field(opened->field, opened->dict);
      }
      if (!reader) {
        for (size_t i = 0; i != run.size(); ++i) {
          builder->AddTerm(nullptr, kNoPosting, kNoBoost, occur, {});
        }
        return;
      }
      auto* const collector =
        child.collector
          ? &irs::utils::downCast<ByTermsCollector>(*child.collector)
          : nullptr;
      if (collector) {
        SDB_ASSERT(collector->Size() == run.size());
        collector->Field(ctx.thread).Collect(*reader);
      }
      const auto add = [&](size_t i, const PostingMeta& meta) {
        builder->AddTerm(
          reader, meta,
          occur == Occur::MustNot ? kNoBoost : composite_boost * run[i].boost,
          occur,
          collector != nullptr ? collector->Record(i) : detail::StatsRecord{});
      };
      FileRanges docs;
      size_t next = 0;
      reader->LookupBatch(
        run.size(), [&](size_t i) -> bytes_view { return run[i].term; },
        [&](size_t i, const PostingMeta& meta) {
          for (; next != i; ++next) {
            add(next, kNoPosting);
          }
          if (collector) {
            collector->Term(ctx.thread, i).Collect(meta);
          }
          if (const auto extent = DocExtent(meta); extent != 0) {
            docs.push_back({.offset = meta.doc_start, .size = extent});
          }
          add(i, meta);
          ++next;
        });
      for (; next != run.size(); ++next) {
        add(next, kNoPosting);
      }
      if (const auto* doc = reader->Handles().doc; doc && run.size() > 1) {
        doc->Hint(docs);
      }
    },
    [&](const Filter& filter, Occur occur) {
      advance();
      auto* const builder =
        filter_builder(filter_idx[OccurIndex(occur)]++, occur);
      if (!builder) {
        return;
      }
      child.boost = composite_boost;
      builder->Add(PrepareFilter(filter, segment, child), occur);
    });
}

uint64_t ChooseChecked(std::span<const QueryBuilder::ptr> groups,
                       uint64_t checkable, uint32_t docs) {
  std::array<uint8_t, ClauseGroups::kMax> order;
  size_t size = 0;
  for (size_t g = 0; g != groups.size(); ++g) {
    if (groups[g] && groups[g]->Kind() != QueryKind::All) {
      order[size++] = static_cast<uint8_t>(g);
    }
  }
  absl::c_sort(std::span{order.data(), size}, [&](uint8_t l, uint8_t r) {
    return groups[l]->EstimateMatches() < groups[r]->EstimateMatches();
  });
  const auto all = static_cast<double>(docs);
  const auto words = detail::SegmentWords(docs);
  double candidates = all;
  uint64_t checked = 0;
  for (size_t i = 0; i != size; ++i) {
    const auto g = order[i];
    const auto& query = *groups[g];
    if (i != 0 && (checkable >> g & 1) != 0) {
      const uint64_t leaves = std::max(query.Leaves(), uint32_t{1});
      const auto fold =
        leaves * detail::FoldRead(query.Postings() / leaves, docs, words);
      const auto index =
        std::min(static_cast<double>(fold),
                 candidates * static_cast<double>(leaves) *
                   static_cast<double>(detail::kProbePostings));
      if (candidates * static_cast<double>(detail::kColumnCheck) < index) {
        checked |= uint64_t{1} << g;
        continue;
      }
    }
    candidates *= all == 0 ? 0.0 : query.EstimateMatches() / all;
  }
  return checked;
}

QueryBuilder::ptr PrepareGrouped(const BooleanFilter& node,
                                 const SegmentView& segment,
                                 const PrepareContext& ctx) {
  SDB_ASSERT(!ctx.collector && node.MinShouldMatch() == 0 &&
             node.Size(Occur::Should) == 0);
  const auto& choice = *ctx.columns;
  const auto& groups = *choice.groups;
  const auto boost = ctx.boost * node.GetBoost();
  std::vector<BooleanBuilder> builders;
  builders.reserve(groups.count);
  for (uint8_t g = 0; g != groups.count; ++g) {
    builders.emplace_back(segment, ctx.memory, 0, boost, node.MergeType(),
                          nullptr, ctx.needs_terms);
  }
  uint64_t included = 0;
  const auto route = [&](uint8_t g, Occur occur) -> BooleanBuilder* {
    if (g == ClauseGroups::kNone || (choice.skipped >> g & 1) != 0) {
      return nullptr;
    }
    if (occur == Occur::Must) {
      included |= uint64_t{1} << g;
    }
    return &builders[g];
  };
  PrepareClauses(
    node, segment, ctx, boost, nullptr,
    [&](const TermClause& term, Occur occur) {
      return route(GroupOf(groups, term.field), occur);
    },
    [&](uint32_t i, Occur occur) {
      return route(occur == Occur::Must ? groups.must[i] : groups.must_not[i],
                   occur);
    });
  std::vector<QueryBuilder::ptr> queries(groups.count);
  for (uint8_t g = 0; g != groups.count; ++g) {
    if ((choice.skipped >> g & 1) != 0) {
      continue;
    }
    if ((included >> g & 1) == 0) {
      builders[g].Add(MakeAllQuery(segment, ctx, kNoBoost), Occur::Must);
    }
    queries[g] = builders[g].Finish();
    if (QueryBuilder::IsEmpty(*queries[g])) {
      *choice.checked = choice.skipped;
      return QueryBuilder::Empty();
    }
  }
  const auto checked =
    ChooseChecked(queries, groups.checkable & ~choice.skipped,
                  static_cast<uint32_t>(segment.Docs())) |
    choice.skipped;
  *choice.checked = checked;
  BooleanBuilder out{segment, ctx.memory,     0, boost, node.MergeType(),
                     nullptr, ctx.needs_terms};
  for (uint8_t g = 0; g != groups.count; ++g) {
    if ((checked >> g & 1) == 0 && queries[g]->Kind() != QueryKind::All) {
      out.Add(std::move(queries[g]), Occur::Must);
    }
  }
  return out.Finish();
}

}  // namespace

uint8_t GroupOf(const ClauseGroups& groups, field_id field) noexcept {
  const auto it = absl::c_find_if(
    groups.fields,
    [&](const ClauseGroups::Field& f) { return f.field == field; });
  return it == groups.fields.end() ? ClauseGroups::kNone : it->group;
}

QueryBuilder::ptr BooleanFilter::PrepareSegment(
  const SegmentView& segment, const PrepareContext& ctx) const {
  SDB_ASSERT(Valid());
  if (ctx.columns) {
    return PrepareGrouped(*this, segment, ctx);
  }
  auto* compound = ctx.collector
                     ? &irs::utils::downCast<CompoundCollector>(*ctx.collector)
                     : nullptr;
  const auto composite_boost = ctx.boost * GetBoost();

  BooleanBuilder builder{segment,         ctx.memory,  _min_should_match,
                         composite_boost, _merge_type, compound,
                         ctx.needs_terms};
  PrepareClauses(
    *this, segment, ctx, composite_boost, compound,
    [&](const TermClause&, Occur) { return &builder; },
    [&](uint32_t, Occur) { return &builder; });
  return builder.Finish();
}

bool ContainsNegation(Filter& filter) {
  if (filter.type() == Type<BooleanFilter>::id() &&
      utils::downCast<BooleanFilter>(filter).Size(Occur::MustNot) != 0) {
    return true;
  }
  bool found = false;
  filter.VisitChildren([&](Filter::ptr& child, bool) {
    found = found || (child && ContainsNegation(*child));
  });
  return found;
}

void PreparePositiveLeaves(const Filter& filter, const SegmentView& segment,
                           const PrepareContext& ctx,
                           absl::FunctionRef<void(QueryBuilder::ptr)> sink) {
  SDB_ASSERT(!ctx.collector);
  if (filter.type() != Type<BooleanFilter>::id()) {
    if (auto query = filter.PrepareSegment(segment, ctx)) {
      sink(std::move(query));
    }
    return;
  }
  const auto& boolean = utils::downCast<BooleanFilter>(filter);
  for (const auto occur : {Occur::Must, Occur::Should}) {
    for (const auto& term : boolean.Terms(occur)) {
      if (auto query = ByTerm::PrepareSegment(
            segment, ctx, segment.Field(term.field, term.dict), term.term)) {
        sink(std::move(query));
      }
    }
    for (const auto& child : boolean.Filters(occur)) {
      PreparePositiveLeaves(*child, segment, ctx, sink);
    }
  }
}

}  // namespace irs
