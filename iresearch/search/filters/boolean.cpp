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

#include "iresearch/search/filters/boolean.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <utility>

#include "iresearch/formats/posting/doc_input.hpp"
#include "iresearch/search/filters/term.hpp"
#include "iresearch/search/plan/profile.hpp"
#include "iresearch/search/queries/boolean.hpp"
#include "iresearch/utils/containers/fixed.hpp"
#include "iresearch/utils/containers/reserve.hpp"
#include "iresearch/utils/meta/down_cast.hpp"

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
    const auto it = absl::c_lower_bound(
      _terms, term, [](const TermClause& lhs, bytes_view rhs) noexcept {
        return bytes_view{lhs.term} < rhs;
      });
    return it != _terms.end() && bytes_view{it->term} == term;
  }

 private:
  std::span<const TermClause> _terms;
};

bool CompileBucketInto(const Clauses& clauses, const TermReader* reader,
                       std::vector<TermPredicate::ptr>& preds,
                       bool fuse_terms) {
  if (fuse_terms && clauses.terms.size() > 1 && SingleField(clauses.terms)) {
    preds.push_back(std::make_unique<TermSetPredicate>(clauses.terms));
  } else {
    irs::containers::ReserveMore(preds, clauses.terms.size());
    for (const auto& term : clauses.terms) {
      preds.push_back(MakeTermPredicate(TermAcceptor{term.term}));
    }
  }
  return absl::c_all_of(clauses.filters, [&](const auto& filter) {
    auto pred = reader ? filter->CompileTermPredicateOver(*reader)
                       : filter->CompileTermPredicate();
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
                   .boost = term.GetBoost(),
                   .scorer = term.GetScorer(),
                   .term = std::move(term.mutable_options()->term)},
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
  return Compile(nullptr);
}

TermPredicate::ptr BooleanFilter::CompileTermPredicateOver(
  const TermReader& reader) const {
  return Compile(&reader);
}

TermPredicate::ptr BooleanFilter::Compile(const TermReader* reader) const {
  if (_must.empty() && _should.empty() && _must_not.empty()) {
    return nullptr;
  }

  std::vector<TermPredicate::ptr> preds;
  preds.reserve(_must.size() + _must_not.size() + 1);

  if (!CompileBucketInto(_must, reader, preds, false)) {
    return nullptr;
  }

  std::vector<TermPredicate::ptr> excluded;
  excluded.reserve(_must_not.size());
  if (!CompileBucketInto(_must_not, reader, excluded, true)) {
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
    if (!CompileBucketInto(_should, reader, optional, _min_should_match == 1)) {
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
    return std::make_unique<TermsIterator>(reader, _should.terms);
  }
  if (_must.empty() || !_should.empty()) {
    return Filter::CompileTermIterator(reader);
  }
  std::span<const TermClause> terms{_must.terms};
  const Filter* walked = terms.empty() ? _must.filters.front().get() : nullptr;
  std::vector<TermPredicate::ptr> preds;
  preds.reserve(_must.size() + _must_not.size());
  for (const auto& child : _must.filters) {
    if (child.get() == walked) {
      continue;
    }
    auto pred = child->CompileTermPredicate();
    if (!pred) {
      pred = walked ? walked->CompileTermPredicateOver(reader) : nullptr;
      if (walked && !pred) {
        return Filter::CompileTermIterator(reader);
      }
      walked = child.get();
    }
    if (pred) {
      preds.push_back(std::move(pred));
    }
  }
  TermIterator::ptr lead;
  if (walked) {
    lead = walked->CompileTermIterator(reader);
  } else {
    lead = std::make_unique<TermsIterator>(reader, terms.first(1));
    terms = terms.subspan(1);
  }
  if (!lead) {
    return Filter::CompileTermIterator(reader);
  }
  for (const auto& term : terms) {
    preds.push_back(MakeTermPredicate(TermAcceptor{term.term}));
  }
  for (const auto& term : _must_not.terms) {
    preds.push_back(std::make_unique<NegatedPredicate>(
      MakeTermPredicate(TermAcceptor{term.term})));
  }
  for (const auto& child : _must_not.filters) {
    auto pred = child->CompileTermPredicateOver(reader);
    if (!pred) {
      return Filter::CompileTermIterator(reader);
    }
    preds.push_back(std::make_unique<NegatedPredicate>(std::move(pred)));
  }
  auto predicate = CombinePredicates(std::move(preds));
  if (!predicate) {
    return lead;
  }
  return std::make_unique<FilteredTermIterator>(std::move(lead),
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
      if (occur == Occur::MustNot || !own) {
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
  if (!collector) {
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

QueryBuilder::ptr BooleanFilter::PrepareSegment(
  const SegmentView& segment, const PrepareContext& ctx) const {
  SDB_ASSERT(Valid());
  auto* compound = ctx.collector
                     ? &irs::utils::downCast<CompoundCollector>(*ctx.collector)
                     : nullptr;
  const auto composite_boost = ctx.boost * GetBoost();

  BooleanBuilder builder{segment,     _min_should_match, composite_boost,
                         _merge_type, compound,          ctx.needs_terms};

  PrepareContext child = ctx;
  uint32_t idx = 0;
  const auto advance = [&](Occur occur) {
    child.collector = compound ? compound->Child(idx++) : nullptr;
    child.counts_only = ctx.counts_only || builder.Unmatched(occur);
    return !child.counts_only || (child.collector && child.collector->Counts());
  };
  const auto narrow = [&](Occur occur, uint32_t docs) {
    if (occur == Occur::Must) {
      child.most_docs = std::min(child.most_docs, docs);
    }
  };
  const TermClause* opened = nullptr;
  const TermReader* reader = nullptr;
  WalkClauses(
    *this,
    [&](std::span<const TermClause> run, Occur occur) {
      if (!advance(occur)) {
        return;
      }
      if (!opened || !SameField(*opened, run.front())) {
        opened = &run.front();
        reader = segment.Field(opened->field, opened->dict);
      }
      if (!reader) {
        for (size_t i = 0; i != run.size(); ++i) {
          builder.AddTerm(nullptr, kNoPosting, kNoBoost, occur, {});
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
      const auto add = [&](size_t i, const PostingMeta& meta,
                           const PostingPositions& positions) {
        narrow(occur, meta.docs_count);
        builder.AddTerm(
          reader, meta,
          occur == Occur::MustNot ? kNoBoost : composite_boost * run[i].boost,
          occur, collector ? collector->Record(i) : detail::StatsRecord{},
          positions);
      };
      FileRanges docs;
      size_t next = 0;
      reader->LookupBatch(
        run.size(), [&](size_t i) -> bytes_view { return run[i].term; },
        [&](size_t i, const PostingMeta& meta,
            TermReader::PositionsOf positions) {
          for (; next != i; ++next) {
            add(next, kNoPosting, {});
          }
          if (collector) {
            collector->Term(ctx.thread, i).Collect(meta);
          }
          if (const auto extent = DocExtent(meta); extent != 0) {
            docs.push_back({.offset = meta.doc_start, .size = extent});
          }
          add(i, meta, ctx.needs_terms ? positions() : PostingPositions{});
          ++next;
        });
      for (; next != run.size(); ++next) {
        add(next, kNoPosting, {});
      }
      if (const auto* doc = reader->Handles().doc; doc && run.size() > 1) {
        doc->Hint(docs);
      }
    },
    [&](const Filter& filter, Occur occur) {
      if (!advance(occur)) {
        return;
      }
      child.boost = composite_boost;
      auto query = PrepareFilter(filter, segment, child);
      narrow(occur, query ? query->EstimateMax() : 0);
      builder.Add(std::move(query), occur);
    });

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
