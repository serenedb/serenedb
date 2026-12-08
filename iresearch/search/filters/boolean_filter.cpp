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
#include <utility>
#include <vector>

#include "iresearch/formats/posting/doc_input.hpp"
#include "iresearch/search/filters/query_profile.hpp"
#include "iresearch/search/filters/term_filter.hpp"
#include "iresearch/search/queries/boolean_query.hpp"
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

using Predicates = TrackedVector<TermPredicate::ptr>;

Predicates MakePredicates(TrackedAllocator<> alloc) {
  return Predicates{TrackedAllocator<TermPredicate::ptr>{alloc}};
}

class AllOfPredicate final : public TermPredicate {
 public:
  explicit AllOfPredicate(Predicates&& preds) noexcept
    : _preds{std::move(preds)} {}

  bool Accepts(bytes_view term) const final {
    return absl::c_all_of(_preds,
                          [&](const auto& p) { return p->Accepts(term); });
  }

 private:
  Predicates _preds;
};

class MinMatchPredicate final : public TermPredicate {
 public:
  MinMatchPredicate(Predicates&& preds, size_t min_match) noexcept
    : _preds{std::move(preds)}, _min_match{min_match} {}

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
  Predicates _preds;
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
  TermsIterator(ArenaAllocator& arena, const TermReader& reader,
                std::span<const TermClause> terms)
    : WrappedTermIterator{reader.iterator(arena)}, _terms{terms} {}

  bool next() final {
    for (; _next != _terms.size(); ++_next) {
      if (_impl->seek(_terms[_next].term.AsBytesView())) {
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

TermPredicate::ptr CombinePredicates(Predicates&& preds,
                                     TrackedAllocator<> alloc) {
  if (preds.empty()) {
    return nullptr;
  }
  if (preds.size() == 1) {
    return std::move(preds.front());
  }
  return MakeTrackedUnique<AllOfPredicate>(alloc, std::move(preds));
}

class TermSetPredicate final : public TermPredicate {
 public:
  explicit TermSetPredicate(std::span<const TermClause> terms) noexcept
    : _terms{terms} {}

  bool Accepts(bytes_view term) const final {
    const auto it =
      std::lower_bound(_terms.begin(), _terms.end(), term,
                       [](const TermClause& lhs, bytes_view rhs) noexcept {
                         return lhs.term.AsBytesView() < rhs;
                       });
    return it != _terms.end() && it->term.AsBytesView() == term;
  }

 private:
  std::span<const TermClause> _terms;
};

template<typename Insert>
void InsertSorted(TermClauses& terms, TermClause& clause, Occur occur,
                  Insert&& insert) {
  constexpr TermClauseLess kLess{};
  if (occur == Occur::MustNot) {
    clause.scorer = nullptr;
    clause.boost = kNoBoost;
    const auto* it = absl::c_lower_bound(terms, clause, kLess);
    if (it != terms.end() && !kLess(clause, *it)) {
      return;
    }
    insert(static_cast<size_t>(it - terms.begin()));
    return;
  }
  insert(static_cast<size_t>(absl::c_upper_bound(terms, clause, kLess) -
                             terms.begin()));
}

bool CompileBucketInto(const Clauses& clauses, Predicates& preds,
                       bool fuse_terms, TrackedAllocator<> alloc) {
  if (fuse_terms && clauses.terms.size() > 1 && SingleField(clauses.terms)) {
    preds.push_back(MakeTrackedUnique<TermSetPredicate>(alloc, clauses.terms));
  } else {
    for (const auto& term : clauses.terms) {
      preds.push_back(
        MakeTermPredicate(alloc, TermAcceptor{term.term.AsBytesView()}));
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
  InsertSorted(terms, clause, occur,
               [&](size_t at) { terms.Insert(at, clause); });
}

void BooleanFilter::Add(TermClause clause, containers::OwnedString term,
                        Occur occur) {
  auto& terms = Bucket(occur).terms;
  clause.term = duckdb::string_t{term.View()};
  InsertSorted(terms, clause, occur,
               [&](size_t at) { terms.Insert(at, clause, std::move(term)); });
}

void BooleanFilter::MoveTerms(TermClauses& from, Occur occur) {
  for (size_t i = 0; i != from.size(); ++i) {
    Add(from[i], from.Take(i), occur);
  }
  from.clear();
}

void BooleanFilter::Add(Filter::ptr filter, Occur occur) {
  SDB_ASSERT(filter);
  if (filter->type() == irs::Type<ByTerm>::id()) {
    auto& term = irs::utils::downCast<ByTerm>(*filter);
    Add(TermClause{.field = term.field_id(),
                   .dict = term.dict(),
                   .scorer = term.GetScorer(),
                   .boost = term.GetBoost()},
        std::move(term.mutable_options()->term), occur);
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

  const auto alloc = get_allocator();
  auto preds = MakePredicates(alloc);
  preds.reserve(_must.size() + _must_not.size() + 1);

  if (!CompileBucketInto(_must, preds, false, alloc)) {
    return nullptr;
  }

  auto excluded = MakePredicates(alloc);
  excluded.reserve(_must_not.size());
  if (!CompileBucketInto(_must_not, excluded, true, alloc)) {
    return nullptr;
  }
  for (auto& pred : excluded) {
    preds.push_back(
      MakeTrackedUnique<NegatedPredicate>(alloc, std::move(pred)));
  }

  if (!_should.empty()) {
    if (_min_should_match == 0 || _min_should_match > _should.size()) {
      return nullptr;
    }
    auto optional = MakePredicates(alloc);
    optional.reserve(_should.size());
    if (!CompileBucketInto(_should, optional, _min_should_match == 1, alloc)) {
      return nullptr;
    }
    if (optional.size() == 1) {
      preds.push_back(std::move(optional.front()));
    } else {
      preds.push_back(MakeTrackedUnique<MinMatchPredicate>(
        alloc, std::move(optional), _min_should_match));
    }
  }

  return CombinePredicates(std::move(preds), alloc);
}

TermIterator::ptr BooleanFilter::CompileTermIterator(
  const TermReader& reader, ArenaAllocator& arena) const {
  if (_must.empty() && _must_not.empty() && _min_should_match == 1 &&
      _should.filters.empty() && !_should.terms.empty() &&
      SingleField(_should.terms)) {
    return MakeArenaUnique<TermsIterator>(arena, arena, reader, _should.terms);
  }
  if (_must.empty() || !_should.empty()) {
    return Filter::CompileTermIterator(reader, arena);
  }
  const auto alloc = get_allocator();
  auto preds = MakePredicates(alloc);
  preds.reserve(_must.size() + _must_not.size());
  TermIterator::ptr lead = nullptr;
  std::span<const Filter::ptr> rest{_must.filters};
  if (!_must.terms.empty()) {
    const std::span terms{_must.terms};
    lead = MakeArenaUnique<TermsIterator>(arena, arena, reader, terms.first(1));
    for (const auto& term : terms.subspan(1)) {
      preds.push_back(
        MakeTermPredicate(alloc, TermAcceptor{term.term.AsBytesView()}));
    }
  } else {
    lead = _must.filters.front()->CompileTermIterator(reader, arena);
    rest = rest.subspan(1);
  }
  if (!lead) {
    return Filter::CompileTermIterator(reader, arena);
  }
  for (const auto& child : rest) {
    auto pred = child->CompileTermPredicate();
    if (!pred) {
      return Filter::CompileTermIterator(reader, arena);
    }
    preds.push_back(std::move(pred));
  }
  for (const auto& term : _must_not.terms) {
    preds.push_back(MakeTrackedUnique<NegatedPredicate>(
      alloc, MakeTermPredicate(alloc, TermAcceptor{term.term.AsBytesView()})));
  }
  for (const auto& child : _must_not.filters) {
    auto pred = child->CompileTermPredicate();
    if (!pred) {
      return Filter::CompileTermIterator(reader, arena);
    }
    preds.push_back(
      MakeTrackedUnique<NegatedPredicate>(alloc, std::move(pred)));
  }
  auto predicate = CombinePredicates(std::move(preds), alloc);
  if (!predicate) {
    return lead;
  }
  return MakeArenaUnique<FilteredTermIterator>(arena, std::move(lead),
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
  auto& arena = stats.Arena();
  ArenaVector<PrepareCollector::ptr> children{arena};
  WalkClauses(
    *this,
    [&](std::span<const TermClause> run, Occur occur) {
      const auto* const own = ClauseScorer(scorer, run.front().scorer);
      if (occur == Occur::MustNot || own == nullptr) {
        children.push_back(nullptr);
        return;
      }
      children.push_back(MakeArenaUnique<ByTermsCollector>(
        arena, own, run.size(), stats, threads));
    },
    [&](const Filter& filter, Occur occur) {
      children.push_back(occur == Occur::MustNot
                           ? nullptr
                           : filter.MakeCollector(*scorer, stats, threads));
    });
  return MakeArenaUnique<CompoundCollector>(arena, scorer, std::move(children));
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
          run.front().field,
          [&](size_t i) { return run[i].term.AsBytesView(); }, out);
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
        auto local = ArenaAllocator{out.Arena().Account()};
        TermsIterator terms{local, *reader, run};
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
        fetching |=
          reader->Prefetch(clause.term.AsBytesView(), get_allocator());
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

  BooleanBuilder builder{ctx.memory,      segment,     _min_should_match,
                         composite_boost, _merge_type, compound,
                         ctx.needs_terms};

  PrepareContext child = ctx;
  uint32_t idx = 0;
  const auto advance = [&] {
    child.collector = compound ? compound->Child(idx++) : nullptr;
  };
  const TermClause* opened = nullptr;
  const TermReader* reader = nullptr;
  WalkClauses(
    *this,
    [&](std::span<const TermClause> run, Occur occur) {
      advance();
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
      const auto add = [&](size_t i, const PostingMeta& meta) {
        builder.AddTerm(
          reader, meta,
          occur == Occur::MustNot ? kNoBoost : composite_boost * run[i].boost,
          occur,
          collector != nullptr ? collector->Record(i) : detail::StatsRecord{});
      };
      FileRanges docs{
        TrackedAllocator<duckdb::FileRange>{ctx.memory.Account()}};
      size_t next = 0;
      reader->LookupBatch(
        run.size(), [&](size_t i) { return run[i].term.AsBytesView(); },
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
        },
        ctx.memory.Account());
      for (; next != run.size(); ++next) {
        add(next, kNoPosting);
      }
      if (const auto* doc = reader->Handles().doc; doc && run.size() > 1) {
        doc->Hint(docs);
      }
    },
    [&](const Filter& filter, Occur occur) {
      advance();
      child.boost = composite_boost;
      builder.Add(PrepareFilter(filter, segment, child), occur);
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
            segment, ctx, segment.Field(term.field, term.dict),
            term.term.AsBytesView())) {
        sink(std::move(query));
      }
    }
    for (const auto& child : boolean.Filters(occur)) {
      PreparePositiveLeaves(*child, segment, ctx, sink);
    }
  }
}

}  // namespace irs
