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

#include "boolean_query.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <array>
#include <cmath>
#include <iterator>
#include <type_traits>
#include <utility>

#include "iresearch/search/count/disjoint.hpp"
#include "iresearch/search/detail/estimate.hpp"
#include "iresearch/search/filters/all_filter.hpp"
#include "iresearch/search/queries/multiterm_query.hpp"
#include "iresearch/search/queries/prepared_state_visitor.hpp"
#include "iresearch/search/queries/term_query.hpp"
#include "iresearch/search/scorers/all_docs_score.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace irs {
namespace {

bool SamePosting(const PostingMeta& l, const PostingMeta& r) noexcept {
  return l.doc_start == r.doc_start && l.docs_count > 1 && r.docs_count > 1 &&
         l.pos_start == r.pos_start && l.pos_offset == r.pos_offset;
}

bool SameStats(const detail::StatsRecord& lhs,
               const detail::StatsRecord& rhs) noexcept {
  return lhs.stats == rhs.stats && lhs.scorer == rhs.scorer;
}

template<typename Clause>
void Fold(Clause& lhs, const Clause& rhs, ScoreMergeType merge) noexcept {
  MergeBoost(lhs.boost, rhs.boost, merge);
}

template<typename T>
void KeepFirst(ArenaAppender<T>& items, size_t count) {
  const auto view = items.View();
  items.clear();
  for (const auto item : view.first(count)) {
    items.push_back(item);
  }
}

template<typename T, typename Same>
bool Unique(ArenaAppender<T>& appender, Same same, ScoreMergeType merge) {
  const auto clauses = appender.View();
  if (clauses.size() < 2) {
    return false;
  }
  size_t kept = 0;
  for (size_t i = 1; i != clauses.size(); ++i) {
    if (same(clauses[kept], clauses[i])) {
      Fold(clauses[kept], clauses[i], merge);
      continue;
    }
    clauses[++kept] = clauses[i];
  }
  const auto removed = clauses.size() != kept + 1;
  KeepFirst(appender, kept + 1);
  return removed;
}

score_t AbsorbedOf(const BooleanQuery::Clauses& clauses,
                   const SegmentView& segment, ScoreMergeType merge,
                   PlanMemory& memory, ColumnArgsFetcher& fetcher) {
  score_t out = 0;
  bool any = false;
  for (const auto occur : {Occur::Must, Occur::Should}) {
    for (const auto& clause : clauses[OccurIndex(occur)].all_docs) {
      const auto& record = clause.stats;
      if (record.stats == nullptr) {
        continue;
      }
      const auto one = detail::AllDocsScore(segment, clause, memory, &fetcher);
      if (!any) {
        any = true;
        out = one;
        continue;
      }
      MergeBoost(out, one, merge);
    }
  }
  return out;
}

detail::Terms Classify(std::span<const detail::PostingClause> postings) {
  bool all_per_doc = true;
  bool any_per_doc = false;
  bool bounded = true;
  for (const auto& clause : postings) {
    const auto* const field = clause.state.reader;
    const auto& stats = clause.stats;
    const bool per_doc =
      field != nullptr && detail::FreqOf(*field) && ScoresPerDoc(stats.scorer);
    if (stats.stats == nullptr) {
      bounded = false;
      continue;
    }
    all_per_doc = all_per_doc && per_doc;
    any_per_doc = any_per_doc || per_doc;
    bounded = bounded && per_doc && detail::BoundsOf(*field) &&
              HasScoreBounds(stats.scorer);
  }
  return bounded        ? detail::Terms::Bounded
         : all_per_doc  ? detail::Terms::Scored
         : !any_per_doc ? detail::Terms::Constant
                        : detail::Terms::Mixed;
}

template<typename T>
void Append(ArenaAppender<T>& to, ArenaAppender<T>& from) {
  for (const auto& item : from.View()) {
    to.push_back(item);
  }
  from.clear();
}

template<typename T>
void Append(ArenaVector<T>& to, ArenaVector<T>& from) {
  to.insert(to.end(), from.begin(), from.end());
  from.clear();
}

template<typename T>
std::span<const T> Exact(byte_type*& at, const ArenaAppender<T>& from) {
  static_assert(std::is_trivially_copyable_v<T> &&
                std::is_trivially_destructible_v<T>);
  const auto items = from.View();
  auto* out = reinterpret_cast<T*>(at);
  absl::c_copy(items, out);
  at += items.size_bytes();
  return {out, items.size()};
}

template<typename T>
std::span<T> Exact(byte_type*& at, ArenaVector<T>& from) {
  auto* out = reinterpret_cast<T*>(at);
  absl::c_copy(from, out);
  at += from.size() * sizeof(T);
  const std::span<T> taken{out, from.size()};
  from.clear();
  return taken;
}

BooleanQuery::PreparedClauses ExactClauses(
  TrackedAllocator<> alloc,
  std::array<BooleanBuilder::Bucket, kNumOccur>& from) {
  static_assert(
    alignof(detail::PostingClause) <= __STDCPP_DEFAULT_NEW_ALIGNMENT__ &&
    alignof(detail::AllDocsClause) <= alignof(detail::PostingClause) &&
    alignof(const QueryBuilder*) <= alignof(detail::AllDocsClause));
  size_t bytes = 0;
  for (const auto& bucket : from) {
    bytes += bucket.postings.View().size_bytes() +
             bucket.all_docs.View().size_bytes() +
             bucket.filters.size() * sizeof(const QueryBuilder*);
  }
  BooleanQuery::PreparedClauses out;
  if (bytes != 0) {
    out.storage = MakeTrackedUniqueForOverwrite<byte_type[]>(alloc, bytes);
  }
  auto* at = out.storage.get();
  for (size_t i = 0; i != kNumOccur; ++i) {
    out.clauses[i].postings = Exact(at, from[i].postings);
  }
  for (size_t i = 0; i != kNumOccur; ++i) {
    out.clauses[i].all_docs = Exact(at, from[i].all_docs);
  }
  for (size_t i = 0; i != kNumOccur; ++i) {
    out.clauses[i].filters = Exact(at, from[i].filters);
    out.clauses[i].uniformity = Classify(from[i].postings.View());
    out.clauses[i].disjoint = from[i].disjoint;
  }
  return out;
}

struct Expected {
  uint64_t min;
  double share;
};

double ShareOf(uint64_t count, uint32_t docs) noexcept {
  return docs == 0 ? 0.0
                   : std::min(1.0, static_cast<double>(count) /
                                     static_cast<double>(docs));
}

template<typename Fn>
void ForEachMatching(const BooleanBuilder::Bucket& bucket, Fn&& fn) {
  for (const auto& clause : bucket.postings.View()) {
    fn(uint64_t{clause.state.cookie.docs_count},
       uint64_t{clause.state.cookie.docs_count});
  }
  for (const auto& child : bucket.filters) {
    fn(uint64_t{child->EstimateMin()}, uint64_t{child->EstimateMatches()});
  }
}

Expected AllOf(const BooleanBuilder::Bucket& bucket, uint32_t docs) {
  uint64_t sum = 0;
  uint64_t slack = 0;
  double share = 1.0;
  bool first = true;
  ForEachMatching(bucket, [&](uint64_t min, uint64_t matches) {
    sum += min;
    slack += first ? 0 : docs;
    first = false;
    share *= ShareOf(matches, docs);
  });
  return {.min = sum > slack ? sum - slack : 0, .share = share};
}

Expected AnyOf(const BooleanBuilder::Bucket& bucket, uint32_t docs) {
  uint64_t least = 0;
  double miss = 1.0;
  ForEachMatching(bucket, [&](uint64_t min, uint64_t matches) {
    least = std::max(least, min);
    miss *= 1.0 - ShareOf(matches, docs);
  });
  return {.min = least, .share = 1.0 - miss};
}

}  // namespace

void BooleanBuilder::Push(Bucket& bucket, const TermReader* reader,
                          const PostingMeta& meta, score_t boost,
                          detail::StatsRecord stats, uint32_t group) {
  SDB_ASSERT(meta.docs_count != 0);
  bucket.postings.emplace_back(TermState{reader, meta}, boost, group, stats);
}

bool BooleanBuilder::Absorb(QueryKind kind, Occur occur) {
  switch (kind) {
    case QueryKind::Empty:
      _empty = occur == Occur::Must;
      return true;
    case QueryKind::All:
      _empty = occur == Occur::MustNot;
      return true;
    default:
      return false;
  }
}

void BooleanBuilder::AddTerm(const TermReader* reader, const PostingMeta& meta,
                             score_t boost, Occur occur,
                             detail::StatsRecord stats) {
  if (_empty) {
    return;
  }
  auto& bucket = _clauses[OccurIndex(occur)];
  const auto docs = _segment.Docs();
  const auto keeps = KeepsTerms();
  const auto kind = meta.docs_count == 0                ? QueryKind::Empty
                    : meta.docs_count == docs && !keeps ? QueryKind::All
                                                        : QueryKind::Term;
  if (Absorb(kind, occur)) {
    if (kind == QueryKind::All && !_empty) {
      bucket.all_docs.emplace_back(kNoBoost, detail::StatsRecord{});
    }
    return;
  }
  Push(bucket, reader, meta, boost, stats, 0);
}

void BooleanBuilder::Add(QueryBuilder::ptr query, Occur occur) {
  if (_empty) {
    return;
  }
  auto& bucket = _clauses[OccurIndex(occur)];
  const auto kind = query ? query->Kind() : QueryKind::Empty;
  if (Absorb(kind, occur)) {
    if (kind == QueryKind::All && !_empty) {
      bucket.all_docs.emplace_back(query->Boost(), query->Stats());
    }
    return;
  }
  if (kind == QueryKind::Term) {
    const auto& term = irs::utils::downCast<TermQuery>(*query);
    const auto& state = term.State();
    Push(bucket, state.reader, state.cookie, query->Boost(), term.Stats(),
         term.RangePosting() ? ++_groups : 0);
    return;
  }
  if (kind == QueryKind::Terms && SplicesTerms(occur)) {
    auto& multi =
      const_cast<MultiTermQuery&>(irs::utils::downCast<MultiTermQuery>(*query));
    if (Scores(*query, occur) && multi.MergeType() != _merge_type) {
      PushOwned(bucket.filters, std::move(query));
      return;
    }
    auto& state = multi.State();
    const auto boost = multi.Boost();
    const uint32_t group = state.HasRangePostings() ? ++_groups : 0;
    if (occur == Occur::MustNot) {
      for (const auto& entry : state.Terms()) {
        Push(bucket, state.Reader(), entry.cookie, kNoBoost, {}, group);
      }
      state.Release();
      return;
    }
    const auto* const scorer = multi.Stats().scorer;
    for (const auto& entry : state.Terms()) {
      Push(bucket, state.Reader(), entry.cookie, boost * entry.boost,
           detail::StatsRecord{entry.stats, entry.stats ? scorer : nullptr},
           group);
    }
    state.Release();
    return;
  }
  PushOwned(bucket.filters, std::move(query));
}

const BooleanQuery* BooleanBuilder::Dissolves(const QueryBuilder& child,
                                              Occur occur) const noexcept {
  if (child.Kind() != QueryKind::Boolean) {
    return nullptr;
  }
  const auto& nested = irs::utils::downCast<BooleanQuery>(child);
  if (Scores(child, occur) && nested.MergeType() != _merge_type) {
    return nullptr;
  }
  const auto nested_msm = nested.DeclaredMinShouldMatch();
  const bool only_should =
    nested.Bucket(Occur::Must).empty() && nested.Bucket(Occur::MustNot).empty();
  switch (occur) {
    case Occur::Must:
      return nested_msm == 0 && nested.Bucket(Occur::Should).empty() ? &nested
                                                                     : nullptr;
    case Occur::Should:
      return _msm == 1 && nested_msm == 1 && only_should ? &nested : nullptr;
    case Occur::MustNot:
      return nested_msm == 1 && only_should ? &nested : nullptr;
  }
  SDB_UNREACHABLE();
}

void BooleanBuilder::FlattenAll() {
  for (bool changed = true; changed && !_empty;) {
    changed = false;
    for (const auto occur : kAllOccur) {
      auto& filters = _clauses[OccurIndex(occur)].filters;
      for (size_t i = 0; i != filters.size(); ++i) {
        if (!filters[i] || !Dissolves(*filters[i], occur)) {
          continue;
        }
        const QueryBuilder::ptr child{std::exchange(filters[i], nullptr)};
        Merge(irs::utils::downCast<BooleanQuery>(*child), occur);
        changed = true;
      }
      std::erase(filters, nullptr);
    }
  }
}

void BooleanBuilder::MergeBucket(const BooleanQuery::PreparedBucket& from,
                                 Occur to) {
  if (to == Occur::MustNot && !from.all_docs.empty()) {
    _empty = true;
    return;
  }
  auto& bucket = _clauses[OccurIndex(to)];
  const uint32_t base = _groups;
  for (auto clause : from.postings) {
    if (clause.group != 0) {
      clause.group += base;
      _groups = std::max(_groups, clause.group);
    }
    bucket.postings.push_back(clause);
  }
  for (const auto& clause : from.all_docs) {
    bucket.all_docs.push_back(clause);
  }
  for (auto& clause : from.filters) {
    Add(QueryBuilder::ptr{std::exchange(clause, nullptr)}, to);
  }
}

void BooleanBuilder::Inherit(const BooleanQuery& nested) {
  for (const auto occur : kAllOccur) {
    MergeBucket(nested.Bucket(occur), occur);
  }
}

void BooleanBuilder::Merge(const BooleanQuery& nested, Occur to) {
  switch (to) {
    case Occur::Must:
      MergeBucket(nested.Bucket(Occur::Must), Occur::Must);
      MergeBucket(nested.Bucket(Occur::MustNot), Occur::MustNot);
      return;
    case Occur::Should:
    case Occur::MustNot:
      MergeBucket(nested.Bucket(Occur::Should), to);
      return;
  }
  SDB_UNREACHABLE();
}

void BooleanBuilder::Order(Bucket& bucket, bool ascending) {
  absl::c_sort(bucket.postings.View(), [=](const auto& l, const auto& r) {
    auto& lhs = l.state.cookie;
    auto& rhs = r.state.cookie;
    if (lhs.docs_count != rhs.docs_count) {
      return ascending ? lhs.docs_count < rhs.docs_count
                       : lhs.docs_count > rhs.docs_count;
    }
    return ascending ? lhs.doc_start < rhs.doc_start
                     : lhs.doc_start > rhs.doc_start;
  });
  absl::c_sort(bucket.filters, [=](const auto& l, const auto& r) {
    return ascending ? l->EstimateMax() < r->EstimateMax()
                     : l->EstimateMax() > r->EstimateMax();
  });
}

bool BooleanBuilder::Dedup(uint32_t msm) {
  bool changed = false;
  for (const auto occur : kAllOccur) {
    if (occur == Occur::Should && msm > 1) {
      continue;
    }
    auto& bucket = _clauses[OccurIndex(occur)];
    const auto merge =
      occur == Occur::MustNot ? ScoreMergeType::Noop : _merge_type;
    changed |= Unique(
      bucket.postings,
      [](const auto& l, const auto& r) {
        return SamePosting(l.state.cookie, r.state.cookie) &&
               SameStats(l.stats, r.stats);
      },
      merge);
  }
  return changed;
}

uint32_t BooleanBuilder::MinEstimate(const Bucket& bucket,
                                     uint32_t docs) const noexcept {
  const auto postings = bucket.postings.View();
  const auto& filters = bucket.filters;
  auto least =
    postings.empty() ? docs : postings.front().state.cookie.docs_count;
  if (!filters.empty()) {
    least = std::min(least, filters.front()->EstimateMax());
  }
  return least;
}

uint32_t BooleanBuilder::MaxEstimate(const Bucket& bucket) const noexcept {
  const auto postings = bucket.postings.View();
  const auto& filters = bucket.filters;
  uint32_t widest =
    postings.empty() ? 0 : postings.front().state.cookie.docs_count;
  if (!filters.empty()) {
    widest = std::max(
      {widest, filters.front()->EstimateMax(), filters.back()->EstimateMax()});
  }
  return widest;
}

uint64_t BooleanBuilder::SumEstimate(const Bucket& bucket) const noexcept {
  uint64_t sum = 0;
  for (const auto& clause : bucket.postings.View()) {
    sum += clause.state.cookie.docs_count;
  }
  for (const auto& child : bucket.filters) {
    sum += child->EstimateMax();
  }
  return sum;
}

QueryBuilder::ptr BooleanBuilder::Finish() {
  FlattenAll();
  auto& must = _clauses[OccurIndex(Occur::Must)];
  auto& should = _clauses[OccurIndex(Occur::Should)];
  auto& must_not = _clauses[OccurIndex(Occur::MustNot)];
  if (_empty || should.size() < _msm) {
    return QueryBuilder::Empty(_memory);
  }
  auto msm = _msm;
  if (msm != 0 && msm == should.size()) {
    Append(must.postings, should.postings);
    Append(must.all_docs, should.all_docs);
    Append(must.filters, should.filters);
    _msm = msm = 0;
    FlattenAll();
    if (_empty) {
      return QueryBuilder::Empty(_memory);
    }
  }
  Order(must, true);
  Order(should, false);
  Order(must_not, false);
  absl::c_stable_partition(must_not.filters, [](const auto& filter) {
    return filter->Kind() != QueryKind::DocsMask;
  });

  if (Dedup(msm) && _empty) {
    return QueryBuilder::Empty(_memory);
  }
  for (auto& bucket : _clauses) {
    bucket.disjoint =
      count::Disjoint(_memory.Account(), bucket.postings.View());
  }
  if (must.postings.size() >= 2 && must.disjoint) {
    return QueryBuilder::Empty(_memory);
  }

  if (must_not.empty() && must.all_docs.empty() && should.all_docs.empty()) {
    const auto lone = [&](Bucket& bucket) -> QueryBuilder::ptr {
      if (bucket.postings.empty() && bucket.filters.size() == 1) {
        return QueryBuilder::ptr{
          std::exchange(bucket.filters.front(), nullptr)};
      }
      if (bucket.filters.empty() && bucket.postings.size() == 1) {
        const auto& clause = bucket.postings.View().front();
        return MakeTermQuery(_memory, _segment, clause.state.reader,
                             clause.state.cookie, clause.boost, clause.stats,
                             clause.group != 0);
      }
      return nullptr;
    };
    if (msm == 0 && should.empty()) {
      if (must.empty()) {
        auto all = MakeArenaUnique<AllQuery>(_memory, _segment, _boost);
        all->SetStats(_collector != nullptr ? _collector->Record()
                                            : detail::StatsRecord{});
        return all;
      }
      if (auto only = lone(must)) {
        return only;
      }
    } else if (msm == 1 && must.empty()) {
      if (auto only = lone(should)) {
        return only;
      }
    }
  }

  const auto matching_must =
    static_cast<uint32_t>(must.postings.size() + must.filters.size());
  const auto matching_should =
    static_cast<uint32_t>(should.postings.size() + should.filters.size());
  const auto matching_msm =
    msm - std::min<uint32_t>(
            msm, static_cast<uint32_t>(should.size()) - matching_should);

  const auto docs = static_cast<uint32_t>(_segment.Docs());

  const auto threshold_estimate = [&] {
    return ClampEstimate(SumEstimate(should) / matching_msm, _segment);
  };

  const auto some_of = [&](uint32_t most) -> Expected {
    return matching_msm == 1 ? AnyOf(should, docs)
                             : Expected{.min = 0, .share = ShareOf(most, docs)};
  };

  uint32_t estimate = docs;
  Expected expected{.min = docs, .share = 1.0};
  if (matching_must != 0) {
    estimate = MinEstimate(must, docs);
    expected = AllOf(must, docs);
    if (matching_msm != 0) {
      const auto threshold = threshold_estimate();
      estimate = std::min(estimate, threshold);
      const auto some = some_of(threshold);
      expected.min =
        expected.min + some.min > docs ? expected.min + some.min - docs : 0;
      expected.share *= some.share;
    }
  } else if (matching_msm != 0) {
    estimate = threshold_estimate();
    expected = some_of(estimate);
  } else if (!must_not.empty()) {
    if (must.all_docs.empty() && should.all_docs.empty()) {
      return QueryBuilder::Empty(_memory);
    }
    const uint64_t excluded = must_not.filters.empty() && must_not.disjoint
                                ? SumEstimate(must_not)
                                : MaxEstimate(must_not);
    estimate = docs - static_cast<uint32_t>(std::min<uint64_t>(docs, excluded));
  }
  if (!must_not.empty()) {
    const auto excluded = SumEstimate(must_not);
    expected.min = expected.min > excluded ? expected.min - excluded : 0;
    expected.share *= 1.0 - AnyOf(must_not, docs).share;
  }
  const auto least =
    static_cast<uint32_t>(std::min<uint64_t>(expected.min, estimate));
  const auto matches =
    std::clamp(static_cast<uint32_t>(
                 std::llround(expected.share * static_cast<double>(docs))),
               least, estimate);
  auto query = MakeArenaUnique<BooleanQuery>(
    _memory, _segment, ExactClauses(_memory.Account(), _clauses), msm,
    matching_msm, _boost, least, matches, estimate, _merge_type);
  query->SetStats(_collector != nullptr ? _collector->Record()
                                        : detail::StatsRecord{});
  return query;
}

score_t BooleanQuery::Absorbed(PlanMemory& memory,
                               ColumnArgsFetcher& fetcher) const {
  return AbsorbedOf(_clauses, _segment, _merge_type, memory, fetcher);
}

void BooleanQuery::Visit(PreparedStateVisitor& visitor, score_t boost) const {
  if (!visitor.Visit(*this, boost)) {
    return;
  }
  for (const auto occur : {Occur::Must, Occur::Should}) {
    const auto& bucket = _clauses[OccurIndex(occur)];
    for (const auto& clause : bucket.postings) {
      if (!visitor.Visit(clause.state, boost * clause.boost)) {
        return;
      }
    }
    for (const auto& child : bucket.filters) {
      child->Visit(visitor, boost);
    }
  }
}

}  // namespace irs
