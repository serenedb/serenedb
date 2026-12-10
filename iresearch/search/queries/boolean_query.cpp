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

#include <algorithm>
#include <array>
#include <cmath>
#include <iterator>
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

template<typename Clauses, typename Same>
bool Unique(Clauses& clauses, Same same, ScoreMergeType merge) {
  if (clauses.size() < 2) {
    return false;
  }
  size_t kept = 0;
  for (size_t i = 1; i != clauses.size(); ++i) {
    if (same(clauses[kept], clauses[i])) {
      Fold(clauses[kept], clauses[i], merge);
      continue;
    }
    clauses[++kept] = std::move(clauses[i]);
  }
  const auto removed = clauses.size() != kept + 1;
  clauses.erase(clauses.begin() + static_cast<ptrdiff_t>(kept + 1),
                clauses.end());
  return removed;
}

score_t AbsorbedOf(const BooleanQuery::Clauses& clauses,
                   const SegmentView& segment, ScoreMergeType merge,
                   ColumnArgsFetcher& fetcher) {
  score_t out = 0;
  bool any = false;
  for (const auto occur : {Occur::Must, Occur::Should}) {
    for (const auto& clause : clauses[OccurIndex(occur)].all_docs) {
      const auto& record = clause.stats;
      if (record.stats == nullptr) {
        continue;
      }
      const auto one = detail::AllDocsScore(segment, clause, &fetcher);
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

void Classify(BooleanQuery::PreparedBucket& bucket) {
  bool all_per_doc = true;
  bool any_per_doc = false;
  bool bounded = true;
  for (const auto& clause : bucket.postings) {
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
  bucket.uniformity = bounded        ? detail::Terms::Bounded
                      : all_per_doc  ? detail::Terms::Scored
                      : !any_per_doc ? detail::Terms::Constant
                                     : detail::Terms::Mixed;
}

template<typename To, typename From>
void Append(To& to, From& from) {
  to.insert(to.end(), std::make_move_iterator(from.begin()),
            std::make_move_iterator(from.end()));
  from.clear();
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
void ForEachMatching(const BooleanQuery::PreparedBucket& bucket, Fn&& fn) {
  for (const auto& clause : bucket.postings) {
    fn(uint64_t{clause.state.cookie.docs_count},
       uint64_t{clause.state.cookie.docs_count});
  }
  for (const auto& child : bucket.filters) {
    fn(uint64_t{child->EstimateMin()}, uint64_t{child->EstimateMatches()});
  }
}

Expected AllOf(const BooleanQuery::PreparedBucket& bucket, uint32_t docs) {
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

Expected AnyOf(const BooleanQuery::PreparedBucket& bucket, uint32_t docs) {
  uint64_t least = 0;
  double miss = 1.0;
  ForEachMatching(bucket, [&](uint64_t min, uint64_t matches) {
    least = std::max(least, min);
    miss *= 1.0 - ShareOf(matches, docs);
  });
  return {.min = least, .share = 1.0 - miss};
}

}  // namespace

void BooleanBuilder::Push(BooleanQuery::PreparedBucket& bucket,
                          const TermReader* reader, const PostingMeta& meta,
                          score_t boost, detail::StatsRecord stats,
                          uint32_t group) {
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

void BooleanBuilder::TakeVisitOnly(QueryBuilder::ptr visit_only) {
  if (!visit_only) {
    return;
  }
  auto& query = VisitOnlyQuery::Of(*visit_only);
  Append(_visit_terms, query.Terms());
  Append(_visit_filters, query.Filters());
}

QueryBuilder::ptr BooleanBuilder::MakeVisitOnly() {
  return memory::make_tracked<VisitOnlyQuery>(
    _memory, _segment, std::move(_visit_terms), std::move(_visit_filters));
}

QueryBuilder::ptr BooleanBuilder::Unmatched() {
  if (!_needs_terms) {
    return QueryBuilder::Empty();
  }
  for (const auto occur : {Occur::Must, Occur::Should}) {
    auto& bucket = _clauses[OccurIndex(occur)];
    Append(_visit_terms, bucket.postings);
    Append(_visit_filters, bucket.filters);
  }
  if (!HasVisitOnly()) {
    return QueryBuilder::Empty();
  }
  return MakeVisitOnly();
}

void BooleanBuilder::AddTerm(const TermReader* reader, const PostingMeta& meta,
                             score_t boost, Occur occur,
                             detail::StatsRecord stats) {
  if (_empty) {
    if (KeepsVisitOnly(occur) && meta.docs_count != 0) {
      _visit_terms.emplace_back(TermState{reader, meta}, boost, 0, stats);
    }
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
  if (query && VisitOnlyQuery::Is(*query) && KeepsVisitOnly(occur)) {
    TakeVisitOnly(std::move(query));
  }
  if (_empty) {
    if (query && !QueryBuilder::IsEmpty(*query) && KeepsVisitOnly(occur)) {
      _visit_filters.emplace_back(std::move(query));
    }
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
    const auto& multi = irs::utils::downCast<MultiTermQuery>(*query);
    if (Scores(*query, occur) && multi.MergeType() != _merge_type) {
      bucket.filters.emplace_back(std::move(query));
      return;
    }
    const auto& state = multi.State();
    const auto boost = multi.Boost();
    const uint32_t group = state.HasRangePostings() ? ++_groups : 0;
    if (occur == Occur::MustNot) {
      for (const auto& entry : state.Terms()) {
        Push(bucket, state.Reader(), entry.cookie, kNoBoost, {}, group);
      }
      return;
    }
    const auto* const scorer = multi.Stats().scorer;
    for (const auto& entry : state.Terms()) {
      Push(bucket, state.Reader(), entry.cookie, boost * entry.boost,
           detail::StatsRecord{entry.stats, entry.stats ? scorer : nullptr},
           group);
    }
    return;
  }
  bucket.filters.emplace_back(std::move(query));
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
        const auto child = std::move(filters[i]);
        Merge(irs::utils::downCast<BooleanQuery>(*child), occur);
        changed = true;
      }
      std::erase_if(filters,
                    [](const QueryBuilder::ptr& child) { return !child; });
    }
  }
}

void BooleanBuilder::MergeBucket(BooleanQuery::PreparedBucket& from, Occur to) {
  if (to == Occur::MustNot && !from.all_docs.empty()) {
    _empty = true;
    return;
  }
  auto& bucket = _clauses[OccurIndex(to)];
  const uint32_t base = _groups;
  for (auto& clause : from.postings) {
    if (clause.group != 0) {
      clause.group += base;
      _groups = std::max(_groups, clause.group);
    }
  }
  Append(bucket.postings, from.postings);
  Append(bucket.all_docs, from.all_docs);
  for (auto& clause : from.filters) {
    Add(std::move(clause), to);
  }
  from.filters.clear();
}

void BooleanBuilder::Inherit(const BooleanQuery& nested) {
  if (_needs_terms) {
    TakeVisitOnly(BooleanQuery::TakeVisitOnly(nested));
  }
  for (const auto occur : kAllOccur) {
    MergeBucket(BooleanQuery::Steal(nested, occur), occur);
  }
}

void BooleanBuilder::Merge(const BooleanQuery& nested, Occur to) {
  if (KeepsVisitOnly(to)) {
    TakeVisitOnly(BooleanQuery::TakeVisitOnly(nested));
  }
  switch (to) {
    case Occur::Must:
      MergeBucket(BooleanQuery::Steal(nested, Occur::Must), Occur::Must);
      MergeBucket(BooleanQuery::Steal(nested, Occur::MustNot), Occur::MustNot);
      return;
    case Occur::Should:
    case Occur::MustNot:
      MergeBucket(BooleanQuery::Steal(nested, Occur::Should), to);
      return;
  }
  SDB_UNREACHABLE();
}

void BooleanBuilder::Order(BooleanQuery::PreparedBucket& bucket,
                           bool ascending) {
  absl::c_sort(bucket.postings, [=](const auto& l, const auto& r) {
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

uint32_t BooleanBuilder::MinEstimate(const BooleanQuery::PreparedBucket& bucket,
                                     uint32_t docs) const noexcept {
  auto least = bucket.postings.empty()
                 ? docs
                 : bucket.postings.front().state.cookie.docs_count;
  if (!bucket.filters.empty()) {
    least = std::min(least, bucket.filters.front()->EstimateMax());
  }
  return least;
}

uint32_t BooleanBuilder::MaxEstimate(
  const BooleanQuery::PreparedBucket& bucket) const noexcept {
  uint32_t widest = bucket.postings.empty()
                      ? 0
                      : bucket.postings.front().state.cookie.docs_count;
  if (!bucket.filters.empty()) {
    widest = std::max({widest, bucket.filters.front()->EstimateMax(),
                       bucket.filters.back()->EstimateMax()});
  }
  return widest;
}

uint64_t BooleanBuilder::SumEstimate(
  const BooleanQuery::PreparedBucket& bucket) const noexcept {
  uint64_t sum = 0;
  for (const auto& clause : bucket.postings) {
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
    return Unmatched();
  }
  auto msm = _msm;
  if (msm != 0 && msm == should.size()) {
    Append(must.postings, should.postings);
    Append(must.all_docs, should.all_docs);
    Append(must.filters, should.filters);
    _msm = msm = 0;
    FlattenAll();
    if (_empty) {
      return Unmatched();
    }
  }
  Order(must, true);
  Order(should, false);
  Order(must_not, false);
  absl::c_stable_partition(must_not.filters, [](const auto& filter) {
    return filter->Kind() != QueryKind::DocsMask;
  });

  if (Dedup(msm) && _empty) {
    return Unmatched();
  }
  for (auto& bucket : _clauses) {
    bucket.disjoint = count::Disjoint(bucket.postings);
  }
  if (must.postings.size() >= 2 && must.disjoint) {
    return Unmatched();
  }

  if (must_not.empty() && must.all_docs.empty() && should.all_docs.empty()) {
    const auto lone =
      [&](BooleanQuery::PreparedBucket& bucket) -> QueryBuilder::ptr {
      if (bucket.postings.empty() && bucket.filters.size() == 1) {
        return std::move(bucket.filters.front());
      }
      if (bucket.filters.empty() && bucket.postings.size() == 1) {
        const auto& clause = bucket.postings.front();
        return MakeTermQuery(_memory, _segment, clause.state.reader,
                             clause.state.cookie, clause.boost, clause.stats,
                             clause.group != 0);
      }
      return nullptr;
    };
    const bool bare = !HasVisitOnly();
    if (msm == 0 && should.empty()) {
      if (must.empty()) {
        auto all = memory::make_tracked<AllQuery>(_memory, _segment, _boost);
        all->SetStats(_collector != nullptr ? _collector->Record()
                                            : detail::StatsRecord{});
        if (bare) {
          return all;
        }
        must.filters.emplace_back(std::move(all));
      } else if (bare) {
        if (auto only = lone(must)) {
          return only;
        }
      }
    } else if (bare && msm == 1 && must.empty()) {
      if (auto only = lone(should)) {
        return only;
      }
    }
  }

  for (const auto occur : kAllOccur) {
    Classify(_clauses[OccurIndex(occur)]);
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
      return Unmatched();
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
  auto query = memory::make_tracked<BooleanQuery>(
    _memory, _segment, std::move(_clauses), msm, matching_msm, _boost, least,
    matches, estimate, _merge_type);
  query->SetStats(_collector != nullptr ? _collector->Record()
                                        : detail::StatsRecord{});
  if (HasVisitOnly()) {
    query->SetVisitOnly(MakeVisitOnly());
  }
  return query;
}

score_t BooleanQuery::Absorbed(ColumnArgsFetcher& fetcher) const noexcept {
  return AbsorbedOf(_clauses, _segment, _merge_type, fetcher);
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
  if (_visit_only) {
    _visit_only->Visit(visitor, boost);
  }
}

void VisitOnlyQuery::Visit(PreparedStateVisitor& visitor, score_t boost) const {
  for (const auto& clause : _terms) {
    if (!visitor.Visit(clause.state, boost * clause.boost)) {
      return;
    }
  }
  for (const auto& child : _filters) {
    child->Visit(visitor, boost);
  }
}

}  // namespace irs
