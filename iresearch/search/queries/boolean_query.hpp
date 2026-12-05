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

#pragma once

#include <array>
#include <cstdint>
#include <limits>
#include <span>
#include <utility>

#include "iresearch/formats/posting_meta.hpp"
#include "iresearch/search/detail/plan.hpp"
#include "iresearch/search/detail/resolve.hpp"
#include "iresearch/search/filters/boolean_filter.hpp"
#include "iresearch/search/queries/query_builder_impl.hpp"
#include "iresearch/search/queries/term_state.hpp"
#include "iresearch/utils/down_cast.hpp"
#include "iresearch/utils/resource_manager.hpp"
#include "iresearch/utils/type_limits.hpp"

namespace irs {

struct TermReader;

class BooleanQuery : public QueryBuilderImpl<BooleanQuery> {
 public:
  using Filters = ManagedVector<QueryBuilder::ptr>;

  struct PreparedBucket {
    ManagedVector<detail::PostingClause> postings;
    ManagedVector<detail::AllDocsClause> all_docs;
    Filters filters;
    detail::Terms uniformity = detail::Terms::Mixed;
    bool disjoint = false;

    explicit PreparedBucket(IResourceManager& memory)
      : postings{{memory}}, all_docs{{memory}}, filters{{memory}} {}

    size_t size() const noexcept {
      return postings.size() + all_docs.size() + filters.size();
    }
    bool empty() const noexcept { return size() == 0; }
  };

  using Clauses = std::array<PreparedBucket, kNumOccur>;

  BooleanQuery(const SegmentView& segment, Clauses&& clauses,
               uint32_t declared_msm, uint32_t min_should_match, score_t boost,
               uint32_t estimate_min, uint32_t estimate_matches,
               uint32_t estimate, ScoreMergeType merge_type)
    : QueryBuilderImpl{segment, estimate, QueryKind::Boolean},
      _clauses{std::move(clauses)},
      _declared_msm{declared_msm},
      _min_should_match{min_should_match},
      _boost{boost},
      _merge_type{merge_type} {
    SDB_ASSERT(estimate_min <= estimate_matches &&
               estimate_matches <= estimate);
    _estimate_min = estimate_min;
    _estimate_matches = estimate_matches;
    _postings = 0;
    _leaves = 0;
    for (const auto& bucket : _clauses) {
      for (const auto& posting : bucket.postings) {
        _postings += posting.state.cookie.docs_count;
      }
      _leaves += static_cast<uint32_t>(bucket.postings.size());
      for (const auto& child : bucket.filters) {
        _postings += child->Postings();
        _leaves += child->Leaves();
      }
    }
  }

  void Visit(PreparedStateVisitor& visitor, score_t boost) const final;

  score_t Boost() const noexcept final { return _boost; }

  const PreparedBucket& Bucket(Occur occur) const noexcept {
    return _clauses[OccurIndex(occur)];
  }

  std::span<const detail::PostingClause> Terms(Occur occur) const noexcept {
    return _clauses[OccurIndex(occur)].postings;
  }

  std::span<const QueryBuilder::ptr> Queries(Occur occur) const noexcept {
    return _clauses[OccurIndex(occur)].filters;
  }

  detail::Terms Uniformity(Occur occur) const noexcept {
    return _clauses[OccurIndex(occur)].uniformity;
  }

  uint32_t MinShouldMatch() const noexcept { return _min_should_match; }

  uint32_t DeclaredMinShouldMatch() const noexcept { return _declared_msm; }

  score_t Absorbed(ColumnArgsFetcher& fetcher) const noexcept;

  ScoreMergeType MergeType() const noexcept { return _merge_type; }

  template<typename TermCb, typename QueryCb>
  bool VisitHead(Occur occur, TermCb&& term_cb, QueryCb&& query_cb) const {
    const auto& bucket = _clauses[OccurIndex(occur)];
    return detail::VisitOrderedOf(
      std::span<const detail::PostingClause>{bucket.postings},
      std::span<const QueryBuilder::ptr>{bucket.filters}, occur == Occur::Must,
      0, 1, std::forward<TermCb>(term_cb), std::forward<QueryCb>(query_cb));
  }

  static PreparedBucket& Steal(const BooleanQuery& query,
                               Occur occur) noexcept {
    return const_cast<BooleanQuery&>(query)._clauses[OccurIndex(occur)];
  }

  void SetVisitOnly(QueryBuilder::ptr visit_only) noexcept {
    _visit_only = std::move(visit_only);
  }

  static QueryBuilder::ptr TakeVisitOnly(const BooleanQuery& query) noexcept {
    return std::move(const_cast<BooleanQuery&>(query)._visit_only);
  }

 private:
  Clauses _clauses;
  QueryBuilder::ptr _visit_only;
  uint32_t _declared_msm;
  uint32_t _min_should_match;
  score_t _boost;
  ScoreMergeType _merge_type;
};

extern template class QueryBuilderImpl<BooleanQuery>;

class VisitOnlyQuery : public QueryBuilder {
 public:
  VisitOnlyQuery(const SegmentView& segment,
                 ManagedVector<detail::PostingClause>&& terms,
                 BooleanQuery::Filters&& filters) noexcept
    : QueryBuilder{segment, 0, QueryKind::Empty},
      _terms{std::move(terms)},
      _filters{std::move(filters)} {}

  static bool Is(const QueryBuilder& query) noexcept {
    return QueryBuilder::IsEmpty(query) &&
           &query != QueryBuilder::Empty().get();
  }

  static VisitOnlyQuery& Of(const QueryBuilder& query) noexcept {
    SDB_ASSERT(Is(query));
    return const_cast<VisitOnlyQuery&>(
      irs::utils::downCast<VisitOnlyQuery>(query));
  }

  ManagedVector<detail::PostingClause>& Terms() noexcept { return _terms; }
  BooleanQuery::Filters& Filters() noexcept { return _filters; }

  void Visit(PreparedStateVisitor& visitor, score_t boost) const final;

  score_t Boost() const noexcept final { return kNoBoost; }

  count::Root::ptr PlanCount(const count::Context& ctx) const final {
    return Empty()->PlanCount(ctx);
  }
  docs::Root::ptr PlanDocs(const docs::Context& ctx) const final {
    return Empty()->PlanDocs(ctx);
  }
  hits::Root::ptr PlanScored(const hits::Context& ctx) const final {
    return Empty()->PlanScored(ctx);
  }
  top::Root::ptr PlanTop(const top::Context& ctx) const final {
    return Empty()->PlanTop(ctx);
  }
  lead::Node::ptr PlanLead(const detail::ScoredCtx& ctx) const final {
    return Empty()->PlanLead(ctx);
  }
  probe::Node::ptr PlanProbe(const detail::ScoredCtx& ctx,
                             uint64_t interrogations) const final {
    return Empty()->PlanProbe(ctx, interrogations);
  }
  fill::Node::ptr PlanFill(const detail::ScoredCtx& ctx,
                           ScoreMergeType merge) const final {
    return Empty()->PlanFill(ctx, merge);
  }

 private:
  ManagedVector<detail::PostingClause> _terms;
  BooleanQuery::Filters _filters;
};

class BooleanBuilder {
 public:
  BooleanBuilder(const SegmentView& segment, IResourceManager& memory,
                 uint32_t min_should_match, score_t boost,
                 ScoreMergeType merge_type,
                 PrepareCollector* collector = nullptr,
                 bool needs_terms = false)
    : _clauses{BooleanQuery::PreparedBucket{memory},
               BooleanQuery::PreparedBucket{memory},
               BooleanQuery::PreparedBucket{memory}},
      _visit_terms{{memory}},
      _visit_filters{{memory}},
      _segment{segment},
      _memory{memory},
      _collector{collector},
      _msm{min_should_match},
      _boost{boost},
      _merge_type{merge_type},
      _needs_terms{needs_terms} {}

  void Add(QueryBuilder::ptr query, Occur occur);

  void AddTerm(const TermReader* reader, const PostingMeta& meta, score_t boost,
               Occur occur, detail::StatsRecord stats);

  void Inherit(const BooleanQuery& nested);

  QueryBuilder::ptr Finish();

 private:
  void Push(BooleanQuery::PreparedBucket& bucket, const TermReader* reader,
            const PostingMeta& meta, score_t boost, detail::StatsRecord stats,
            uint32_t group);

  bool Absorb(QueryKind kind, Occur occur);

  bool KeepsTerms() const noexcept { return _collector || _needs_terms; }

  bool KeepsVisitOnly(Occur occur) const noexcept {
    return _needs_terms && occur != Occur::MustNot;
  }

  void TakeVisitOnly(QueryBuilder::ptr visit_only);

  bool HasVisitOnly() const noexcept {
    return !_visit_terms.empty() || !_visit_filters.empty();
  }

  QueryBuilder::ptr MakeVisitOnly();

  QueryBuilder::ptr Unmatched();

  bool SplicesTerms(Occur occur) const noexcept {
    return occur == Occur::MustNot || (occur == Occur::Should && _msm == 1);
  }

  bool Scores(const QueryBuilder& child, Occur occur) const noexcept {
    return _collector && occur != Occur::MustNot && child.Scores();
  }

  const BooleanQuery* Dissolves(const QueryBuilder& child,
                                Occur occur) const noexcept;

  void FlattenAll();

  void Merge(const BooleanQuery& nested, Occur to);

  void MergeBucket(BooleanQuery::PreparedBucket& from, Occur to);

  void Order(BooleanQuery::PreparedBucket& bucket, bool ascending);

  bool Dedup(uint32_t msm);

  uint32_t MinEstimate(const BooleanQuery::PreparedBucket& bucket,
                       uint32_t docs) const noexcept;
  uint32_t MaxEstimate(
    const BooleanQuery::PreparedBucket& bucket) const noexcept;
  uint64_t SumEstimate(
    const BooleanQuery::PreparedBucket& bucket) const noexcept;

  BooleanQuery::Clauses _clauses;
  ManagedVector<detail::PostingClause> _visit_terms;
  BooleanQuery::Filters _visit_filters;
  const SegmentView& _segment;
  IResourceManager& _memory;
  PrepareCollector* _collector;
  uint32_t _msm;
  score_t _boost;
  ScoreMergeType _merge_type;
  uint32_t _groups = 0;
  bool _needs_terms = false;
  bool _empty = false;
};

}  // namespace irs
