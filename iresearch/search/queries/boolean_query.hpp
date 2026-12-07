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
#include "iresearch/utils/memory.hpp"
#include "iresearch/utils/owned.hpp"
#include "iresearch/utils/query_memory.hpp"
#include "iresearch/utils/tracked.hpp"
#include "iresearch/utils/type_limits.hpp"

namespace irs {

struct TermReader;

class BooleanQuery : public QueryBuilderImpl<BooleanQuery> {
 public:
  struct PreparedBucket {
    std::span<const detail::PostingClause> postings;
    std::span<const detail::AllDocsClause> all_docs;
    std::span<const QueryBuilder*> filters;
    detail::Terms uniformity = detail::Terms::Mixed;
    bool disjoint = false;

    size_t size() const noexcept {
      return postings.size() + all_docs.size() + filters.size();
    }
    bool empty() const noexcept { return size() == 0; }
  };

  using Clauses = std::array<PreparedBucket, kNumOccur>;

  static void Destroy(Clauses& clauses) noexcept {
    for (auto& bucket : clauses) {
      DestroyEach(bucket.filters);
    }
    clauses = {};
  }

  struct PreparedClauses {
    PreparedClauses() = default;
    PreparedClauses(PreparedClauses&& other) noexcept
      : clauses{std::exchange(other.clauses, {})},
        storage{std::move(other.storage)} {}
    PreparedClauses& operator=(PreparedClauses&&) = delete;
    ~PreparedClauses() { Destroy(clauses); }

    Clauses clauses;
    TrackedUniquePtr<byte_type[]> storage;
  };

  BooleanQuery(const SegmentView& segment, PreparedClauses&& prepared,
               uint32_t declared_msm, uint32_t min_should_match, score_t boost,
               uint32_t estimate_min, uint32_t estimate_matches,
               uint32_t estimate, ScoreMergeType merge_type)
    : QueryBuilderImpl{segment, estimate, QueryKind::Boolean},
      _clauses{std::exchange(prepared.clauses, {})},
      _storage{std::move(prepared.storage)},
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

  std::span<const QueryBuilder* const> Queries(Occur occur) const noexcept {
    return _clauses[OccurIndex(occur)].filters;
  }

  detail::Terms Uniformity(Occur occur) const noexcept {
    return _clauses[OccurIndex(occur)].uniformity;
  }

  uint32_t MinShouldMatch() const noexcept { return _min_should_match; }

  uint32_t DeclaredMinShouldMatch() const noexcept { return _declared_msm; }

  score_t Absorbed(PlanMemory& memory, ColumnArgsFetcher& fetcher) const;

  ScoreMergeType MergeType() const noexcept { return _merge_type; }

  ~BooleanQuery() override { Destroy(_clauses); }

  template<typename TermCb, typename QueryCb>
  bool VisitHead(Occur occur, TermCb&& term_cb, QueryCb&& query_cb) const {
    const auto& bucket = _clauses[OccurIndex(occur)];
    return detail::VisitOrderedOf(
      bucket.postings, bucket.filters, occur == Occur::Must, 0, 1,
      std::forward<TermCb>(term_cb), std::forward<QueryCb>(query_cb));
  }

 private:
  Clauses _clauses;
  TrackedUniquePtr<byte_type[]> _storage;
  uint32_t _declared_msm;
  uint32_t _min_should_match;
  score_t _boost;
  ScoreMergeType _merge_type;
};

extern template class QueryBuilderImpl<BooleanQuery>;

class BooleanBuilder {
 public:
  struct Bucket {
    explicit Bucket(ArenaAllocator& arena)
      : postings{arena}, all_docs{arena}, filters{arena} {}

    ArenaAppender<detail::PostingClause> postings;
    ArenaAppender<detail::AllDocsClause> all_docs;
    ArenaVector<const QueryBuilder*> filters;
    bool disjoint = false;

    size_t size() const noexcept {
      return postings.size() + all_docs.size() + filters.size();
    }
    bool empty() const noexcept { return size() == 0; }
  };

  BooleanBuilder(QueryMemory& memory, const SegmentView& segment,
                 uint32_t min_should_match, score_t boost,
                 ScoreMergeType merge_type,
                 PrepareCollector* collector = nullptr,
                 bool needs_terms = false)
    : _local{ArenaAllocator{memory.Account()}},
      _clauses{Bucket{_local}, Bucket{_local}, Bucket{_local}},
      _memory{memory},
      _segment{segment},
      _collector{collector},
      _msm{min_should_match},
      _boost{boost},
      _merge_type{merge_type},
      _needs_terms{needs_terms} {}

  ~BooleanBuilder() {
    for (auto& bucket : _clauses) {
      DestroyEach(bucket.filters);
    }
  }

  void Add(QueryBuilder::ptr query, Occur occur);

  void AddTerm(const TermReader* reader, const PostingMeta& meta, score_t boost,
               Occur occur, detail::StatsRecord stats);

  void Inherit(const BooleanQuery& nested);

  QueryBuilder::ptr Finish();

 private:
  void Push(Bucket& bucket, const TermReader* reader, const PostingMeta& meta,
            score_t boost, detail::StatsRecord stats, uint32_t group);

  bool Absorb(QueryKind kind, Occur occur);

  bool KeepsTerms() const noexcept { return _collector || _needs_terms; }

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

  void MergeBucket(const BooleanQuery::PreparedBucket& from, Occur to);

  void Order(Bucket& bucket, bool ascending);

  bool Dedup(uint32_t msm);

  uint32_t MinEstimate(const Bucket& bucket, uint32_t docs) const noexcept;
  uint32_t MaxEstimate(const Bucket& bucket) const noexcept;
  uint64_t SumEstimate(const Bucket& bucket) const noexcept;

  ArenaAllocator _local;
  std::array<Bucket, kNumOccur> _clauses;
  QueryMemory& _memory;
  const SegmentView& _segment;
  PrepareCollector* _collector;
  uint32_t _msm;
  score_t _boost;
  ScoreMergeType _merge_type;
  uint32_t _groups = 0;
  bool _needs_terms = false;
  bool _empty = false;
};

}  // namespace irs
