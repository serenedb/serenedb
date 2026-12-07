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

#include <absl/algorithm/container.h>

#include <limits>
#include <span>
#include <utility>
#include <vector>

#include "iresearch/index/segment_view.hpp"
#include "iresearch/search/detail/bitset_build.hpp"
#include "iresearch/search/detail/bitset_of.hpp"
#include "iresearch/search/detail/boolean_groups.hpp"
#include "iresearch/search/detail/collect.hpp"
#include "iresearch/search/detail/exclusion_of.hpp"
#include "iresearch/search/detail/plan.hpp"
#include "iresearch/search/detail/resolve.hpp"
#include "iresearch/search/queries/multiterm_query.hpp"
#include "iresearch/utils/down_cast.hpp"
#include "iresearch/utils/owned.hpp"

namespace irs::detail {

inline bool ClauseTerms(const QueryBuilder& child, BitsetBuckets& out) {
  if (child.Kind() != QueryKind::Terms) {
    return false;
  }
  const auto& state = irs::utils::downCast<MultiTermQuery>(child).State();
  SDB_ASSERT(!state.Empty());
  const auto* const field = state.Reader();
  if (!field) {
    return false;
  }
  SDB_ASSERT(absl::c_none_of(state.Terms(), [](const auto& entry) {
    return entry.cookie.docs_count == 0;
  }));
  out.must.emplace_back(ClausesOf(*out.arena, state.Terms(), field));
  return true;
}

template<typename Term>
bool CollectConjunctionBuckets(std::span<const Term> terms,
                               std::span<const QueryBuilder* const> filters,
                               const TermReader* field, BitsetBuckets& out) {
  return VisitOrderedOf(
    terms, filters, true, 0, std::numeric_limits<size_t>::max(),
    [&](const Term& term) {
      out.must.emplace_back(
        ClausesOf(*out.arena, std::span<const Term>{&term, 1}, field));
      return true;
    },
    [&](const QueryBuilder& child) { return ClauseTerms(child, out); });
}

template<typename Result, typename P = NoPins, typename Term>
Result MakeConjunctionBitset(PlanMemory& memory, std::span<const Term> terms,
                             std::span<const QueryBuilder* const> filters,
                             const TermReader* field,
                             const SegmentView& segment, TableFilter* table) {
  SDB_ASSERT(terms.size() + filters.size() > 1);
  const auto* const doc = SegmentDoc(segment);
  auto local = ArenaAllocator{memory.Account()};
  BitsetBuckets buckets{BucketsArena<Result>(memory, local)};
  if (!CollectConjunctionBuckets(terms, filters, field, buckets)) {
    return {};
  }
  const auto docs_count = static_cast<doc_id_t>(segment.Docs());
  if (!TakeConjunctionFold(buckets, doc, docs_count,
                           HeadEstimate(terms, filters))) {
    return {};
  }
  return MakeBitsetNode<Result, P>(memory, std::move(buckets), doc, docs_count,
                                   table);
}

struct ExcludeFills {
  explicit ExcludeFills(ArenaAllocator& arena) : children{arena} {}

  ArenaAppender<const QueryBuilder*> children;
  double cost = 0;
};

template<typename Term>
void CollectExcludeBuckets(std::span<const Term> terms,
                           std::span<const QueryBuilder* const> filters,
                           const TermReader* field, doc_id_t docs_count,
                           BitsetBuckets& out, ExcludeFills& fills) {
  for (size_t i = 0; i != terms.size(); ++i) {
    out.must_not.emplace_back(ClauseOf(terms[i], field));
  }
  for (const auto& child : filters) {
    SDB_ASSERT(child);
    const auto clause = ChildClauseCost(*child, docs_count);
    fills.cost +=
      clause.fill +
      static_cast<double>(SegmentWindows(docs_count)) *
        (clause.nested ? kEagerNestedWindowCost : kEagerChildWindowCost);
    fills.children.emplace_back(child);
  }
}

inline bool PlanExcludeFills(PlanMemory& memory, const ExcludeFills& fills,
                             BitsetBuckets& out) {
  for (const auto* child : fills.children.View()) {
    auto node = child->PlanFill({.memory = memory}, ScoreMergeType::Noop);
    if (!node) {
      return false;
    }
    PushOwned(out.exclude_fills, std::move(node));
  }
  return true;
}

inline bool TakeExclusionFold(const BitsetBuckets& buckets,
                              const ExcludeFills& fills, const FoldEmit& emit,
                              const ExcludeCosts<PostingClause>& exclusion,
                              const duckdb::InputFile* doc, doc_id_t docs_count,
                              uint64_t candidates) noexcept {
  if (fills.children.empty() && buckets.masked == nullptr &&
      !buckets.NeedsSet() && !buckets.DenseLead(docs_count)) {
    return false;
  }
  const auto words = static_cast<double>(SegmentWords(docs_count));
  const auto docs = static_cast<double>(candidates);
  const auto must = buckets.must.View();
  const bool single = must.size() == 1 && must.front().size() == 1;
  double cost = words * kFoldWordCost;
  if (single) {
    cost += PostingBuildCost(must.front().front().state.cookie.docs_count,
                             docs_count, kSeedBuildCost);
  } else {
    cost += static_cast<double>(
      FoldConjunctionCost(must, 0, buckets.Seed(docs_count), docs_count));
  }
  for (const auto& clause : buckets.must_not.View()) {
    cost +=
      PostingBuildCost(clause.state.cookie.docs_count, docs_count, kClearCost);
  }
  cost += fills.cost + emit.word * words +
          (emit.docs ? DocsEmitCost(docs, words) : 0.0);
  double walk = static_cast<double>(WalkConjunctionCost(must, 0, candidates)) +
                exclusion.Sparse(emit.sparse_lead);
  if (single) {
    walk = std::min(walk, exclusion.WindowLead(docs, emit.docs, true));
  }
  size_t terms = buckets.must_not.size();
  for (const auto& clause : must) {
    terms += clause.size();
  }
  return TakeFold(cost < walk, terms, doc, docs_count);
}

template<typename Result, typename P = NoPins>
Result MakeBooleanBitset(PlanMemory& memory, const BooleanGroups& groups,
                         const SegmentView& segment, TableFilter* table,
                         doc_id_t span) {
  const auto docs_count = static_cast<doc_id_t>(segment.Docs());
  if (span < docs_count) {
    return {};
  }
  auto local = ArenaAllocator{memory.Account()};
  auto& arena = BucketsArena<Result>(memory, local);
  if (groups.must.empty() && groups.must_filters.empty()) {
    if (groups.should.empty() || !groups.must_not.empty() ||
        !groups.must_not_filters.empty() ||
        (!groups.should_filters.empty() && groups.should_fills == nullptr)) {
      return {};
    }
    const auto* const doc = DocOf(FieldOf(groups.should.front(), nullptr));
    if (!TakeBitset<Result>(groups.should, doc, docs_count)) {
      return {};
    }
    auto buckets = DisjunctionBuckets(arena, groups.should, nullptr);
    if (groups.should_fills != nullptr) {
      buckets.fills =
        std::exchange(*groups.should_fills, ArenaVector<FillNode*>{memory});
    }
    return MakeBitsetNode<Result, P>(memory, std::move(buckets), doc,
                                     docs_count, table);
  }
  if (!groups.should.empty() || !groups.should_filters.empty()) {
    return {};
  }
  SDB_ASSERT(groups.must.size() + groups.must_filters.size() > 1 ||
             !groups.must_not.empty() || !groups.must_not_filters.empty());
  const auto* const doc = SegmentDoc(segment);
  BitsetBuckets buckets{arena};
  if (!CollectConjunctionBuckets(groups.must, groups.must_filters, nullptr,
                                 buckets)) {
    return {};
  }
  if (groups.must_not.empty() && groups.must_not_filters.empty()) {
    if (!TakeConjunctionFold(buckets, doc, docs_count,
                             HeadEstimate(groups.must, groups.must_filters))) {
      return {};
    }
    return MakeBitsetNode<Result, P>(memory, std::move(buckets), doc,
                                     docs_count, table);
  }
  const auto candidates =
    IncludeCandidates(groups.must, groups.must_filters, segment);
  const auto split = SplitMask(groups.must_not_filters);
  ExcludeFills fills{local};
  CollectExcludeBuckets(groups.must_not, split.rest, nullptr, docs_count,
                        buckets, fills);
  if (split.masked) {
    buckets.masked = &segment;
    fills.cost += MaskClauseCost(segment, docs_count).fill;
  }
  const ExcludeCosts<PostingClause> exclusion{
    groups.must_not, groups.must_not_filters, candidates, candidates,
    docs_count,      ExcludeUse::PerDoc};
  if (!TakeExclusionFold(buckets, fills, kFoldEmit<Result>, exclusion, doc,
                         docs_count, candidates) ||
      !PlanExcludeFills(memory, fills, buckets)) {
    return {};
  }
  return MakeBitsetNode<Result, P>(memory, std::move(buckets), doc, docs_count,
                                   table);
}

}  // namespace irs::detail
