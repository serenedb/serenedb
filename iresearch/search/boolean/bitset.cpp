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

#include "iresearch/search/boolean/bitset.hpp"

#include <algorithm>
#include <limits>
#include <vector>

#include "iresearch/search/boolean/exclusion_of.hpp"
#include "iresearch/search/plan/collect.hpp"
#include "iresearch/search/queries/multiterm.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "iresearch/utils/meta/down_cast.hpp"

namespace irs::detail {
namespace {

bool ClauseTerms(const QueryBuilder& child,
                 TrackedVector<PostingClause>& terms) {
  if (child.Kind() != QueryKind::Terms) {
    return false;
  }
  const auto& state = irs::utils::downCast<MultiTermQuery>(child).State();
  SDB_ASSERT(!state.Empty());
  const auto* const field = state.Reader();
  if (!field) {
    return false;
  }
  terms.reserve(state.TermsSize());
  for (const auto& entry : state.Terms()) {
    SDB_ASSERT(entry.cookie.docs_count != 0);
    terms.emplace_back(TermState{field, entry.cookie});
  }
  return true;
}

bool CollectConjunctionBuckets(std::span<const PostingClause> terms,
                               std::span<const QueryBuilder::ptr> filters,
                               BitsetBuckets& out) {
  out.must.reserve(terms.size() + filters.size());
  return VisitOrderedOf(
    terms, filters, true, 0, std::numeric_limits<size_t>::max(),
    [&](const PostingClause& term) {
      out.must.emplace_back().emplace_back(term);
      return true;
    },
    [&](const QueryBuilder& child) {
      return ClauseTerms(child, out.must.emplace_back());
    });
}

double ExcludeFillsCost(std::span<const QueryBuilder::ptr> filters,
                        doc_id_t docs_count) noexcept {
  double cost = 0;
  for (const auto& child : filters) {
    SDB_ASSERT(child);
    const auto clause = ChildClauseCost(*child, docs_count);
    cost += clause.fill +
            static_cast<double>(SegmentWindows(docs_count)) *
              (clause.nested ? kEagerNestedWindowCost : kEagerChildWindowCost);
  }
  return cost;
}

bool PlanExcludeFills(std::span<const QueryBuilder::ptr> filters,
                      BitsetBuckets& out) {
  out.exclude_fills.reserve(filters.size());
  for (const auto& child : filters) {
    auto node = child->PlanFill({}, ScoreMergeType::Noop);
    if (!node) {
      return false;
    }
    out.exclude_fills.emplace_back(std::move(node));
  }
  return true;
}

bool TakeExclusionFold(const BitsetBuckets& buckets, bool fills,
                       double fills_cost, const FoldEmit& emit,
                       const ExcludeCosts& exclusion,
                       const duckdb::InputFile* doc, doc_id_t docs_count,
                       uint64_t candidates) noexcept {
  if (!fills && buckets.masked == nullptr && !buckets.NeedsSet() &&
      !buckets.DenseLead(docs_count)) {
    return TakeTermsFold(buckets, doc, docs_count);
  }
  const auto words = static_cast<double>(SegmentWords(docs_count));
  const auto docs = static_cast<double>(candidates);
  const bool single =
    buckets.must.size() == 1 && buckets.must.front().size() == 1;
  double cost = words * kFoldWordCost;
  if (single) {
    cost +=
      PostingBuildCost(buckets.must.front().front().state.cookie.docs_count,
                       docs_count, kSeedBuildCost);
  } else {
    cost += static_cast<double>(FoldConjunctionCost(
      buckets.must, 0, buckets.Seed(docs_count), docs_count));
  }
  for (const auto& clause : buckets.must_not) {
    cost +=
      PostingBuildCost(clause.state.cookie.docs_count, docs_count, kClearCost);
  }
  cost += fills_cost + emit.word * words +
          (emit.docs ? DocsEmitCost(docs, words) : 0.0);
  double walk =
    static_cast<double>(WalkConjunctionCost(buckets.must, 0, candidates)) +
    exclusion.Sparse(emit.sparse_lead);
  if (single) {
    walk = std::min(walk, exclusion.WindowLead(docs, emit.docs, true));
  }
  size_t terms = buckets.must_not.size();
  for (const auto& clause : buckets.must) {
    terms += clause.size();
  }
  return TakeWholeFold(cost < walk, terms, doc, docs_count);
}

}  // namespace

std::optional<BitsetBuckets> PlanConjunctionFold(
  std::span<const PostingClause> terms,
  std::span<const QueryBuilder::ptr> filters, const SegmentView& segment) {
  SDB_ASSERT(terms.size() + filters.size() > 1);
  BitsetBuckets buckets;
  if (!CollectConjunctionBuckets(terms, filters, buckets) ||
      !TakeConjunctionFold(buckets, SegmentDoc(segment),
                           static_cast<doc_id_t>(segment.Docs()),
                           HeadEstimate(terms, filters))) {
    return std::nullopt;
  }
  return buckets;
}

std::optional<BitsetBuckets> PlanBooleanFold(const BooleanGroups& groups,
                                             const SegmentView& segment,
                                             uint64_t fold_postings,
                                             const FoldEmit& emit) {
  const auto docs_count = static_cast<doc_id_t>(segment.Docs());
  const auto* const doc = SegmentDoc(segment);
  if (groups.must.empty() && groups.must_filters.empty()) {
    if (groups.should.empty() || !groups.must_not.empty() ||
        !groups.must_not_filters.empty() ||
        (!groups.should_filters.empty() && groups.should_fills == nullptr) ||
        !TakeBitset(groups.should, doc, docs_count, fold_postings)) {
      return std::nullopt;
    }
    auto buckets = DisjunctionBuckets(groups.should, nullptr);
    if (groups.should_fills != nullptr) {
      buckets.fills = std::move(*groups.should_fills);
    }
    return buckets;
  }
  if (!groups.should.empty() || !groups.should_filters.empty()) {
    return std::nullopt;
  }
  SDB_ASSERT(groups.must.size() + groups.must_filters.size() > 1 ||
             !groups.must_not.empty() || !groups.must_not_filters.empty());
  if (groups.must_not.empty() && groups.must_not_filters.empty()) {
    return PlanConjunctionFold(groups.must, groups.must_filters, segment);
  }
  BitsetBuckets buckets;
  if (!CollectConjunctionBuckets(groups.must, groups.must_filters, buckets)) {
    return std::nullopt;
  }
  const auto candidates =
    IncludeCandidates(groups.must, groups.must_filters, segment);
  const auto split = SplitMask(groups.must_not_filters);
  buckets.must_not.assign(groups.must_not.begin(), groups.must_not.end());
  auto fills_cost = ExcludeFillsCost(split.rest, docs_count);
  if (split.masked) {
    buckets.masked = &segment;
    fills_cost += MaskClauseCost(segment, docs_count).fill;
  }
  const ExcludeCosts exclusion{groups.must_not, groups.must_not_filters,
                               candidates,      candidates,
                               docs_count,      ExcludeUse::PerDoc};
  if (!TakeExclusionFold(buckets, !split.rest.empty(), fills_cost, emit,
                         exclusion, doc, docs_count, candidates) ||
      !PlanExcludeFills(split.rest, buckets)) {
    return std::nullopt;
  }
  return buckets;
}

}  // namespace irs::detail
