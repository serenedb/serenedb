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

#include <absl/algorithm/container.h>

#include <algorithm>
#include <cmath>
#include <cstdint>
#include <iresearch/common/fault_points.hpp>
#include <limits>
#include <optional>
#include <span>
#include <utility>
#include <vector>

#include "iresearch/index/segment_view.hpp"
#include "iresearch/search/detail/bitset_build.hpp"
#include "iresearch/search/detail/bitset_of.hpp"
#include "iresearch/search/detail/collect.hpp"
#include "iresearch/search/detail/exclusion_of.hpp"
#include "iresearch/search/detail/resolve.hpp"
#include "iresearch/search/detail/window_set.hpp"
#include "iresearch/search/queries/boolean_query.hpp"
#include "iresearch/search/queries/multiterm_query.hpp"
#include "iresearch/search/scorers/all_docs_score.hpp"
#include "iresearch/search/top/make.hpp"
#include "iresearch/utils/down_cast.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

namespace irs::top {
namespace {

constexpr double kNestedMatchesPerHit = 30.0;
constexpr uint64_t kNestedOthersOverLead = 8;
constexpr uint64_t kConstantLeadDensity = 16;

bool BoundedPosting(const irs::detail::PostingClause& posting) noexcept {
  return irs::detail::ScoresOf(posting, nullptr) &&
         irs::detail::BoundsOf(*posting.state.reader);
}

bool BoundedDisjunction(const QueryBuilder& child, NestedClause& out) noexcept {
  if (child.Kind() != QueryKind::Boolean) {
    return false;
  }
  const auto& nested = irs::utils::downCast<BooleanQuery>(child);
  const auto& should = nested.Bucket(Occur::Should);
  if (nested.MergeType() != ScoreMergeType::Sum ||
      nested.MinShouldMatch() != 1 || !nested.Bucket(Occur::Must).empty() ||
      !nested.Bucket(Occur::MustNot).empty() || !should.filters.empty() ||
      !should.all_docs.empty() ||
      nested.Uniformity(Occur::Should) != irs::detail::Terms::Bounded) {
    return false;
  }
  const std::span<const irs::detail::PostingClause> terms{should.postings};
  if (terms.size() < 2) {
    return false;
  }
  out = {.terms = terms, .docs = nested.EstimateMax()};
  return true;
}

bool ConstantTerms(const QueryBuilder& child, const SegmentView& segment,
                   const Context& ctx, NestedClause& out) {
  if (child.Kind() != QueryKind::Terms) {
    return false;
  }
  const auto& query = irs::utils::downCast<MultiTermQuery>(child);
  const auto& state = query.State();
  const auto* const field = state.Reader();
  const auto* const scorer = query.Stats(ScoredOf(ctx)).scorer;
  const auto merge = query.MergeType();
  if (merge == ScoreMergeType::Noop || field == nullptr || scorer == nullptr ||
      irs::detail::UniformityOf(*field, scorer) !=
        irs::detail::Terms::Constant) {
    return false;
  }
  const auto boost = query.Boost();
  score_t bound = 0;
  for (const auto& entry : state.Terms()) {
    if (entry.stats == nullptr) {
      return false;
    }
    const auto score = irs::detail::ConstantTermOf(
      segment, *field,
      irs::detail::ScoreArgs{.scorer = scorer,
                             .stats = entry.stats,
                             .fetcher = &ctx.fetcher,
                             .boost = entry.boost * boost});
    bound = merge == ScoreMergeType::Max ? std::max(bound, score)
                                         : bound + std::max(score, score_t{0});
  }
  out = {.docs = query.EstimateMax(), .constant = &child, .bound = bound};
  return true;
}

bool PhraseOf(const QueryBuilder& child, NestedClause& out) noexcept {
  if (child.Kind() != QueryKind::Phrase) {
    return false;
  }
  out = {.docs = child.EstimateMax(), .phrase = &child};
  return true;
}

std::optional<NestedPlan> PlanNested(
  std::span<const irs::detail::PostingClause> terms,
  std::span<const QueryBuilder::ptr> filters, const SegmentView& segment,
  const Context& ctx) {
  SDB_ASSERT(!filters.empty());
  if (terms.size() + filters.size() < 2) {
    return std::nullopt;
  }
  NestedPlan plan;
  auto& clauses = plan.clauses;
  clauses.reserve(terms.size() + filters.size());
  if (!irs::detail::VisitOrderedOf(
        terms, filters, true, 0, std::numeric_limits<size_t>::max(),
        [&](const irs::detail::PostingClause& term) {
          if (!BoundedPosting(term)) {
            return false;
          }
          clauses.push_back({.terms = std::span{&term, 1},
                             .docs = term.state.cookie.docs_count});
          return true;
        },
        [&](const QueryBuilder& child) {
          auto& clause = clauses.emplace_back();
          return BoundedDisjunction(child, clause) ||
                 ConstantTerms(child, segment, ctx, clause) ||
                 PhraseOf(child, clause);
        })) {
    return std::nullopt;
  }
  const auto lead = std::find_if(
    clauses.begin(), clauses.end(), [](const NestedClause& clause) {
      return clause.constant == nullptr && clause.phrase == nullptr;
    });
  if (lead == clauses.end() ||
      std::any_of(clauses.begin(), lead, [](const NestedClause& clause) {
        return clause.phrase != nullptr;
      })) {
    return std::nullopt;
  }
  std::rotate(clauses.begin(), lead, lead + 1);
  std::stable_partition(
    clauses.begin() + 1, clauses.end(),
    [](const NestedClause& clause) { return clause.phrase == nullptr; });
  const auto docs = static_cast<double>(segment.Docs());
  double share = 1.0;
  uint64_t others = 0;
  bool constants = false;
  bool phrases = false;
  for (size_t i = 1; i != clauses.size(); ++i) {
    share *= static_cast<double>(clauses[i].docs) / docs;
    others += clauses[i].docs;
    constants = constants || clauses[i].constant != nullptr;
    phrases = phrases || clauses[i].phrase != nullptr;
  }
  if (clauses.size() != 2 &&
      others < kNestedOthersOverLead * clauses.front().docs) {
    return std::nullopt;
  }
  if (constants &&
      clauses.front().docs * kConstantLeadDensity < segment.Docs()) {
    return std::nullopt;
  }
  const double matches =
    static_cast<double>(clauses.front().docs) * std::sqrt(share);
  if (matches < static_cast<double>(ctx.k) * kNestedMatchesPerHit) {
    return std::nullopt;
  }
  plan.walks = constants ? Walks::Never : Walks::Learned;
  plan.erased = constants || phrases;
  if (!plan.erased) {
    return plan;
  }
  plan.fills.resize(clauses.size());
  plan.phrases.resize(clauses.size());
  for (size_t i = 1; i != clauses.size(); ++i) {
    if (clauses[i].phrase != nullptr) {
      plan.phrases[i] = MakeConjunctionClause(*clauses[i].phrase, ctx);
      if (!plan.phrases[i]) {
        return std::nullopt;
      }
    } else if (clauses[i].constant != nullptr) {
      plan.fills[i] =
        clauses[i].constant->PlanFill(ScoredOf(ctx), ScoreMergeType::Sum);
      if (!plan.fills[i]) {
        return std::nullopt;
      }
    }
  }
  return plan;
}

ConjunctionPlan PlanConjunction(
  std::span<const irs::detail::PostingClause> terms, const SegmentView& segment,
  const Context& ctx) {
  const uint32_t docs = segment.Docs();
  const uint64_t lead_docs = terms.front().state.cookie.docs_count;
  const bool dense = irs::detail::DenseConjunction(terms, docs);
  ConjunctionPlan plan{.terms = terms};
  plan.walks = !PruneByBounds(ctx) ? Walks::Always
               : !dense && (terms.size() == 2 ||
                            lead_docs * irs::detail::kScoreFirstInverse >= docs)
                 ? Walks::Never
                 : Walks::Learned;
  if (dense) {
    plan.joined.reserve(terms.size() - 1);
    for (size_t i = 1; i != terms.size(); ++i) {
      if (!irs::detail::DensePosting(terms[i].state.cookie.docs_count, docs)) {
        plan.joined.push_back(i);
      }
    }
    plan.windowed = !plan.joined.empty();
  }
  return plan;
}

}  // namespace

Root::ptr MakePrunedConjunction(
  std::span<const irs::detail::PostingClause> terms,
  std::span<const QueryBuilder::ptr> filters, irs::detail::Terms uniformity,
  std::span<const irs::detail::PostingClause> excludes,
  std::span<const QueryBuilder::ptr> exclude_filters,
  const SegmentView& segment, const Context& ctx) {
  const auto excluded = [&](uint64_t lead_docs) {
    return irs::detail::PlanExclusion(irs::detail::ExcludeUse::PerBlock,
                                      excludes, exclude_filters, segment,
                                      lead_docs, lead_docs);
  };
  if (!filters.empty()) {
    auto plan = PlanNested(terms, filters, segment, ctx);
    if (!plan) {
      return {};
    }
    auto exclusion = excluded(plan->clauses.front().docs);
    if (!exclusion) {
      return {};
    }
    return irs::detail::ResolveExcludePins(
      exclusion->kind, segment, [&]<typename P> -> Root::ptr {
        return NestedPrunedConjunctionMaker<P>::Make(*plan, *exclusion, segment,
                                                     ctx);
      });
  }
  if (terms.size() < 2 || uniformity != irs::detail::Terms::Bounded) {
    return {};
  }
  auto exclusion = excluded(terms.front().state.cookie.docs_count);
  if (!exclusion) {
    return {};
  }
  const auto plan = PlanConjunction(terms, segment, ctx);
  return irs::detail::ResolveExcludePins(
    exclusion->kind, segment, [&]<typename P> -> Root::ptr {
      return PrunedConjunctionMaker<P>::Make(plan, *exclusion, segment, ctx);
    });
}

Root::ptr MakePrunedUnion(std::span<const irs::detail::PostingClause> terms,
                          std::span<const QueryBuilder::ptr> filters,
                          irs::detail::Terms uniformity,
                          std::span<const irs::detail::PostingClause> excludes,
                          std::span<const QueryBuilder::ptr> exclude_filters,
                          const SegmentView& segment, const Context& ctx) {
  SDB_ASSERT(terms.size() + filters.size() > 1);
  if (uniformity != irs::detail::Terms::Bounded ||
      !absl::c_all_of(terms, [](const irs::detail::PostingClause& term) {
        return irs::detail::ScoresOf(term, nullptr);
      })) {
    return {};
  }
  SDB_IF_FAILURE("irs::PruningIterator") {
    THROW_SQL_ERROR(ERR_MSG("intentional debug error"));
  }
  std::vector<UnionMember::ptr> members;
  std::vector<uint32_t> costs;
  auto postings = irs::detail::SumDocs(terms);
  if (!filters.empty()) {
    members.reserve(terms.size() + filters.size());
    costs.reserve(terms.size() + filters.size());
    for (const auto& term : terms) {
      members.push_back(MakeUnionMember(term, segment, ctx));
      costs.push_back(term.state.cookie.docs_count);
    }
    for (const auto& filter : filters) {
      auto member = MakeUnionMember(*filter, ctx);
      if (!member) {
        return {};
      }
      members.push_back(std::move(member));
      costs.push_back(filter->EstimateMax());
      postings += costs.back();
    }
  }
  const auto candidates = std::min<uint64_t>(postings, segment.Docs());
  auto exclusion = irs::detail::PlanExclusion(irs::detail::ExcludeUse::PerBlock,
                                              excludes, exclude_filters,
                                              segment, candidates, candidates);
  if (!exclusion) {
    return {};
  }
  if (!members.empty()) {
    return irs::detail::ResolveExcludeKind(
      exclusion->kind, segment, [&]<typename P> -> Root::ptr {
        return PrunedUnionMaker<P>::Make(members, costs, *exclusion, segment,
                                         ctx);
      });
  }
  return irs::detail::ResolveExcludePins(
    exclusion->kind, segment, [&]<typename P> -> Root::ptr {
      return PrunedDisjunctionMaker<P>::Make(terms, *exclusion, segment, ctx);
    });
}

}  // namespace irs::top
