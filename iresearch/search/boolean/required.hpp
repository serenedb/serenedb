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

#include <cstdint>
#include <span>
#include <tuple>
#include <utility>

#include "iresearch/search/boolean/planner.hpp"
#include "iresearch/utils/meta/down_cast.hpp"

namespace irs::detail::builder {

template<typename Family, typename F>
Result<Family> ResolveBoostArity(size_t size, F&& f) {
  if constexpr (Family::kBoostArity) {
    return Resolve<ArityAxis<kTailArity, kTailFloor>>(size, std::forward<F>(f));
  } else {
    return f.template operator()<0>();
  }
}

template<typename Family, typename Ctx>
auto ScoringFor(const SegmentView& segment, const Ctx& ctx,
                ScoreMergeType merge, Terms uniformity) {
  if constexpr (kScoredPlan<Family, Ctx>) {
    return ScoringOf<Family>(segment, ctx, merge, uniformity);
  } else {
    return NoScoring{};
  }
}

template<typename Family, typename Ctx>
auto ScoreFor(ScoreMergeType merge, score_t absorbed) {
  if constexpr (kScoredPlan<Family, Ctx>) {
    return Scored{merge, absorbed};
  } else {
    return utils::Empty{};
  }
}

inline const BooleanQuery* OnlyScores(const QueryBuilder& query,
                                      ScoreMergeType merge) noexcept {
  if (query.Kind() != QueryKind::Boolean || !query.Scores()) {
    return nullptr;
  }
  const auto& group = utils::downCast<BooleanQuery>(query);
  const auto& should = group.Bucket(Occur::Should);
  const bool only = should.size() != should.all_docs.size() &&
                    group.MinShouldMatch() == 0 && group.MergeType() == merge &&
                    group.Bucket(Occur::Must).empty() &&
                    group.Bucket(Occur::MustNot).empty();
  return only ? &group : nullptr;
}

template<typename Family, typename P, typename Ctx>
Result<Family> MakeConjunction(
  std::span<const PostingClause> must,
  std::span<const QueryBuilder::ptr> must_filters,
  std::span<const PostingClause> should,
  std::span<const QueryBuilder::ptr> should_filters, Terms uniformity,
  uint32_t min_match, const SegmentView& segment, const Ctx& ctx,
  ScoreMergeType merge, score_t absorbed) {
  const bool no_must = must.empty() && must_filters.empty();
  const bool optional = (!should.empty() || !should_filters.empty()) &&
                        (kScoredPlan<Family, Ctx> || min_match != 0);
  SDB_ASSERT(!no_must || optional);
  auto score = ScoreFor<Family, Ctx>(merge, absorbed);
  const auto conjunction = [&]<typename Make>(Make&& make) -> Result<Family> {
    return BuildSparseConjunction<Family, P>(
      must, must_filters, segment, ctx,
      ScoringFor<Family>(segment, ctx, merge, Terms::Mixed),
      std::forward<Make>(make));
  };
  if constexpr (kScoredPlan<Family, Ctx>) {
    if (optional && min_match == 0) {
      if constexpr (requires { &Family::MakeBoosted; }) {
        if (auto boosted =
              Family::MakeBoosted(must, must_filters, should, should_filters,
                                  segment, ctx, merge, absorbed)) {
          return boosted;
        }
      }
      if constexpr (kScoredLeadWindow<Family>) {
        if (must_filters.empty() && should_filters.empty()) {
          if (auto windowed = MakeScoredLeadWindow<Family, P>(
                must, should, segment,
                ScoringFor<Family>(segment, ctx, merge, uniformity), ctx,
                absorbed)) {
            return windowed;
          }
        }
      }
    }
    bool own_sum = false;
    if (!optional && absorbed == 0 && !must_filters.empty() &&
        must.size() + must_filters.size() != 1) {
      if (const auto* group = OnlyScores(*must_filters.back(), merge)) {
        must_filters = must_filters.first(must_filters.size() - 1);
        should = group->Terms(Occur::Should);
        should_filters = group->Queries(Occur::Should);
        uniformity = group->Uniformity(Occur::Should);
        score.absorbed = group->Absorbed(*Family::Scoring(ctx).fetcher);
        own_sum = true;
      }
    }
    if (own_sum || (optional && min_match == 0)) {
      const auto recipe = RecipeOf<Family>(segment, ctx);
      return BuildProbeLeaves<Result<Family>, P>(
        should, should_filters, nullptr, segment,
        IncludeCandidates(must, must_filters, segment), ProbeOrder::Densest,
        TermScoring{.scorer = nullptr,
                    .boost = kNoBoost,
                    .uniformity = uniformity,
                    .recipe = recipe},
        probe::ScoredClauseOf(segment, Family::Scoring(ctx), recipe),
        [&]<typename Leaf, bool Notes = false>(size_t size,
                                               auto&& init) -> Result<Family> {
          return ResolveBoostArity<Family>(
            size, [&]<size_t N> -> Result<Family> {
              using Boost = probe::BoostLeaves<Leaf, N, Notes && N == 0>;
              const auto boost = std::forward_as_tuple(
                size, std::forward<decltype(init)>(init), own_sum);
              if (no_must) {
                auto all = lead::MakeAllScored(segment, 0);
                if (!all) {
                  return {};
                }
                return Family::template MakeSparse<lead::Erased, utils::Empty,
                                                   Boost, utils::Empty>(
                  ctx, merge, score, std::forward_as_tuple(std::move(all)),
                  std::forward_as_tuple(), boost, std::forward_as_tuple());
              }
              return conjunction([&]<typename Head, typename Tail>(
                                   auto&& head, auto&& tail) -> Result<Family> {
                return Family::template MakeSparse<Head, Tail, Boost,
                                                   utils::Empty>(
                  ctx, merge, score, std::forward<decltype(head)>(head),
                  std::forward<decltype(tail)>(tail), boost,
                  std::forward_as_tuple());
              });
            });
        });
    }
  }
  SDB_ASSERT(!no_must);
  if (!optional) {
    if (must.size() + must_filters.size() == 1 && absorbed == 0) {
      return must.empty()
               ? Family::PlanChild(*must_filters.front(), ctx, merge)
               : Family::MakePosting(must.front(), segment, ctx, merge);
    }
    if constexpr (!kScoredPlan<Family, Ctx>) {
      if (must_filters.empty() &&
          FoldBeatsWindow(
            must.size(),
            [&](size_t i) -> uint64_t { return CookieOf(must[i]).docs_count; },
            segment.Docs())) {
        if (auto folded = MakeBitset<Family>({.must = must}, segment, ctx)) {
          return folded;
        }
      }
      if (auto windowed = MakeWindowConjunction<Family, P>(must, must_filters,
                                                           segment, ctx)) {
        return windowed;
      }
      if (!must_filters.empty()) {
        if (auto folded = MakeBitset<Family>(
              {.must = must, .must_filters = must_filters}, segment, ctx)) {
          return folded;
        }
      }
    }
    return conjunction([&]<typename Head, typename Tail>(
                         auto&& head, auto&& tail) -> Result<Family> {
      return Family::template MakeSparse<Head, Tail, utils::Empty,
                                         utils::Empty>(
        ctx, merge, score, std::forward<decltype(head)>(head),
        std::forward<decltype(tail)>(tail), std::forward_as_tuple(),
        std::forward_as_tuple());
    });
  }
  const auto candidates = IncludeCandidates(must, must_filters, segment);
  ScoredCtx child;
  if constexpr (kScoredPlan<Family, Ctx>) {
    child = Family::Scoring(ctx);
  }
  auto held = probe::MakeOptional(
    should, should_filters, min_match, segment, candidates,
    ScoringFor<Family>(segment, ctx, merge, uniformity), child, score_t{0});
  if (!held) {
    return {};
  }
  if constexpr (!kScoredPlan<Family, Ctx>) {
    if (must.size() + must_filters.size() > 1) {
      if (auto folded = MakeConjunctionBitset<LeadNode::ptr>(
            must, must_filters, segment, nullptr)) {
        return Family::template MakeSparse<lead::Erased, utils::Empty,
                                           probe::Erased, utils::Empty>(
          ctx, merge, score, std::forward_as_tuple(std::move(folded)),
          std::forward_as_tuple(), std::forward_as_tuple(std::move(held)),
          std::forward_as_tuple());
      }
    }
  }
  return conjunction([&]<typename Head, typename Tail>(
                       auto&& head, auto&& tail) -> Result<Family> {
    return Family::template MakeSparse<Head, Tail, probe::Erased, utils::Empty>(
      ctx, merge, score, std::forward<decltype(head)>(head),
      std::forward<decltype(tail)>(tail),
      std::forward_as_tuple(std::move(held)), std::forward_as_tuple());
  });
}

template<typename Family, typename Ctx, typename P>
Result<Family> RequiredMaker<Family, Ctx, P>::Make(
  std::span<const PostingClause> must,
  std::span<const QueryBuilder::ptr> must_filters,
  std::span<const PostingClause> should,
  std::span<const QueryBuilder::ptr> should_filters, Terms uniformity,
  uint32_t min_match, const SegmentView& segment, const Ctx& ctx,
  ScoreMergeType merge, score_t absorbed) {
  const bool optional = (!should.empty() || !should_filters.empty()) &&
                        (kScoredPlan<Family, Ctx> || min_match != 0);
  if (must.empty() && must_filters.empty() && (!optional || min_match != 0)) {
    if (!optional) {
      return Family::MakeAll(segment, ctx, merge, absorbed);
    }
    const auto scoring = ScoringFor<Family>(segment, ctx, merge, uniformity);
    if (min_match == 1) {
      return MakeDisjunction<Family, P>(should, should_filters, nullptr,
                                        segment, scoring, ctx, absorbed);
    }
    return MakeThreshold<Family, P>(should, should_filters, segment, min_match,
                                    scoring, ctx, absorbed);
  }
  return MakeConjunction<Family, P>(must, must_filters, should, should_filters,
                                    uniformity, min_match, segment, ctx, merge,
                                    absorbed);
}

}  // namespace irs::detail::builder
