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

#include <algorithm>
#include <cstdint>
#include <span>
#include <tuple>
#include <utility>
#include <vector>

#include "iresearch/index/segment_view.hpp"
#include "iresearch/search/detail/boolean_bitset.hpp"
#include "iresearch/search/detail/boolean_builder.hpp"
#include "iresearch/search/detail/boolean_groups.hpp"
#include "iresearch/search/detail/collect.hpp"
#include "iresearch/search/detail/conjunction.hpp"
#include "iresearch/search/detail/exclusion_of.hpp"
#include "iresearch/search/detail/fill_posting_scored.hpp"
#include "iresearch/search/detail/make.hpp"
#include "iresearch/search/detail/make_term.hpp"
#include "iresearch/search/detail/plan.hpp"
#include "iresearch/search/detail/probe_leaves.hpp"
#include "iresearch/search/detail/resolve.hpp"
#include "iresearch/search/detail/scored_context.hpp"
#include "iresearch/search/detail/window_set.hpp"
#include "iresearch/search/detail/with_mask.hpp"
#include "iresearch/search/fill/all_docs.hpp"
#include "iresearch/search/fill/impl.hpp"
#include "iresearch/search/fill/leaves.hpp"
#include "iresearch/search/fill/set_leaves.hpp"
#include "iresearch/search/lead/family.hpp"
#include "iresearch/search/lead/impl.hpp"
#include "iresearch/search/lead/make.hpp"
#include "iresearch/search/lead/posting_scored.hpp"
#include "iresearch/search/probe/impl.hpp"
#include "iresearch/search/probe/leaves.hpp"
#include "iresearch/search/probe/make.hpp"
#include "iresearch/search/queries/boolean_query.hpp"
#include "iresearch/search/scorers/score_policy.hpp"
#include "iresearch/utils/empty.hpp"

namespace irs::detail::builder {

struct SparseInclude {
  LeadNode::ptr lead;
  std::span<const PostingClause> terms;
  std::span<const QueryBuilder::ptr> filters;
};

struct WindowInclude {
  std::span<const PostingClause> terms;
  const duckdb::InputFile* doc = nullptr;
  std::vector<FillNode::ptr> fills;
  Terms uniformity = Terms::Mixed;
};

template<typename Family, typename Ctx, typename P>
struct RequiredMaker {
  static Result<Family> Make(std::span<const PostingClause> must,
                             std::span<const QueryBuilder::ptr> must_filters,
                             std::span<const PostingClause> should,
                             std::span<const QueryBuilder::ptr> should_filters,
                             Terms uniformity, uint32_t min_match,
                             const SegmentView& segment, const Ctx& ctx,
                             ScoreMergeType merge, score_t absorbed);
};

template<typename Family, typename Ctx, typename P>
struct ExclusionMaker {
  static Result<Family> Make(SparseInclude& include, Exclusion& exclusion,
                             const SegmentView& segment, const Ctx& ctx,
                             ScoreMergeType merge);
};

template<typename Family, typename Ctx, typename P>
struct ExclusionWindowMaker {
  static Result<Family> Make(WindowInclude& include, Exclusion& exclusion,
                             const SegmentView& segment, const Ctx& ctx,
                             ScoreMergeType merge, score_t absorbed);
};

template<typename Family, typename Ctx>
struct NegationMaker {
  static Result<Family> Make(std::span<const PostingClause> excludes,
                             std::span<const QueryBuilder::ptr> exclude_filters,
                             const SegmentView& segment, uint64_t candidates,
                             const Ctx& ctx);
};

template<typename Family, typename Ctx>
struct ScoredNegationMaker {
  static Result<Family> Make(std::span<const PostingClause> excludes,
                             std::span<const QueryBuilder::ptr> exclude_filters,
                             const SegmentView& segment, const Ctx& ctx,
                             ScoreMergeType merge, score_t absorbed);
};

template<typename Family, typename Ctx>
Result<Family> MakeSparseExclusion(
  SparseInclude&& include, ExcludeUse use,
  std::span<const PostingClause> excludes,
  std::span<const QueryBuilder::ptr> exclude_filters,
  const SegmentView& segment, RowEstimate candidates, const Ctx& ctx,
  ScoreMergeType merge) {
  auto exclusion = PlanExclusion(use, excludes, exclude_filters, segment,
                                 candidates, candidates.most);
  if (!exclusion) {
    return {};
  }
  return ResolveExcludePins(exclusion->kind, segment,
                            [&]<typename P> -> Result<Family> {
                              return ExclusionMaker<Family, Ctx, P>::Make(
                                include, *exclusion, segment, ctx, merge);
                            });
}

template<typename Family, typename Ctx>
Result<Family> MakeSparseNegation(
  std::span<const PostingClause> exclude_terms,
  std::span<const QueryBuilder::ptr> exclude_filters,
  const SegmentView& segment, uint64_t candidates, const Ctx& ctx) {
  if (OnlyMask(exclude_terms, exclude_filters)) {
    return MakeWindowNegation<Family>(exclude_terms, exclude_filters, segment,
                                      ctx);
  }
  if (!SplitMask(exclude_filters).masked) {
    auto driven = lead::MakeAllDocs(segment);
    if (!driven) {
      return {};
    }
    return MakeSparseExclusion<Family>(
      {.lead = std::move(driven)}, ExcludeUse::PerDoc, exclude_terms,
      exclude_filters, segment, candidates, ctx, ScoreMergeType::Noop);
  }
  auto exclusion =
    PlanMaskLedExclusion(exclude_terms, exclude_filters, segment, candidates);
  if (!exclusion) {
    return {};
  }
  return ResolveDocsMask(
    segment, [&]<DocsMaskType Mask>(Mask docs_mask) -> Result<Family> {
      const auto make =
        [&]<typename Exclude>(auto&& exclude) -> Result<Family> {
        return Family::template MakeSparse<LiveDocs<Mask>, utils::Empty,
                                           utils::Empty, Exclude>(
          ctx, ScoreMergeType::Noop, utils::Empty{},
          std::forward_as_tuple(std::move(docs_mask),
                                static_cast<doc_id_t>(segment.Docs())),
          std::forward_as_tuple(), std::forward_as_tuple(),
          std::forward<decltype(exclude)>(exclude));
      };
      if (exclusion->kind == ExcludeKind::Folded) {
        return make.template operator()<probe::BitsetDocs>(
          std::forward_as_tuple(std::move(exclusion->set)));
      }
      return BuildExcludeRest<Result<Family>, NoPins, false>(*exclusion, make);
    });
}

template<typename Family, typename Ctx>
Result<Family> MakeExclusionWindow(const BooleanQuery& query, const Ctx& ctx,
                                   ScoreMergeType merge, score_t absorbed,
                                   RowEstimate candidates) {
  const auto& segment = query.Segment();
  const std::span must = query.Terms(Occur::Must);
  const std::span must_filters = query.Queries(Occur::Must);
  const std::span excludes = query.Terms(Occur::MustNot);
  const std::span exclude_filters = query.Queries(Occur::MustNot);
  SDB_ASSERT(!excludes.empty() || !exclude_filters.empty());
  WindowInclude include;
  if constexpr (kScoredPlan<Family, Ctx>) {
    const std::span should = query.Terms(Occur::Should);
    const std::span should_filters = query.Queries(Occur::Should);
    std::span<const QueryBuilder::ptr> filters;
    if (must.empty() && must_filters.empty()) {
      if (should.empty() && should_filters.empty()) {
        return ScoredNegationMaker<Family, Ctx>::Make(
          excludes, exclude_filters, segment, ctx, merge, absorbed);
      }
      if (query.MinShouldMatch() != 1) {
        return {};
      }
      include.terms = should;
      include.uniformity = query.Uniformity(Occur::Should);
      filters = should_filters;
    } else if (must.empty() && must_filters.size() == 1 && should.empty() &&
               should_filters.empty()) {
      filters = must_filters;
    } else {
      return {};
    }
    if (!CollectDense(include.terms, filters, nullptr, include.doc,
                      include.fills, [&](const QueryBuilder& filter) {
                        return filter.PlanFill(Family::Scoring(ctx), merge);
                      })) {
      return {};
    }
  } else {
    SDB_ASSERT(!must.empty() || !must_filters.empty());
    const auto docs_count = static_cast<doc_id_t>(segment.Docs());
    if (must.size() + must_filters.size() != 1) {
      if (!must_filters.empty() ||
          !(kWindowBatches<Family> ? BatchedConjunction(must, docs_count)
                                   : DenseConjunction(must, docs_count))) {
        return {};
      }
      include.terms = must;
    } else if (!must.empty()) {
      const ExcludeCosts costs{excludes,   exclude_filters,
                               candidates, candidates.most,
                               docs_count, ExcludeUse::PerDoc};
      if (!costs.TakesWindowLead(Family::kWindowLeadDrains,
                                 Family::kSparseLeadCost,
                                 Family::kWindowLeadRefills, candidates.most)) {
        return {};
      }
      include.terms = must;
    } else {
      auto node = must_filters.front()->PlanFill({}, ScoreMergeType::Noop);
      if (!node) {
        return {};
      }
      include.fills.emplace_back(std::move(node));
    }
  }
  auto exclusion =
    PlanWindowExclusion(excludes, exclude_filters, segment, candidates);
  if (!exclusion) {
    return {};
  }
  return ResolveExcludePins(
    exclusion->kind, segment, [&]<typename P> -> Result<Family> {
      return ExclusionWindowMaker<Family, Ctx, P>::Make(
        include, *exclusion, segment, ctx, merge, absorbed);
    });
}

template<typename Family, typename Ctx>
Result<Family> MakeExclusion(const BooleanQuery& query, const Ctx& ctx,
                             ScoreMergeType merge, score_t absorbed) {
  const auto& segment = query.Segment();
  const std::span must = query.Terms(Occur::Must);
  const std::span must_filters = query.Queries(Occur::Must);
  const std::span should = query.Terms(Occur::Should);
  const std::span should_filters = query.Queries(Occur::Should);
  const std::span excludes = query.Terms(Occur::MustNot);
  const std::span exclude_filters = query.Queries(Occur::MustNot);
  const auto min_match = query.MinShouldMatch();
  SDB_ASSERT(!excludes.empty() || !exclude_filters.empty());
  const bool no_must = must.empty() && must_filters.empty();
  auto candidates = IncludeCandidates(must, must_filters, segment);
  if (no_must && min_match != 0) {
    candidates = std::min(candidates, LeadCandidates(should, should_filters));
  }
  const RowEstimate rows{
    candidates,
    no_must || FoldReachesSegment(static_cast<doc_id_t>(segment.Docs()))
      ? candidates
      : RowsKept(must, must_filters, segment.Docs(), segment)};
  const auto sparse = [&](SparseInclude&& include,
                          ExcludeUse use) -> Result<Family> {
    return MakeSparseExclusion<Family>(std::move(include), use, excludes,
                                       exclude_filters, segment, rows, ctx,
                                       merge);
  };
  const auto required = [&]<typename LeadCtx>(
                          const LeadCtx& lead_ctx, Terms uniformity,
                          ScoreMergeType lead_merge,
                          score_t lead_absorbed) -> Result<Family> {
    auto lead = ResolvePins<InputAxis>(
      std::forward_as_tuple(SegmentDoc(segment)),
      [&]<typename P> -> LeadNode::ptr {
        return RequiredMaker<lead::Family, LeadCtx, P>::Make(
          must, must_filters, should, should_filters, uniformity, min_match,
          segment, lead_ctx, lead_merge, lead_absorbed);
      });
    if (!lead) {
      return {};
    }
    return sparse({.lead = std::move(lead)}, ExcludeUse::PerDoc);
  };
  if constexpr (kScoredPlan<Family, Ctx>) {
    if constexpr (Family::kRoot) {
      if (auto windowed =
            MakeExclusionWindow<Family>(query, ctx, merge, absorbed, rows)) {
        return windowed;
      }
    }
    if (absorbed == 0 && should.empty() && should_filters.empty() &&
        must.size() == 1 && must_filters.empty() &&
        ScoresPerDocTerm(must.front())) {
      return sparse({.terms = must},
                    Family::kRoot ? ExcludeUse::PerBlock : ExcludeUse::PerDoc);
    }
    return required(ScoredCtx{Family::Scoring(ctx)},
                    query.Uniformity(Occur::Should), query.MergeType(),
                    absorbed);
  } else {
    if (min_match != 0) {
      return required(utils::Empty{}, Terms::Mixed, ScoreMergeType::Noop,
                      score_t{0});
    }
    if (no_must) {
      if constexpr (requires {
                      Family::MakeNegation(query, segment, candidates, ctx);
                    }) {
        return Family::MakeNegation(query, segment, candidates, ctx);
      } else {
        return NegationMaker<Family, Ctx>::Make(excludes, exclude_filters,
                                                segment, candidates, ctx);
      }
    }
    if (auto folded = MakeBitset<Family>({.must = must,
                                          .must_filters = must_filters,
                                          .must_not = excludes,
                                          .must_not_filters = exclude_filters},
                                         segment, ctx)) {
      return folded;
    }
    if (auto windowed =
          MakeExclusionWindow<Family>(query, ctx, merge, absorbed, rows)) {
      return windowed;
    }
    if (must.size() + must_filters.size() > 1) {
      if (auto folded = MakeConjunctionBitset<LeadNode::ptr>(
            must, must_filters, segment, nullptr)) {
        return sparse({.lead = std::move(folded)}, ExcludeUse::PerDoc);
      }
    } else if (must.empty()) {
      auto lead = must_filters.front()->PlanLead({});
      if (!lead) {
        return {};
      }
      return sparse({.lead = std::move(lead)}, ExcludeUse::PerDoc);
    }
    return sparse({.terms = must, .filters = must_filters}, ExcludeUse::PerDoc);
  }
}

template<typename Family, typename Ctx>
Result<Family> Make(const BooleanQuery& query, const Ctx& ctx,
                    ScoreMergeType merge) {
  score_t absorbed = 0;
  if constexpr (kScoredPlan<Family, Ctx>) {
    const auto& scored = Family::Scoring(ctx);
    SDB_ASSERT(scored.fetcher);
    absorbed = query.Absorbed(*scored.fetcher);
  }
  if (!query.Terms(Occur::MustNot).empty() ||
      !query.Queries(Occur::MustNot).empty()) {
    return MakeExclusion<Family>(query, ctx, merge, absorbed);
  }
  if constexpr (kScoredPlan<Family, Ctx>) {
    if constexpr (Family::kWrapsMerge) {
      if (const auto own = query.MergeType(); own != merge) {
        auto child = Make<Family>(query, ctx, own);
        if (!child) {
          return {};
        }
        return Family::WrapMerge(merge, std::move(child));
      }
    }
  }
  return ResolvePins<InputAxis>(
    std::forward_as_tuple(SegmentDoc(query.Segment())),
    [&]<typename P> -> Result<Family> {
      return RequiredMaker<Family, Ctx, P>::Make(
        query.Terms(Occur::Must), query.Queries(Occur::Must),
        query.Terms(Occur::Should), query.Queries(Occur::Should),
        query.Uniformity(Occur::Should), query.MinShouldMatch(),
        query.Segment(), ctx, merge, absorbed);
    });
}

}  // namespace irs::detail::builder
namespace irs::detail {

template<typename Family, typename Ctx>
typename Family::Result BooleanMaker<Family, Ctx>::Make(
  const BooleanQuery& query, const Ctx& ctx) {
  if constexpr (kProbePlan<Family>) {
    if constexpr (kScoredPlan<Family, Ctx>) {
      const auto& segment = query.Segment();
      return probe::MakeBoolean(
        query, Family::Interrogations(ctx),
        TermScoring{
          .recipe = {.segment = &segment, .fetcher = ctx.scored.fetcher},
          .merge = query.MergeType(),
        },
        ctx.scored);
    } else {
      return probe::MakeBoolean(query, Family::Interrogations(ctx), NoScoring{},
                                ScoredCtx{});
    }
  } else {
    return builder::Make<Family>(query, ctx, MergeOf(query, ctx));
  }
}

}  // namespace irs::detail
