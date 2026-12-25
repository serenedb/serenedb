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

#include "iresearch/search/detail/boolean_planner.hpp"
#include "iresearch/search/lead/family.hpp"
#include "iresearch/search/lead/posting_scored.hpp"

namespace irs::detail::builder {

template<typename Family, typename Ctx, typename P>
Result<Family> ExclusionMaker<Family, Ctx, P>::Make(const BooleanQuery& query,
                                                    const Ctx& ctx,
                                                    ScoreMergeType merge,
                                                    score_t absorbed) {
  }
  if constexpr (kScoredPlan<Family, Ctx>) {
    const auto& posting = must.front();
    const auto& own = *posting.state.reader;
    const auto* const doc = DocOf(own);
    const auto recipe = RecipeOf<Family>(segment, ctx);
    return Resolve<P>(DocOf(own), [&]<typename Input> -> Result<Family> {
      return BuildExcludesOf<Result<Family>, Input, P>(
        Family::kRoot ? ExcludeUse::PerBlock : ExcludeUse::PerDoc, excludes,
        exclude_filters, nullptr, segment, candidates, candidates,
        [&]<typename Exclude>(auto&& negated) -> Result<Family> {
      if constexpr (Family::kRoot) {
            return Family::template MakeExcludedPosting<Input, Exclude>(
              ctx, std::forward<decltype(negated)>(negated), posting, doc,
              segment, own, recipe);
      } else {
        return Family::template MakeSparse<
          PostingLeadScored<Input>, utils::Empty, utils::Empty, Exclude>(
          ctx, merge, Inherited{},
            std::forward_as_tuple(posting.state.cookie, doc, segment, own,
                                  recipe.Args(posting.stats, posting.boost)),
                                std::forward_as_tuple(), std::forward_as_tuple(),
                                std::forward<decltype(negated)>(negated));
      }
    });
    });
  }
  auto include =
    RequiredMaker<lead::Family, ScoredCtx, Restrict<P, InputAxis>>::Make(
      must, must_filters, should, should_filters,
      query.Uniformity(Occur::Should), min_match, segment,
      ScoredCtx{Family::Scoring(ctx)}, query.MergeType(), absorbed);
  if (!include) {
    return {};
}
  if constexpr (Family::kRoot) {
    return MakeSparseExclusionOf<Family, P>(
      std::move(include), excludes, exclude_filters, segment, candidates, ctx,
      merge, Scored{merge, 0});
  } else {
    return MakeSparseExclusionOf<Family, P>(
      std::move(include), excludes, exclude_filters, segment, candidates, ctx,
      merge, Inherited{});
  }
} else {
  if (min_match == 0) {

      return MakeSparseExclusion<Family, P>(must, must_filters, excludes,
                                            exclude_filters, segment,
                                            candidates, ctx);
    }
    auto include =
      RequiredMaker<lead::Family, utils::Empty, Restrict<P, InputAxis>>::Make(
        must, must_filters, should, should_filters, Terms::Mixed, min_match,
        segment, utils::Empty{}, ScoreMergeType::Noop, score_t{0});
    if (!include) {
      return {};
    }
    return MakeSparseExclusionOf<Family, P>(
      std::move(include), excludes, exclude_filters, segment, candidates, ctx,
      merge, utils::Empty{});
  }
}

}  // namespace irs::detail::builder
