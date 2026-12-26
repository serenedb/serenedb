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

#include <tuple>
#include <type_traits>
#include <utility>

#include "iresearch/search/detail/boolean_planner.hpp"
#include "iresearch/search/lead/posting_scored.hpp"

namespace irs::detail::builder {

template<typename Family, typename Ctx, typename P>
Result<Family> ExclusionMaker<Family, Ctx, P>::Make(SparseInclude& include,
                                                    Exclusion& exclusion,
                                                    const SegmentView& segment,
                                                    const Ctx& ctx,
                                                    ScoreMergeType merge) {
  const auto sparse = [&]<typename Head, typename Tail>(
                        auto&& head, auto&& tail,
                        auto score) -> Result<Family> {
    return BuildExclusion<Result<Family>, P>(
      exclusion, segment,
      [&]<typename Exclude>(auto&& excluded) -> Result<Family> {
        return Family::template MakeSparse<Head, Tail, utils::Empty, Exclude>(
          ctx, merge, score, std::forward<decltype(head)>(head),
          std::forward<decltype(tail)>(tail), std::forward_as_tuple(),
          std::forward<decltype(excluded)>(excluded));
      });
  };
  if (include.lead) {
    const auto score = [&] {
      if constexpr (!kScoredPlan<Family, Ctx>) {
        return utils::Empty{};
      } else if constexpr (Family::kRoot) {
        return Scored{merge, 0};
      } else {
        return Inherited{};
      }
    }();
    return sparse.template operator()<lead::Erased, utils::Empty>(
      std::forward_as_tuple(std::move(include.lead)), std::forward_as_tuple(),
      score);
  }
  if constexpr (kScoredPlan<Family, Ctx>) {
    const auto& posting = include.terms.front();
    const auto& own = *posting.state.reader;
    const auto* const doc = DocOf(own);
    const auto recipe = RecipeOf<Family>(segment, ctx);
    return Resolve<P>(doc, [&]<typename Input> -> Result<Family> {
      if constexpr (Family::kRoot) {
        return BuildExclusion<Result<Family>, P>(
          exclusion, segment,
          [&]<typename Exclude>(auto&& excluded) -> Result<Family> {
            return Family::template MakeExcludedPosting<Input, Exclude>(
              ctx, std::forward<decltype(excluded)>(excluded), posting, doc,
              segment, own, recipe);
          });
      } else {
        return sparse
          .template operator()<PostingLeadScored<Input>, utils::Empty>(
            std::forward_as_tuple(posting.state.cookie, doc, segment, own,
                                  recipe.Args(posting.stats, posting.boost)),
            std::forward_as_tuple(), Inherited{});
      }
    });
  } else if (include.terms.size() + include.filters.size() > 1) {
    return BuildSparseConjunction<Family, P>(
      include.terms, include.filters, segment, ctx, NoScoring{},
      [&]<typename Head, typename Tail>(auto&& head,
                                        auto&& tail) -> Result<Family> {
        return sparse.template operator()<Head, Tail>(
          std::forward<decltype(head)>(head),
          std::forward<decltype(tail)>(tail), utils::Empty{});
      });
  } else {
    const auto& term = include.terms.front();
    const auto& own = *term.state.reader;
    return Resolve<P>(DocOf(own), [&]<typename Input> -> Result<Family> {
      return sparse.template operator()<PostingLead<Input>, utils::Empty>(
        std::forward_as_tuple(term.state.cookie, DocOf(own), LayoutOf(own),
                              BoundsOf(own)),
        std::forward_as_tuple(), utils::Empty{});
    });
  }
}

}  // namespace irs::detail::builder
