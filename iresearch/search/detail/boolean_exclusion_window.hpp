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
#include <utility>

#include "iresearch/search/detail/boolean_planner.hpp"

namespace irs::detail::builder {

template<typename Family, typename Ctx, typename P>
Result<Family> ExclusionWindowMaker<Family, Ctx, P>::Make(
  WindowInclude& include, Exclusion& exclusion, const SegmentView& segment,
  const Ctx& ctx, ScoreMergeType merge, score_t absorbed) {
  const auto terms = include.terms;
  if constexpr (kScoredPlan<Family, Ctx>) {
    const auto scoring =
      ScoringOf<Family>(segment, ctx, merge, include.uniformity);
    return BuildWindowExclusion<Result<Family>, P>(
      exclusion, segment,
      [&]<typename Excludes>(auto&& excluded) -> Result<Family> {
        return BuildWindowSet<Result<Family>, P>(
          terms, nullptr, include.doc, include.fills, scoring,
          [&]<typename Set>(auto&&... args) -> Result<Family> {
            return Family::template MakeWindow<utils::Empty, utils::Empty,
                                               OrGroup<Set>, Excludes>(
              ctx, merge, Scored{merge, absorbed}, std::forward_as_tuple(),
              std::forward_as_tuple(),
              std::forward_as_tuple(std::forward<decltype(args)>(args)...),
              std::forward<decltype(excluded)>(excluded));
          });
      });
  } else {
    const auto leading = [&]<typename Lead>(auto&& lead) -> Result<Family> {
      return BuildWindowExclusion<Result<Family>, P>(
        exclusion, segment,
        [&]<typename Excludes>(auto&& excluded) -> Result<Family> {
          return Family::template MakeWindow<Lead, utils::Empty, utils::Empty,
                                             Excludes>(
            ctx, ScoreMergeType::Noop, utils::Empty{},
            std::forward<decltype(lead)>(lead), std::forward_as_tuple(),
            std::forward_as_tuple(),
            std::forward<decltype(excluded)>(excluded));
        });
    };
    if (terms.empty()) {
      return leading.template operator()<fill::Erased>(
        std::forward_as_tuple(std::move(include.fills.front())));
    }
    const auto& own = *terms.front().state.reader;
    const auto* const doc = DocOf(own);
    if (terms.size() == 1) {
      return Resolve<P>(doc, [&]<typename Input> -> Result<Family> {
        return leading.template operator()<PostingFill<Input>>(
          std::forward_as_tuple(terms.front().state.cookie, doc, LayoutOf(own),
                                BoundsOf(own), FreqOf(own)));
      });
    }
    return BuildWindowExclusion<Result<Family>, P>(
      exclusion, segment,
      [&]<typename Excludes>(auto&& excluded) -> Result<Family> {
        return MakeWindowOfTerms<Family, Excludes, P>(
          terms, doc, !DenseConjunction(terms, segment.Docs()),
          std::forward<decltype(excluded)>(excluded), ctx);
      });
  }
}

}  // namespace irs::detail::builder
