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
#include <vector>

#include "iresearch/search/detail/boolean_planner.hpp"

namespace irs::detail::builder {

template<typename Family, typename Ctx, typename P>
Result<Family> ExclusionWindowMaker<Family, Ctx, P>::Make(
  const BooleanQuery& query, const Ctx& ctx, ScoreMergeType merge,
  score_t absorbed, uint64_t candidates) {
  if constexpr (kScoredPlan<Family, Ctx>) {
    const auto scoring =
      ScoringOf<Family>(segment, ctx, merge, query.Uniformity(Occur::Should));
    return BuildWindowExcludes<Result<Family>, P>(
      excludes, exclude_filters, nullptr, segment, candidates,
      [&]<typename Excludes>(auto&& negated) -> Result<Family> {
        return BuildWindowSet<Result<Family>, P>(
          terms, nullptr, doc, rest, scoring,
          [&]<typename Set>(auto&&... args) -> Result<Family> {
            return Family::template MakeWindow<utils::Empty, utils::Empty,
                                               OrGroup<Set>, Excludes>(
              ctx, merge, Scored{merge, absorbed}, std::forward_as_tuple(),
              std::forward_as_tuple(),
              std::forward_as_tuple(std::forward<decltype(args)>(args)...),
              std::forward<decltype(negated)>(negated));
          });
      });
  } else {
    return MakeWindowExclusion<Family, P>(
      must, must_filters, excludes, exclude_filters, segment, candidates, ctx);
  }
}

}  // namespace irs::detail::builder
