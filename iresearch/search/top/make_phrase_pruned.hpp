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

#include <memory>
#include <utility>

#include "iresearch/index/segment_view.hpp"
#include "iresearch/search/detail/phrase_of.hpp"
#include "iresearch/search/detail/scored_context.hpp"
#include "iresearch/search/queries/phrase_query.hpp"
#include "iresearch/search/top/make.hpp"
#include "iresearch/search/top/phrase_pruned_clause.hpp"
#include "iresearch/search/top/phrase_union_member.hpp"
#include "iresearch/search/top/pruned_phrase.hpp"

namespace irs::top {

template<typename Result, irs::detail::PhraseMatch M, typename Query,
         typename Make>
Result BuildPrunedPhrase(irs::detail::PhraseKind<M>, const Query& query,
                         const Context& ctx, Make&& make) {
  if constexpr (M == irs::detail::PhraseMatch::Slop) {
    return {};
  } else {
    if (!query.state.boosts.empty() || !query.state.reader) {
      return {};
    }
    const auto record = query.Stats(ScoredOf(ctx));
    if (!record.stats) {
      return {};
    }
    const irs::detail::ScoreArgs args{.scorer = record.scorer,
                                      .stats = record.stats,
                                      .fetcher = &ctx.fetcher,
                                      .boost = query.Boost()};
    return irs::detail::BuildPhrase<M, true, false, false>(
      query, 0, [&]<typename Slots>(auto&&... rest) -> Result {
        return make.template operator()<Slots>(
          query.Segment(), *query.state.reader, args, ctx.bounds,
          std::forward<decltype(rest)>(rest)...);
      });
  }
}

}  // namespace irs::top
namespace irs::detail {

template<typename Family, typename Kind, typename Query>
typename Family::Result PrunedMaker<Family, Kind, Query>::Make(
  const Query& query, const typename Family::ScoredContext& ctx) {
  return top::BuildPrunedPhrase<typename Family::Result>(
    Kind{}, query, ctx,
    [&]<typename Slots>(auto&&... args) -> typename Family::Result {
      return top::MakeShape<top::PrunedPhrase, Slots>(
        ctx, std::forward<decltype(args)>(args)...);
    });
}

template<typename Family, typename Kind, typename Query>
typename Family::Member PrunedMaker<Family, Kind, Query>::MakeMember(
  const Query& query, const typename Family::ScoredContext& ctx) {
  return top::BuildPrunedPhrase<typename Family::Member>(
    Kind{}, query, ctx,
    []<typename Slots>(auto&&... args) -> typename Family::Member {
      auto member = std::make_unique<top::PhraseUnionMember<Slots>>(
        std::forward<decltype(args)>(args)...);
      if (!member->Bounded()) {
        return {};
      }
      return member;
    });
}

template<typename Family, typename Kind, typename Query>
typename Family::Clause PrunedMaker<Family, Kind, Query>::MakeClause(
  const Query& query, const typename Family::ScoredContext& ctx) {
  return top::BuildPrunedPhrase<typename Family::Clause>(
    Kind{}, query, ctx,
    []<typename Slots>(auto&&... args) -> typename Family::Clause {
      return std::make_unique<
        top::PrunedClauseImpl<top::PhrasePrunedClause<Slots>>>(
        std::forward<decltype(args)>(args)...);
    });
}

}  // namespace irs::detail
