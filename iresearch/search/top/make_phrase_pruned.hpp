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

template<irs::detail::PhraseMatch M, typename Result, typename Query,
         typename Make>
Result BuildPrunedPhrase(const Query& query, const Context& ctx, Make&& make) {
  static_assert(M != irs::detail::PhraseMatch::Slop);
  if (!query.state.boosts.empty() || !query.state.reader) {
    return {};
  }
  const auto record = query.Stats(ScoredOf(ctx));
  if (!record.stats) {
    return {};
  }
  const irs::detail::ScoreArgs args{.memory = &ctx.memory,
                                    .scorer = record.scorer,
                                    .stats = record.stats,
                                    .fetcher = &ctx.fetcher,
                                    .boost = query.Boost()};
  return irs::detail::BuildPhrase<M, true, false, false>(
    ctx.memory, query, [&]<typename Slots>(auto&&... rest) -> Result {
      return make.template operator()<Slots>(
        query.Segment(), *query.state.reader, args, ctx.bounds,
        std::forward<decltype(rest)>(rest)...);
    });
}

template<irs::detail::PhraseMatch M, typename Query>
Root::ptr PhraseMaker<M, Query>::Pruned(const Query& query,
                                        const Context& ctx) {
  return BuildPrunedPhrase<M, Root::ptr>(
    query, ctx, [&]<typename Slots>(auto&&... args) -> Root::ptr {
      return MakeShape<PrunedPhrase, Slots>(
        ctx, std::forward<decltype(args)>(args)...);
    });
}

template<irs::detail::PhraseMatch M, typename Query>
UnionMember::ptr PhraseMaker<M, Query>::Member(const Query& query,
                                               const Context& ctx) {
  return BuildPrunedPhrase<M, UnionMember::ptr>(
    query, ctx, [&]<typename Slots>(auto&&... args) -> UnionMember::ptr {
      auto member = MakeArenaUnique<PhraseUnionMember<Slots>>(
        ctx.memory, std::forward<decltype(args)>(args)...);
      if (!member->Bounded()) {
        return {};
      }
      return member;
    });
}

template<irs::detail::PhraseMatch M, typename Query>
PrunedClause::ptr PhraseMaker<M, Query>::Clause(const Query& query,
                                                const Context& ctx) {
  return BuildPrunedPhrase<M, PrunedClause::ptr>(
    query, ctx, [&]<typename Slots>(auto&&... args) -> PrunedClause::ptr {
      return MakeArenaUnique<PrunedClauseImpl<PhrasePrunedClause<Slots>>>(
        ctx.memory, std::forward<decltype(args)>(args)...);
    });
}

}  // namespace irs::top
