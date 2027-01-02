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
#include <optional>
#include <span>
#include <utility>

#include "iresearch/index/segment/view.hpp"
#include "iresearch/search/leaf/posting_pos.hpp"
#include "iresearch/search/match/phrase_hit_slots.hpp"
#include "iresearch/search/match/phrase_match.hpp"
#include "iresearch/search/match/phrase_open_gap_matcher.hpp"
#include "iresearch/search/match/phrase_slop_matcher.hpp"
#include "iresearch/search/match/phrase_slots.hpp"
#include "iresearch/search/plan/collect.hpp"
#include "iresearch/search/plan/make.hpp"
#include "iresearch/search/plan/make_query.hpp"
#include "iresearch/search/plan/plan.hpp"
#include "iresearch/search/queries/phrase.hpp"
#include "iresearch/search/scorers/all_docs_score.hpp"

namespace irs::detail {

template<PhraseMatch M, typename Position, bool HasFreq, bool Offs = false,
         bool HasBoost = false, size_t N = 0, typename Query, typename F>
auto ResolveMatcher(const Query& query, F&& f) {
  using Slot = std::pair<Position*, TermInterval>;
  if constexpr (M == PhraseMatch::Slop) {
    return f.template
    operator()<PhraseSlopMatcher<Slot, Offs, HasFreq, N, HasBoost>>(query.slop);
  } else if constexpr (M == PhraseMatch::OpenGap) {
    return f.template
    operator()<PhraseOpenGapMatcher<Slot, Offs, HasFreq, N, HasBoost>>(
      query.max_width);
  } else {
    static constexpr bool kIntervals = M == PhraseMatch::Intervals;
    return f.template
    operator()<PhraseMatcher<Slot, Offs, HasFreq, kIntervals, HasBoost, N>>();
  }
}

template<PhraseMatch M, bool HasFreq = false, bool Offs = false,
         bool Boosts = HasFreq, typename F>
auto BuildPhrase(const FixedPhraseQuery& query, F&& f, uint64_t = 0) {
  const auto& state = query.state;
  const auto& h = state.handles;
  const std::span<const TermInterval> intervals{query.positions};
  const PhraseTerms terms{{state.metas.data(), state.metas.size()},
                          {state.positions.data(), state.positions.size()},
                          intervals};
  return Resolve(h.doc, [&]<typename Input> {
    using Leaf = PostingPos<Input, Offs>;
    const auto build = [&]<size_t N> {
      return ResolveMatcher<M, typename Leaf::Position, HasFreq, Offs, false,
                            N>(query, [&]<typename Matcher>(auto&&... args) {
        return f.template operator()<PhraseSlots<Matcher, Leaf, N>>(
          terms, intervals, h.doc, h.Layout(), h.bounds, *h.pos, h.pay,
          std::forward<decltype(args)>(args)...);
      });
    };
    if constexpr (!Offs) {
      if (terms.repeats.empty()) {
        return Resolve<ArityAxis<kSlotArity, kSlotFloor>>(terms.metas.size(),
                                                          build);
      }
    }
    return build.template operator()<0>();
  });
}

template<PhraseMatch M, bool HasFreq = false, bool Offs = false,
         bool Boosts = HasFreq, typename F>
auto BuildPhrase(const VariadicPhraseQuery& query, F&& f,
                 uint64_t interrogations = 0) {
  const auto& state = query.state;
  const auto& h = state.handles;
  const std::span<const PostingMeta> metas{state.metas.data(),
                                           state.metas.size()};
  const std::span<const PostingPositions> positions{state.positions.data(),
                                                    state.positions.size()};
  const std::span offsets{state.offsets.data(), state.offsets.size()};
  const std::span<const TermInterval> intervals{query.positions};
  SDB_ASSERT(!state.Fixed());
  if constexpr (!Offs) {
    if (ReadsOnce(query, interrogations)) {
      return f.template operator()<PhraseHitSlots<HasFreq && IsScaled(M)>>(
        query);
    }
  }
  const auto layout = h.Layout();
  return Resolve(h.doc, [&]<typename Input> {
    using Leaf = PostingPos<Input, Offs>;
    const auto build = [&]<bool HasBoost> {
      using Slot = PhraseVariadicPos<Leaf, HasBoost>;
      return ResolveMatcher<M, typename Slot::Position, HasFreq, Offs,
                            HasBoost>(
        query, [&]<typename Matcher>(auto&&... args) {
          const std::span boosts =
            HasBoost ? std::span{state.boosts.data(), state.boosts.size()}
                     : std::span<const score_t>{};
          return f.template operator()<PhraseSlots<Matcher, Leaf, 0, Slot>>(
            metas, offsets, boosts, intervals,
            [&](size_t i) {
              return std::forward_as_tuple(metas[i], positions[i], h.doc,
                                           layout, h.bounds, *h.pos, h.pay);
            },
            std::forward<decltype(args)>(args)...);
        });
    };
    if constexpr (Boosts) {
      return Resolve(!state.boosts.empty(), build);
    } else {
      return build.template operator()<false>();
    }
  });
}

template<typename Result, bool Scored, PhraseMatch M, typename Query,
         typename F>
Result Build(PhraseKind<M>, const Query& query, uint64_t interrogations,
             F&& f) {
  return BuildPhrase<M, Scored>(query, std::forward<F>(f), interrogations);
}

template<PhraseMatch M, typename Query>
std::optional<score_t> ConstantOf(PhraseKind<M>, const Query& query,
                                  const ScoreArgs& args) {
  return ConstantOf(query.Segment(), *query.state.reader, args,
                    IsScaled(M) || !query.state.boosts.empty());
}

template<PhraseMatch M, typename Query>
const TermReader& FieldOf(PhraseKind<M>, const Query& query) {
  SDB_ASSERT(query.state.reader);
  return *query.state.reader;
}

template<typename Family, typename Ctx>
Family::Result MakeQuery(const FixedPhraseQuery& query, const Ctx& ctx) {
  return Resolve<PhraseMatchAxis>(query, [&]<PhraseMatch M> {
    return MakeKind<Family, PhraseKind<M>>(query, ctx);
  });
}

template<typename Family, typename Ctx>
Family::Result MakeQuery(const VariadicPhraseQuery& query, const Ctx& ctx) {
  return Resolve<PhraseMatchAxis>(query, [&]<PhraseMatch M> {
    return MakeKind<Family, PhraseKind<M>>(query, ctx);
  });
}

}  // namespace irs::detail
