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

#include "iresearch/search/boolean/exclusion_of.hpp"
#include "iresearch/search/probe/all_docs.hpp"
#include "iresearch/search/probe/boolean_planner.hpp"

namespace irs::probe {

template<typename Scoring, typename P>
Node::ptr ExclusionMaker<Scoring, P>::Make(const BooleanQuery& query,
                                           Node::ptr held,
                                           detail::Exclusion& exclusion,
                                           uint64_t interrogations,
                                           const Scoring& scoring,
                                           const detail::ScoredCtx& ctx) {
  const auto& segment = query.Segment();
  const std::span must = query.Terms(Occur::Must);
  const auto excluded = [&]<typename Musts, typename Optional>(
                          auto&& musts, auto&& optional,
                          auto score) -> Node::ptr {
    return detail::BuildExclusion<Node::ptr, P>(
      exclusion, segment, [&]<typename Exclude>(auto&& args) -> Node::ptr {
        return MakeSparse<Musts, Optional, Exclude>(
          score, std::forward<decltype(musts)>(musts),
          std::forward<decltype(optional)>(optional),
          std::forward<decltype(args)>(args));
      });
  };
  if constexpr (detail::kScores<Scoring>) {
    if (held) {
      return excluded.template operator()<Erased, utils::Empty>(
        std::forward_as_tuple(std::move(held)), std::forward_as_tuple(),
        detail::Inherited{});
    }
    const auto& posting = must.front();
    const auto& own = *posting.state.reader;
    const auto* const doc = detail::DocOf(own);
    return Resolve<P>(doc, [&]<typename Input> -> Node::ptr {
      return excluded
        .template operator()<detail::PostingProbeScored<Input>, utils::Empty>(
          std::forward_as_tuple(
            posting.state.cookie, doc, segment, own,
            scoring.recipe.Args(posting.stats, posting.boost)),
          std::forward_as_tuple(), detail::Inherited{});
    });
  } else {
    const std::span must_filters = query.Queries(Occur::Must);
    if (must.empty() && must_filters.empty()) {
      if (!held) {
        return excluded.template operator()<AllDocs, utils::Empty>(
          std::forward_as_tuple(segment), std::forward_as_tuple(),
          utils::Empty{});
      }
      return excluded.template operator()<utils::Empty, Erased>(
        std::forward_as_tuple(), std::forward_as_tuple(std::move(held)),
        utils::Empty{});
    }
    return BuildMusts<P>(
      must, must_filters, segment, interrogations, scoring, ctx,
      [&]<typename Musts>(auto&& musts) -> Node::ptr {
        if (!held) {
          return excluded.template operator()<Musts, utils::Empty>(
            std::forward<decltype(musts)>(musts), std::forward_as_tuple(),
            utils::Empty{});
        }
        return excluded.template operator()<Musts, Erased>(
          std::forward<decltype(musts)>(musts),
          std::forward_as_tuple(std::move(held)), utils::Empty{});
      });
  }
}

}  // namespace irs::probe
