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

#include <absl/functional/overload.h>

#include <memory>
#include <tuple>
#include <utility>
#include <variant>

#include "iresearch/index/segment_view.hpp"
#include "iresearch/search/detail/make_query.hpp"
#include "iresearch/search/detail/nested_slots.hpp"
#include "iresearch/search/queries/nested_query.hpp"

namespace irs::detail {

template<bool None, typename Visitor>
auto ResolveRule(PlanMemory& memory, const SegmentView& segment,
                 const ByNestedOptions::MatchType& match, Visitor&& visitor) {
  return std::visit(
    absl::Overload{[&](Match v) {
                     if constexpr (None) {
                       if (v == kMatchNone) {
                         return visitor(NoneRule{});
                       }
                     } else {
                       SDB_ASSERT(v != kMatchNone);
                     }
                     if (v == kMatchAny) {
                       return visitor(AnyRule{});
                     }
                     if (v.IsMinMatch()) {
                       return visitor(MinRule{v.min});
                     }
                     return visitor(RangeRule{v});
                   },
                   [&](const MatchProvider& v) {
                     auto pred = v(memory, segment);
                     if (!pred) {
                       return visitor(
                         PredRule{SegmentView::Empty().DocsIterator(memory)});
                     }
                     return visitor(PredRule{std::move(pred)});
                   }},
    match);
}

inline lead::Node::ptr ChildDocs(PlanMemory& memory,
                                 const ByNestedQuery& query) {
  auto child = query.Child().PlanLead({.memory = memory});
  if (!child && QueryBuilder::IsEmpty(query.Child())) {
    return SegmentView::Empty().DocsIterator(memory);
  }
  return child;
}

template<typename Family, typename Make>
typename Family::Result PlanNestedDocs(PlanMemory& memory,
                                       const ByNestedQuery& query,
                                       Make&& make) {
  auto child = ChildDocs(memory, query);
  if (!child) {
    return {};
  }
  auto parent = query.Parents(memory);
  return ResolveRule<true>(
    memory, query.Segment(), query.MatchKind(),
    [&]<typename Rule>(Rule rule) -> typename Family::Result {
      using Node =
        typename Family::template TwoPhaseDocs<NestedSlots<PlainChild, Rule>>;
      return make.template operator()<Node>(
        std::piecewise_construct, std::move(parent),
        std::forward_as_tuple(std::move(child)), std::move(rule));
    });
}

template<typename Family, typename Ctx>
typename Family::Result MakeQuery(const ByNestedQuery& query, const Ctx& ctx) {
  auto& memory = Family::MemoryOf(ctx);
  if constexpr (!kScoredPlan<Family, Ctx>) {
    return PlanNestedDocs<Family>(
      memory, query,
      [&]<typename Node>(auto&&... args) -> typename Family::Result {
        return Family::template Docs<Node>(
          ctx, std::forward<decltype(args)>(args)...);
      });
  } else {
    if (!query.ScoresChildren()) {
      return PlanNestedDocs<Family>(
        memory, query,
        [&]<typename Node>(auto&&... args) -> typename Family::Result {
          return Family::template Constant<Node>(
            ctx, query.Constant(), std::forward<decltype(args)>(args)...);
        });
    }
    ArenaFetcher fetcher{
      std::construct_at(memory.Arena().template Allocate<ColumnArgsFetcher>(1),
                        memory.Allocator())};
    ScoredCtx scoring = Family::Scoring(ctx);
    scoring.fetcher = fetcher.get();
    auto child = query.Child().PlanLead(scoring);
    if (!child) {
      return {};
    }
    auto parent = query.Parents(memory);
    const auto merge = query.Merge();
    return ResolveRule<false>(
      memory, query.Segment(), query.MatchKind(),
      [&]<typename Rule>(Rule rule) -> typename Family::Result {
        using Node = NestedScored<NestedSlots<ScoredChild, Rule>>;
        return Family::template Scored<Node>(
          ctx, std::piecewise_construct, std::move(parent),
          std::forward_as_tuple(memory, std::move(child), std::move(fetcher),
                                merge),
          std::move(rule));
      });
  }
}

}  // namespace irs::detail
