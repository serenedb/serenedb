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
#include <utility>

#include "iresearch/search/lead/boolean_sparse.hpp"
#include "iresearch/search/lead/two_phase.hpp"
#include "iresearch/search/plan/make_shape.hpp"
#include "iresearch/search/plan/plan.hpp"
#include "iresearch/search/plan/scored_context.hpp"
#include "iresearch/search/plan/table_filter.hpp"
#include "iresearch/search/scorers/score_policy.hpp"
#include "iresearch/utils/meta/empty.hpp"

namespace irs {
namespace detail {

template<typename Context>
struct RootFamily {
  using Result = typename Context::Root::ptr;

  template<typename Slots>
  using TwoPhaseDocs = lead::TwoPhaseDocs<Slots>;

  static uint64_t Interrogations(const Context&) noexcept { return 0; }
};

template<typename Context, template<typename...> typename Walk,
         template<typename...> typename BooleanWindow>
struct DocsRootFamily : RootFamily<Context> {
  using typename RootFamily<Context>::Result;
  using DocsContext = Context;

  static constexpr bool kWindowBatches = true;
  static constexpr bool kWindowNodes = true;
  static constexpr double kSparseLeadCost = 1.0;
  static constexpr bool kWindowLeadRefills = true;

  template<typename Node, typename... Args>
  static Result Docs(const Context& ctx, Args&&... args) {
    return MakeShape<Walk, Node>(ctx, std::forward<Args>(args)...);
  }

  template<typename Lead, typename Others, typename Optional, typename Excludes,
           typename... Args>
  static Result MakeWindow(const Context& ctx, ScoreMergeType, utils::Empty,
                           Args&&... args) {
    return MakeShape<BooleanWindow, Lead, Others, Optional, Excludes>(
      ctx, std::piecewise_construct, std::forward<Args>(args)...);
  }

  template<typename Lead, typename Probes, typename Optional, typename Excludes,
           typename... Args>
  static Result MakeSparse(const Context& ctx, ScoreMergeType, utils::Empty,
                           Args&&... args) {
    return MakeShape<Walk,
                     lead::BooleanSparse<Lead, Probes, Optional, Excludes>>(
      ctx, std::piecewise_construct, std::forward<Args>(args)...);
  }

  static TableFilter* BitsetTable(const Context& ctx) noexcept {
    if constexpr (requires { ctx.table; }) {
      return ctx.table;
    } else {
      return nullptr;
    }
  }
};

template<typename Context, template<typename...> typename Walk>
struct ScoredRootFamily : RootFamily<Context> {
  using typename RootFamily<Context>::Result;
  using ScoredContext = Context;

  template<typename Slots>
  using TwoPhaseScored = lead::TwoPhaseScored<Slots>;

  static constexpr bool kRoot = true;
  static constexpr bool kWrapsMerge = false;
  static constexpr bool kLazyGroups = false;

  static ScoredCtx Scoring(const Context& ctx) noexcept {
    return ScoredOf(ctx);
  }

  template<typename Node, typename... Args>
  static Result Scored(const Context& ctx, Args&&... args) {
    return MakeShape<Walk, Node>(ctx, ctx.fetcher, std::forward<Args>(args)...);
  }

  template<typename Lead, typename Probes, typename Optional, typename Excludes,
           typename... Args>
  static Result MakeSparse(const Context& ctx, ScoreMergeType,
                           detail::Scored score, Args&&... args) {
    return MakeShape<Walk, lead::BooleanSparse<Lead, Probes, Optional, Excludes,
                                               detail::Scored>>(
      ctx, ctx.fetcher, std::piecewise_construct, std::forward<Args>(args)...,
      score);
  }
};

}  // namespace detail
}  // namespace irs
