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

#include "iresearch/index/segment/view.hpp"
#include "iresearch/search/bitset/window_set.hpp"
#include "iresearch/search/boolean/exclusion_of.hpp"
#include "iresearch/search/fill/leaves.hpp"
#include "iresearch/search/leaf/posting_fill.hpp"
#include "iresearch/search/plan/resolve.hpp"
#include "iresearch/search/top/make.hpp"
#include "iresearch/search/top/posting_pruned_clause.hpp"
#include "iresearch/search/top/posting_pruned_lead.hpp"
#include "iresearch/search/top/pruned_conjunction.hpp"
#include "iresearch/search/top/pruned_leaves.hpp"
#include "iresearch/utils/meta/empty.hpp"

namespace irs::top {

template<typename P>
Root::ptr PrunedConjunctionMaker<P>::Make(const ConjunctionPlan& plan,
                                          irs::detail::Exclusion& exclusion,
                                          const SegmentView& segment,
                                          const Context& ctx) {
  const auto terms = plan.terms;
  const auto size = terms.size();
  const auto* const doc = irs::detail::DocOf(*terms.front().state.reader);
  return Resolve<P>(doc, [&]<typename Input> -> Root::ptr {
    using Lead = PostingPrunedLead<Input>;
    using Clause = PostingPrunedClause<Input>;
    using Fill = irs::detail::PostingFill<Input>;
    const auto init = [&](auto& leaf, size_t i) {
      const auto& posting = terms[i];
      const auto& own = *posting.state.reader;
      SDB_ASSERT(irs::detail::DocOf(own) == doc);
      leaf.Prepare(posting.state.cookie, doc, irs::detail::LayoutOf(own),
                   segment, own, posting.Args(&ctx.fetcher));
    };
    const auto prepare_joined = [&](Fill& leaf, size_t i) {
      irs::detail::PreparePlain(leaf, terms[plan.joined[i]], nullptr, doc);
    };
    const auto make = [&]<typename Others, typename Joined>(
                        const auto& joined_args) -> Root::ptr {
      if constexpr (irs::detail::kMayExcludeNothing<P>) {
        if (exclusion.Empty()) {
          return MakeShape<PrunedConjunction, Lead, Others, Joined,
                           utils::Empty>(ctx, plan.walks, ctx.fetcher, size,
                                         init, joined_args,
                                         std::forward_as_tuple());
        }
      }
      return irs::detail::BuildExclusion<Root::ptr, P>(
        exclusion, segment,
        [&]<typename Exclude>(auto&& excluded) -> Root::ptr {
          return MakeShape<PrunedConjunction, Lead, Others, Joined, Exclude>(
            ctx, plan.walks, ctx.fetcher, size, init, joined_args,
            std::forward<decltype(excluded)>(excluded));
        });
    };
    const auto shape = [&]<size_t N>() -> Root::ptr {
      using Others = PrunedLeaves<Clause, N>;
      if (plan.windowed) {
        return make.template operator()<Others, fill::AndLeaves<Fill, N>>(
          std::forward_as_tuple(plan.joined.size(), prepare_joined));
      }
      return make.template operator()<Others, utils::Empty>(std::tuple<>{});
    };
    return size == 2 ? shape.template operator()<1>()
                     : shape.template operator()<0>();
  });
}

}  // namespace irs::top
