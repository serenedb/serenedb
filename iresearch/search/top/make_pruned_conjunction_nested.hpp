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
#include <span>
#include <tuple>
#include <utility>

#include "iresearch/index/segment_view.hpp"
#include "iresearch/search/detail/boolean_groups.hpp"
#include "iresearch/search/detail/exclusion_of.hpp"
#include "iresearch/search/detail/resolve.hpp"
#include "iresearch/search/fill/impl.hpp"
#include "iresearch/search/fill/set_leaves.hpp"
#include "iresearch/search/probe/boolean_window.hpp"
#include "iresearch/search/probe/leaves.hpp"
#include "iresearch/search/scorers/score_policy.hpp"
#include "iresearch/search/top/disjunction_leaves.hpp"
#include "iresearch/search/top/make.hpp"
#include "iresearch/search/top/posting_pruned_clause.hpp"
#include "iresearch/search/top/posting_pruned_lead.hpp"
#include "iresearch/search/top/pruned_clause.hpp"
#include "iresearch/search/top/pruned_conjunction.hpp"
#include "iresearch/search/top/pruned_leaves.hpp"
#include "iresearch/utils/empty.hpp"

namespace irs::top {

template<typename P>
Root::ptr NestedPrunedConjunctionMaker<P>::Make(
  NestedPlan& plan, irs::detail::Exclusion& exclusion,
  const SegmentView& segment, const Context& ctx) {
  const auto& clauses = plan.clauses;
  const auto size = clauses.size();
  const auto& first = clauses.front();
  const auto* const doc = irs::detail::DocOf(*first.terms.front().state.reader);
  return Resolve<P>(doc, [&]<typename Input> -> Root::ptr {
    using Leaf = PostingPrunedClause<Input>;
    using Group = probe::OrLeaves<Leaf, 0, true>;
    using Window =
      probe::BooleanWindow<irs::detail::OrGroup<fill::SetLeaves<fill::Erased>>,
                           irs::detail::Scored, true>;
    const auto prepare = [&](auto& leaf,
                             const irs::detail::PostingClause& posting) {
      const auto& own = *posting.state.reader;
      SDB_ASSERT(irs::detail::DocOf(own) == doc);
      leaf.Prepare(posting.state.cookie, doc, irs::detail::LayoutOf(own),
                   segment, own, posting.Args(&ctx.fetcher));
    };
    const auto each = [&](const NestedClause& clause) {
      return [&clause, &prepare](auto& one, size_t j) {
        prepare(one, clause.terms[j]);
      };
    };
    const auto erased = [&](size_t i) -> PrunedClause::ptr {
      const auto& clause = clauses[i];
      if (clause.phrase != nullptr) {
        return std::move(plan.phrases[i]);
      }
      if (clause.constant != nullptr) {
        return std::make_unique<PrunedClauseImpl<Window>>(
          std::piecewise_construct,
          std::forward_as_tuple(size_t{1},
                                fill::TakeNodes{std::span{&plan.fills[i], 1}}),
          irs::detail::Scored{ScoreMergeType::Sum, 0}, clause.bound);
      }
      if (clause.terms.size() == 1) {
        const auto& posting = clause.terms.front();
        const auto& own = *posting.state.reader;
        return std::make_unique<PrunedClauseImpl<Leaf>>(
          posting.state.cookie, doc, irs::detail::LayoutOf(own), segment, own,
          posting.Args(&ctx.fetcher));
      }
      return std::make_unique<PrunedClauseImpl<Group>>(clause.terms.size(),
                                                       each(clause));
    };
    const auto build = [&]<typename Lead, typename Others>(
                         auto&& lead, auto&& others_args) -> Root::ptr {
      const auto shape = [&]<typename Exclude>(auto&& excluded) -> Root::ptr {
        return MakeShape<PrunedConjunction, Lead, Others, utils::Empty,
                         Exclude>(
          ctx, plan.walks, ctx.fetcher, size, std::piecewise_construct,
          std::forward<decltype(lead)>(lead), others_args,
          std::forward<decltype(excluded)>(excluded));
      };
      if constexpr (irs::detail::kMayExcludeNothing<P>) {
        if (exclusion.Empty()) {
          return shape.template operator()<utils::Empty>(
            std::forward_as_tuple());
        }
      }
      return irs::detail::BuildExclusion<Root::ptr, P>(exclusion, segment,
                                                       shape);
    };
    const auto make = [&]<typename Lead>(auto&& lead) -> Root::ptr {
      if (plan.erased) {
        return build.template operator()<Lead, PrunedLeaves<ErasedClause>>(
          std::forward<decltype(lead)>(lead),
          [&](size_t i) { return std::make_tuple(erased(i + 1)); });
      }
      using Others = PrunedLeaves<Group>;
      return build.template operator()<Lead, Others>(
        std::forward<decltype(lead)>(lead), [&](size_t i) {
          const auto& clause = clauses[i + 1];
          return std::make_tuple(clause.terms.size(), each(clause));
        });
    };
    if (first.terms.size() == 1) {
      const auto& posting = first.terms.front();
      const auto& own = *posting.state.reader;
      return make.template operator()<PostingPrunedLead<Input>>(
        std::forward_as_tuple(posting.state.cookie, doc,
                              irs::detail::LayoutOf(own), segment, own,
                              posting.Args(&ctx.fetcher)));
    }
    return make.template operator()<DisjunctionLead<Input>>(
      std::forward_as_tuple(first.terms.size(), each(first)));
  });
}

}  // namespace irs::top
