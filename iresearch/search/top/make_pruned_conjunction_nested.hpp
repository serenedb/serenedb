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
#include <algorithm>
#include <cmath>
#include <limits>

#include <memory>
#include <span>
#include <tuple>
#include <type_traits>
#include <utility>
#include <vector>

#include "iresearch/index/segment_view.hpp"
#include "iresearch/search/detail/boolean_groups.hpp"
#include "iresearch/search/detail/exclusion_of.hpp"
#include "iresearch/search/detail/resolve.hpp"
#include "iresearch/search/detail/window_set.hpp"
#include "iresearch/search/detail/with_mask.hpp"
#include "iresearch/search/fill/impl.hpp"
#include "iresearch/search/fill/set_leaves.hpp"
#include "iresearch/search/probe/boolean_window.hpp"
#include "iresearch/search/probe/leaves.hpp"
#include "iresearch/search/queries/boolean_query.hpp"
#include "iresearch/search/queries/multiterm_query.hpp"
#include "iresearch/search/scorers/all_docs_score.hpp"
#include "iresearch/search/scorers/score_policy.hpp"
#include "iresearch/search/top/disjunction_leaves.hpp"
#include "iresearch/search/top/make.hpp"
#include "iresearch/search/top/posting_pruned_clause.hpp"
#include "iresearch/search/top/posting_pruned_lead.hpp"
#include "iresearch/search/top/pruned_clause.hpp"
#include "iresearch/search/top/pruned_conjunction.hpp"
#include "iresearch/search/top/pruned_leaves.hpp"
#include "iresearch/utils/down_cast.hpp"
#include "iresearch/utils/empty.hpp"

namespace irs::top {

template<typename P>
Root::ptr NestedPrunedConjunctionMaker<P>::Make(
      phrase_clauses[i] = MakeConjunctionClause(*clauses[i].phrase, ctx);
      if (!phrase_clauses[i]) {
        return {};
      }
      continue;
    }
    if (clauses[i].constant == nullptr) {
      continue;
    }
    fills[i] = clauses[i].constant->PlanFill(ScoredOf(ctx), merge);
    if (!fills[i]) {
      return {};
    }
  }
  const auto* const doc = irs::detail::DocOf(
    irs::detail::FieldOf(clauses.front().terms.front(), nullptr));
  const bool posting_lead = clauses.front().terms.size() == 1;
  const auto size = clauses.size();
  const auto walks = constants ? Walks::Never : Walks::Learned;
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
        return std::move(phrase_clauses[i]);
      }
      if (clause.constant != nullptr) {
        return std::make_unique<PrunedClauseImpl<Window>>(
          std::piecewise_construct,
          std::forward_as_tuple(size_t{1},
                                [&](fill::Erased& leaf, size_t) {
                                  leaf = fill::Erased{std::move(fills[i])};
                                }),
          irs::detail::Scored{merge, 0}, clause.bound);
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
      if (excludes.empty() && exclude_filters.empty()) {
        return MakeShape<PrunedConjunction, Lead, Others, utils::Empty,
                         utils::Empty>(ctx, walks, ctx.fetcher, size,
                                       std::piecewise_construct,
                                       std::forward<decltype(lead)>(lead),
                                       others_args, std::forward_as_tuple());
      }
      const uint64_t lead_docs = clauses.front().docs;
      return irs::detail::BuildBlockExcludes<Root::ptr, P>(
        excludes, exclude_filters, nullptr, segment, lead_docs, lead_docs,
        [&]<typename Exclude>(auto&& negated) -> Root::ptr {
        return MakeShape<PrunedConjunction, Lead, Others, utils::Empty,
                         Exclude>(
          ctx, walks, ctx.fetcher, size, std::piecewise_construct,
          std::forward<decltype(lead)>(lead), others_args,
          std::forward<decltype(negated)>(negated));
      });
    };
    const auto make = [&]<typename Lead>(auto&& lead) -> Root::ptr {
      if (constants || phrases) {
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
    const auto& first = clauses.front();
    if (posting_lead) {
      const auto& posting = first.terms.front();
      const auto& own = *posting.state.reader;
      SDB_ASSERT(irs::detail::DocOf(own) == doc);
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
