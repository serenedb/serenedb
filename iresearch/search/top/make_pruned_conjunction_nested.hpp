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

#include <absl/algorithm/container.h>
#include <absl/cleanup/cleanup.h>

#include <algorithm>
#include <cmath>
#include <limits>
#include <span>
#include <tuple>
#include <type_traits>
#include <utility>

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
#include "iresearch/utils/owned.hpp"

namespace irs::top {

inline constexpr double kNestedMatchesPerHit = 30.0;
inline constexpr uint64_t kNestedOthersOverLead = 8;
inline constexpr uint64_t kConstantLeadDensity = 16;

struct NestedClause {
  std::span<const irs::detail::PostingClause> terms;
  uint64_t docs = 0;
  const QueryBuilder* constant = nullptr;
  const QueryBuilder* phrase = nullptr;
  score_t bound = 0;
};

inline bool BoundedPosting(const irs::detail::PostingClause& posting) noexcept {
  return irs::detail::ScoresOf(posting, nullptr) &&
         irs::detail::BoundsOf(*posting.state.reader);
}

inline bool BoundedDisjunction(const QueryBuilder& child,
                               NestedClause& out) noexcept {
  if (child.Kind() != QueryKind::Boolean) {
    return false;
  }
  const auto& nested = irs::utils::downCast<BooleanQuery>(child);
  const auto& should = nested.Bucket(Occur::Should);
  if (nested.MergeType() != ScoreMergeType::Sum ||
      nested.MinShouldMatch() != 1 || !nested.Bucket(Occur::Must).empty() ||
      !nested.Bucket(Occur::MustNot).empty() || !should.filters.empty() ||
      !should.all_docs.empty() ||
      nested.Uniformity(Occur::Should) != irs::detail::Terms::Bounded) {
    return false;
  }
  const std::span<const irs::detail::PostingClause> terms{should.postings};
  if (terms.size() < 2) {
    return false;
  }
  out = {.terms = terms, .docs = nested.EstimateMax()};
  return true;
}

inline bool ConstantTerms(const QueryBuilder& child, const SegmentView& segment,
                          const Context& ctx, NestedClause& out) {
  if (child.Kind() != QueryKind::Terms) {
    return false;
  }
  const auto& query = irs::utils::downCast<MultiTermQuery>(child);
  const auto& state = query.State();
  const auto* const field = state.Reader();
  const auto* const scorer = query.Stats(ScoredOf(ctx)).scorer;
  const auto merge = query.MergeType();
  if (merge == ScoreMergeType::Noop || field == nullptr || scorer == nullptr ||
      irs::detail::UniformityOf(*field, scorer) !=
        irs::detail::Terms::Constant) {
    return false;
  }
  const auto boost = query.Boost();
  score_t bound = 0;
  for (const auto& entry : state.Terms()) {
    if (entry.stats == nullptr) {
      return false;
    }
    const auto score = irs::detail::ConstantTermOf(
      segment, *field,
      irs::detail::ScoreArgs{.memory = &ctx.memory,
                             .scorer = scorer,
                             .stats = entry.stats,
                             .fetcher = &ctx.fetcher,
                             .boost = entry.boost * boost});
    bound =
      merge == ScoreMergeType::Max ? std::max(bound, score) : bound + score;
  }
  out = {.docs = query.EstimateMax(), .constant = &child, .bound = bound};
  return true;
}

inline bool PhraseOf(const QueryBuilder& child, NestedClause& out) noexcept {
  if (child.Kind() != QueryKind::Phrase) {
    return false;
  }
  out = {.docs = child.EstimateMax(), .phrase = &child};
  return true;
}

template<typename P>
Root::ptr NestedPrunedConjunctionMaker<P>::Make(
  std::span<const irs::detail::PostingClause> terms,
  std::span<const QueryBuilder* const> filters,
  std::span<const irs::detail::PostingClause> excludes,
  std::span<const QueryBuilder* const> exclude_filters,
  const SegmentView& segment, const Context& ctx, ScoreMergeType merge) {
  SDB_ASSERT(!filters.empty());
  if (merge != ScoreMergeType::Sum || terms.size() + filters.size() < 2) {
    return {};
  }
  auto scratch = ArenaAllocator{ctx.memory.Account()};
  const auto capacity = terms.size() + filters.size();
  auto* const slots = scratch.Allocate<NestedClause>(capacity);
  size_t visited = 0;
  const auto next = [&]() -> NestedClause& {
    SDB_ASSERT(visited != capacity);
    return slots[visited++] = {};
  };
  if (!irs::detail::VisitOrderedOf(
        terms, filters, true, 0, std::numeric_limits<size_t>::max(),
        [&](const irs::detail::PostingClause& term) {
          if (!BoundedPosting(term)) {
            return false;
          }
          next() = {.terms = std::span{&term, 1},
                    .docs = term.state.cookie.docs_count};
          return true;
        },
        [&](const QueryBuilder& child) {
          auto& clause = next();
          return BoundedDisjunction(child, clause) ||
                 ConstantTerms(child, segment, ctx, clause) ||
                 PhraseOf(child, clause);
        })) {
    return {};
  }
  const std::span clauses{slots, visited};
  const auto lead = std::find_if(
    clauses.begin(), clauses.end(), [](const NestedClause& clause) {
      return clause.constant == nullptr && clause.phrase == nullptr;
    });
  if (lead == clauses.end() ||
      std::any_of(clauses.begin(), lead, [](const NestedClause& clause) {
        return clause.phrase != nullptr;
      })) {
    return {};
  }
  std::rotate(clauses.begin(), lead, lead + 1);
  std::stable_partition(
    clauses.begin() + 1, clauses.end(),
    [](const NestedClause& clause) { return clause.phrase == nullptr; });
  const auto docs = static_cast<double>(segment.Docs());
  double share = 1.0;
  uint64_t others = 0;
  bool constants = false;
  bool phrases = false;
  for (size_t i = 1; i != clauses.size(); ++i) {
    share *= static_cast<double>(clauses[i].docs) / docs;
    others += clauses[i].docs;
    constants = constants || clauses[i].constant != nullptr;
    phrases = phrases || clauses[i].phrase != nullptr;
  }
  if (clauses.size() != 2 &&
      others < kNestedOthersOverLead * clauses.front().docs) {
    return {};
  }
  if (constants &&
      clauses.front().docs * kConstantLeadDensity < segment.Docs()) {
    return {};
  }
  const double matches =
    static_cast<double>(clauses.front().docs) * std::sqrt(share);
  if (matches < static_cast<double>(ctx.k) * kNestedMatchesPerHit) {
    return {};
  }
  containers::Fixed<fill::Node*> fills{scratch, clauses.size()};
  containers::Fixed<PrunedClause*> phrase_clauses{scratch, clauses.size()};
  absl::Cleanup drop = [&] noexcept {
    DestroyEach(fills);
    DestroyEach(phrase_clauses);
  };
  for (size_t i = 1; i != clauses.size(); ++i) {
    if (clauses[i].phrase != nullptr) {
      phrase_clauses[i] =
        MakeConjunctionClause(*clauses[i].phrase, ctx).release();
      if (!phrase_clauses[i]) {
        return {};
      }
      continue;
    }
    if (clauses[i].constant == nullptr) {
      continue;
    }
    fills[i] = clauses[i].constant->PlanFill(ScoredOf(ctx), merge).release();
    if (!fills[i]) {
      return {};
    }
  }
  const auto* const doc = irs::detail::DocOf(
    irs::detail::FieldOf(clauses.front().terms.front(), nullptr));
  const bool posting_lead = clauses.front().terms.size() == 1;
  const auto size = clauses.size();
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
                   segment, own, posting.Args(ctx.memory, &ctx.fetcher));
    };
    const auto each = [&](const NestedClause& clause) {
      return [&clause, &prepare](auto& one, size_t j) {
        prepare(one, clause.terms[j]);
      };
    };
    const auto erased = [&](size_t i) -> PrunedClause::ptr {
      const auto& clause = clauses[i];
      if (clause.phrase != nullptr) {
        return PrunedClause::ptr{std::exchange(phrase_clauses[i], nullptr)};
      }
      if (clause.constant != nullptr) {
        return MakeArenaUnique<PrunedClauseImpl<Window>>(
          ctx.memory, std::piecewise_construct,
          std::forward_as_tuple(ctx.memory, size_t{1},
                                [&](fill::Erased& leaf, size_t) {
                                  leaf = fill::Erased{fill::Node::ptr{
                                    std::exchange(fills[i], nullptr)}};
                                }),
          irs::detail::Scored{&ctx.memory, merge, 0}, clause.bound);
      }
      if (clause.terms.size() == 1) {
        const auto& posting = clause.terms.front();
        const auto& own = *posting.state.reader;
        return MakeArenaUnique<PrunedClauseImpl<Leaf>>(
          ctx.memory, posting.state.cookie, doc, irs::detail::LayoutOf(own),
          segment, own, posting.Args(ctx.memory, &ctx.fetcher));
      }
      return MakeArenaUnique<PrunedClauseImpl<Group>>(
        ctx.memory, ctx.memory, clause.terms.size(), each(clause));
    };
    const auto build = [&]<typename Lead, typename Others>(
                         auto&& lead, auto&& others_args) -> Root::ptr {
      if (excludes.empty() && exclude_filters.empty()) {
        return MakeShape<PrunedConjunction, Lead, Others, utils::Empty,
                         utils::Empty>(ctx, ctx.memory, ctx.fetcher, size,
                                       std::piecewise_construct,
                                       std::forward<decltype(lead)>(lead),
                                       others_args, std::forward_as_tuple());
      }
      const uint64_t lead_docs = clauses.front().docs;
      return irs::detail::BuildBlockExcludes<Root::ptr, P>(
        ctx.memory, excludes, exclude_filters, nullptr, segment, lead_docs,
        lead_docs, [&]<typename Exclude>(auto&& negated) -> Root::ptr {
          return MakeShape<PrunedConjunction, Lead, Others, utils::Empty,
                           Exclude>(
            ctx, ctx.memory, ctx.fetcher, size, std::piecewise_construct,
            std::forward<decltype(lead)>(lead), others_args,
            std::forward<decltype(negated)>(negated));
        });
    };
    const auto make = [&]<typename Lead>(auto&& lead) -> Root::ptr {
      const auto erasing = [&]<typename Clause> {
        return build.template operator()<Lead, PrunedLeaves<Clause>>(
          std::forward<decltype(lead)>(lead),
          [&](size_t i) { return std::make_tuple(erased(i + 1)); });
      };
      if (constants) {
        return erasing.template operator()<ErasedClause>();
      }
      if (phrases) {
        return erasing.template operator()<ErasedProbeClause>();
      }
      using Others = PrunedLeaves<Group>;
      return build.template operator()<Lead, Others>(
        std::forward<decltype(lead)>(lead), [&](size_t i) {
          const auto& clause = clauses[i + 1];
          return std::make_tuple(std::ref(ctx.memory), clause.terms.size(),
                                 each(clause));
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
                              posting.Args(ctx.memory, &ctx.fetcher)));
    }
    return make.template operator()<DisjunctionLead<Input>>(
      std::forward_as_tuple(ctx.memory, first.terms.size(), each(first)));
  });
}

}  // namespace irs::top
