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

#include "iresearch/search/bitset/of.hpp"
#include "iresearch/search/bitset/window_set.hpp"
#include "iresearch/search/boolean/groups.hpp"
#include "iresearch/search/leaf/posting_probe.hpp"
#include "iresearch/search/leaf/probe.hpp"
#include "iresearch/search/plan/resolve.hpp"
#include "iresearch/search/probe/bitset_docs.hpp"
#include "iresearch/search/probe/boolean_sparse.hpp"
#include "iresearch/search/probe/boolean_window.hpp"
#include "iresearch/search/probe/impl.hpp"
#include "iresearch/search/probe/leaves.hpp"
#include "iresearch/search/probe/make.hpp"
#include "iresearch/search/probe/single_posting.hpp"
#include "iresearch/search/scorers/score_policy.hpp"
#include "iresearch/utils/meta/empty.hpp"

namespace irs::probe {

template<typename Result, typename P = NoPins, typename Make>
Result ResolvePostingDocs(const detail::PostingClause& posting, Make&& make) {
  const auto& meta = posting.state.cookie;
  SDB_ASSERT(meta.docs_count != 0);
  if (IsInline(meta)) {
    return make.template operator()<InlinePostingDocs>(meta);
  }
  const auto& own = *posting.state.reader;
  return Resolve<P>(detail::DocOf(own), [&]<typename Input> -> Result {
    return make.template operator()<detail::PostingProbe<Input>>(
      meta, detail::DocOf(own), detail::LayoutOf(own), detail::BoundsOf(own));
  });
}

template<typename Scoring>
auto ClauseFor(const SegmentView& segment, const detail::ScoredCtx& ctx,
               const Scoring& scoring) {
  if constexpr (detail::kScores<Scoring>) {
    return ScoredClauseOf(segment, ctx, scoring.recipe);
  } else {
    return detail::ProbeClauseOf(segment);
  }
}

template<typename Musts, typename Optional, typename Excludes, typename Score,
         typename... Args>
Node::ptr MakeSparse(Score score, Args&&... args) {
  using Node = BooleanSparse<Musts, Optional, Excludes, Score>;
  return std::make_unique<Impl<Node>>(std::piecewise_construct,
                                      std::forward<Args>(args)..., score);
}

template<template<typename, size_t, bool> typename Leaves, typename Term,
         typename Scoring, typename... Args>
Node::ptr MakeSparseLeaves(std::span<const Term> terms,
                           std::span<const QueryBuilder::ptr> filters,
                           const TermReader* field, const SegmentView& segment,
                           uint64_t interrogations, const Scoring& scoring,
                           const detail::ScoredCtx& ctx, score_t absorbed,
                           Node::ptr folded, const Args&... args) {
  return detail::BuildProbeLeaves<Node::ptr>(
    terms, filters, field, segment, interrogations, detail::ProbeOrder::Densest,
    scoring, ClauseFor(segment, ctx, scoring),
    [&]<typename Leaf, bool Notes = false>(size_t size,
                                           auto&& init) -> Node::ptr {
      const auto make = [&]<typename Any> -> Node::ptr {
        return MakeSparse<utils::Empty, Any, utils::Empty>(
          detail::ScoreOf(scoring, absorbed), std::forward_as_tuple(),
          std::forward_as_tuple(size, std::forward<decltype(init)>(init),
                                args...),
          std::forward_as_tuple());
      };
      if constexpr (Notes &&
                    std::is_same_v<Leaves<Leaf, 0, false>, OrLeaves<Erased>>) {
        if (size > kFewLeaves) {
          return make.template
          operator()<OrLeaves<Erased, 0, detail::kScores<Scoring>, true>>();
        }
      }
      return Resolve<ArityAxis<detail::kRunArity, detail::kRunFloor>>(
        size, [&]<size_t N> -> Node::ptr {
          return make
            .template operator()<Leaves<Leaf, N, detail::kScores<Scoring>>>();
        });
    },
    std::move(folded));
}

template<typename Term, typename Scoring>
Node::ptr MakeSparseDisjunction(std::span<const Term> terms,
                                std::span<const QueryBuilder::ptr> filters,
                                const TermReader* field,
                                const SegmentView& segment,
                                uint64_t interrogations, const Scoring& scoring,
                                const detail::ScoredCtx& ctx, score_t absorbed,
                                Node::ptr folded = {}) {
  SDB_ASSERT(terms.size() + filters.size() > (folded ? 0 : 1));
  return MakeSparseLeaves<OrLeaves>(terms, filters, field, segment,
                                    interrogations, scoring, ctx, absorbed,
                                    std::move(folded));
}

template<typename Term>
Node::ptr MakeWindowDisjunction(std::span<const Term> terms,
                                std::span<const QueryBuilder::ptr> filters,
                                const TermReader* field,
                                const detail::TermScoring& scoring,
                                const detail::ScoredCtx& ctx,
                                score_t absorbed) {
  const duckdb::InputFile* doc = nullptr;
  std::vector<detail::FillNode::ptr> rest;
  if (!detail::CollectDense(terms, filters, field, doc, rest,
                            [&](const QueryBuilder& child) {
                              return child.PlanFill(ctx, scoring.merge);
                            })) {
    return {};
  }
  return detail::BuildWindowSet<Node::ptr>(
    terms, field, doc, rest, scoring,
    [&]<typename Set>(auto&&... args) -> Node::ptr {
      using Node = BooleanWindow<detail::OrGroup<Set>, detail::Scored>;
      return std::make_unique<Impl<Node>>(
        std::piecewise_construct,
        std::forward_as_tuple(std::forward<decltype(args)>(args)...),
        detail::Scored{scoring.merge, absorbed});
    });
}

template<typename Term>
bool TakeProbeWindow(std::span<const Term> terms,
                     std::span<const QueryBuilder::ptr> filters,
                     doc_id_t docs_count, uint64_t interrogations) {
  if (!detail::FoldReachesSegment(docs_count)) {
    return false;
  }
  size_t leaves = terms.size();
  uint64_t docs = detail::SumDocs(terms);
  for (const auto& child : filters) {
    if (child->Kind() != QueryKind::Terms) {
      return false;
    }
    leaves += child->Leaves();
    docs += child->Postings();
  }
  return interrogations * leaves >= docs + detail::SegmentWords(docs_count);
}

template<typename Term, typename Scoring>
Node::ptr MakeDisjunction(std::span<const Term> terms,
                          std::span<const QueryBuilder::ptr> filters,
                          const TermReader* field, const SegmentView& segment,
                          uint64_t interrogations, const Scoring& scoring,
                          const detail::ScoredCtx& ctx, score_t absorbed = 0) {
  SDB_ASSERT(terms.size() + filters.size() > 1);
  const auto docs_count = static_cast<doc_id_t>(segment.Docs());
  if constexpr (detail::kScores<Scoring>) {
    if (TakeProbeWindow(terms, filters, docs_count, interrogations)) {
      if (auto windowed = MakeWindowDisjunction(terms, filters, field, scoring,
                                                ctx, absorbed)) {
        return windowed;
      }
    }
  } else if (!terms.empty() &&
             (filters.empty() || !detail::FoldReachesSegment(docs_count))) {
    const auto* const doc =
      detail::DocOf(detail::FieldOf(terms.front(), field));
    if (detail::TakeProbeBitset(terms, doc, docs_count, interrogations)) {
      auto folded = std::make_unique<Impl<BitsetDocs>>(
        detail::FoldTerms(terms, field, doc, docs_count));
      if (filters.empty()) {
        return folded;
      }
      return MakeSparseDisjunction(std::span<const Term>{}, filters, field,
                                   segment, interrogations, scoring, ctx,
                                   absorbed, std::move(folded));
    }
  }
  return MakeSparseDisjunction(terms, filters, field, segment, interrogations,
                               scoring, ctx, absorbed);
}

template<typename Scoring>
Node::ptr MakeSparseThreshold(std::span<const detail::PostingClause> terms,
                              std::span<const QueryBuilder::ptr> filters,
                              const SegmentView& segment, uint32_t min_match,
                              uint64_t interrogations, const Scoring& scoring,
                              const detail::ScoredCtx& ctx, score_t absorbed) {
  SDB_ASSERT(min_match > 1);
  if (terms.size() + filters.size() < min_match) {
    return {};
  }
  return MakeSparseLeaves<ThresholdLeaves>(terms, filters, nullptr, segment,
                                           interrogations, scoring, ctx,
                                           absorbed, {}, min_match);
}

}  // namespace irs::probe
