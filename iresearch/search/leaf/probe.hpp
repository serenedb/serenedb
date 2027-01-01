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

#include <limits>
#include <span>
#include <type_traits>
#include <utility>
#include <vector>

#include "iresearch/index/segment/view.hpp"
#include "iresearch/search/bitset/fold_reach.hpp"
#include "iresearch/search/bitset/window_set.hpp"
#include "iresearch/search/leaf/posting_probe.hpp"
#include "iresearch/search/plan/collect.hpp"
#include "iresearch/search/plan/plan.hpp"
#include "iresearch/search/plan/resolve.hpp"
#include "iresearch/search/probe/impl.hpp"
#include "iresearch/search/probe/make.hpp"
#include "iresearch/search/probe/posting_scored.hpp"
#include "iresearch/search/queries/term_state.hpp"
#include "iresearch/search/scorers/score_args.hpp"

namespace irs::detail {

enum class ProbeOrder : uint8_t {
  Narrowest,
  Densest,
};

inline constexpr uint64_t kNotesDocsPerRow = 4;

template<typename Term>
bool KeepsNotes(std::span<const Term> terms,
                std::span<const QueryBuilder::ptr> filters,
                uint64_t rows) noexcept {
  const auto most = rows * kNotesDocsPerRow;
  return (!terms.empty() && CookieOf(terms.back()).docs_count <= most) ||
         (!filters.empty() && filters.back()->EstimateMax() <= most);
}

template<typename Term, typename Visit>
bool VisitClauses(std::span<const Term> terms,
                  std::span<const QueryBuilder::ptr> filters,
                  const TermReader* field, const Scorer* scorer, score_t boost,
                  ProbeOrder order, Visit&& visit) {
  return VisitOrderedOf(
    terms, filters, order != ProbeOrder::Densest, 0,
    std::numeric_limits<size_t>::max(),
    [&](const Term& term) {
      return visit(ClauseOf(term, field, scorer, boost), nullptr);
    },
    [&](const QueryBuilder& child) {
      return visit(PostingClause{TermState{nullptr, PostingMeta{}}}, &child);
    });
}

template<typename Term, typename Scoring>
bool ConcreteClauses(std::span<const Term> terms,
                     std::span<const QueryBuilder::ptr> filters,
                     const TermReader* field, const Scoring& scoring,
                     const duckdb::InputFile*& doc) {
  if (!filters.empty() || terms.empty()) {
    return false;
  }
  if constexpr (kScores<Scoring>) {
    if (scoring.uniformity < Terms::Scored) {
      return false;
    }
    for (size_t i = 0; i != terms.size(); ++i) {
      SDB_ASSERT(CookieOf(terms[i]).docs_count != 0);
      if (!ClauseOf(terms[i], field, scoring.scorer).stats.stats) {
        return false;
      }
    }
  }
  doc = DocOf(FieldOf(terms.front(), field));
  return true;
}

template<typename Result, typename P = NoPins, typename Term, typename Scoring,
         typename ProbeClause, typename Make>
Result BuildProbeLeaves(std::span<const Term> terms,
                        std::span<const QueryBuilder::ptr> filters,
                        const TermReader* field, const SegmentView& segment,
                        uint64_t interrogations, ProbeOrder order,
                        const Scoring& scoring, ProbeClause&& clause,
                        Make&& make, probe::Node::ptr folded = {}) {
  constexpr bool kScored = kScores<Scoring>;
  SDB_ASSERT(!terms.empty() || !filters.empty());
  const duckdb::InputFile* doc = nullptr;
  if (ConcreteClauses(terms, filters, field, scoring, doc)) {
    return Resolve<P>(doc, [&]<typename Input> -> Result {
      if constexpr (kScored) {
        using Leaf = PostingProbeScored<Input>;
        return make.template operator()<Leaf>(
          terms.size(), [&](Leaf& leaf, size_t i) {
            const auto posting =
              ClauseOf(terms[i], field, scoring.scorer, scoring.boost);
            leaf.Prepare(posting.state.cookie, doc, segment,
                         *posting.state.reader,
                         scoring.recipe.Args(posting.stats, posting.boost));
          });
      } else {
        using Leaf = PostingProbe<Input>;
        return make.template operator()<Leaf>(
          terms.size(), [&](Leaf& leaf, size_t i) {
            const auto& own = FieldOf(terms[i], field);
            leaf.Prepare(CookieOf(terms[i]), DocOf(own), LayoutOf(own),
                         BoundsOf(own));
          });
      }
    });
  }
  std::vector<probe::Erased> leaves;
  leaves.reserve(terms.size() + filters.size() + (folded ? 1 : 0));
  if (folded) {
    leaves.emplace_back(std::move(folded));
  }
  const auto ask = [&](const PostingClause& posting,
                       const QueryBuilder* child) {
    auto node = clause(posting, child, interrogations);
    if (!node) {
      return false;
    }
    leaves.emplace_back(std::move(node));
    if (order == ProbeOrder::Narrowest &&
        !FoldReachesSegment(static_cast<doc_id_t>(segment.Docs()))) {
      interrogations =
        RowsLeft(interrogations,
                 child ? child->EstimateMax() : posting.state.cookie.docs_count,
                 segment.Docs());
    }
    return true;
  };
  if (!VisitClauses(terms, filters, field, scoring.scorer, scoring.boost, order,
                    ask)) {
    return {};
  }
  return Resolve<BoolAxis>(
    KeepsNotes(terms, filters, interrogations), [&]<bool Notes> -> Result {
      return make.template operator()<probe::Erased, Notes>(
        leaves.size(),
        [&](probe::Erased& leaf, size_t i) { leaf = std::move(leaves[i]); });
    });
}

}  // namespace irs::detail
