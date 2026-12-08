////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2019 ArangoDB GmbH, Cologne, Germany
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
/// Copyright holder is ArangoDB GmbH, Cologne, Germany
///
/// @author Andrey Abramov
////////////////////////////////////////////////////////////////////////////////

#include "multiterm_query.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <limits>
#include <ranges>
#include <span>
#include <utility>
#include <vector>

#include "iresearch/formats/posting/doc_input.hpp"
#include "iresearch/formats/term_reader.hpp"
#include "iresearch/index/segment_view.hpp"
#include "iresearch/search/filters/all_filter.hpp"
#include "iresearch/search/queries/prepared_state_visitor.hpp"
#include "iresearch/search/queries/term_query.hpp"
#include "iresearch/search/scorers/constant_score.hpp"
#include "iresearch/search/scorers/scorer.hpp"
#include "iresearch/utils/shared.hpp"

namespace irs {
namespace {

void PrefetchPostings(const TermReader& reader,
                      std::span<const MultiTermState::Entry> terms,
                      TrackedAllocator<> alloc) {
  if (const auto* doc = reader.Handles().doc; doc != nullptr) {
    PrefetchDocExtents(
      *doc,
      terms | std::views::transform(
                [](const MultiTermState::Entry& entry) -> const PostingMeta& {
                  return entry.cookie;
                }),
      alloc);
  }
}

}  // namespace

QueryBuilder::ptr MultiTermQuery::Finish(ArenaUniquePtr<MultiTermQuery> query,
                                         const PrepareContext& ctx) {
  const auto walked = query->_state.Walked();
  const auto* const scorer = ctx.Record().scorer;
  if (IsConstantScore(scorer)) {
    for (auto& entry : walked) {
      entry.boost = kNoBoost;
    }
  }
  absl::c_sort(walked, [](const auto& l, const auto& r) {
    if (l.cookie.docs_count != r.cookie.docs_count) {
      return l.cookie.docs_count > r.cookie.docs_count;
    }
    return l.cookie.doc_start > r.cookie.doc_start;
  });
  query->_state.Seal();
  const auto& terms = query->_state.Terms();
  uint64_t sum = 0;
  for (const auto& entry : terms) {
    sum += entry.cookie.docs_count;
  }
  if (sum == 0) {
    query->_state.Release();
    return QueryBuilder::Empty(ctx.memory);
  }
  query->_estimate_min = terms.front().cookie.docs_count;
  query->_estimate_max = ClampEstimate(sum, query->_segment);
  query->_estimate_matches = query->_estimate_max;
  query->_postings = sum;
  query->_leaves = static_cast<uint32_t>(terms.size());
  if (terms.size() > 1 && !scorer && query->_state.Reader() != nullptr) {
    PrefetchPostings(*query->_state.Reader(), terms, ctx.memory.Account());
  }

  if (terms.size() == 1) {
    const auto entry = terms.front();
    query->_state.Release();
    if (!ctx.KeepsTerms() &&
        entry.cookie.docs_count == query->_segment.Docs()) {
      return MakeArenaUnique<AllQuery>(ctx.memory, query->_segment,
                                       entry.boost * query->_boost);
    }
    return MakeTermQuery(ctx.memory, query->_segment, query->_state.Reader(),
                         entry.cookie, entry.boost * query->_boost,
                         detail::StatsRecord{entry.stats, scorer},
                         query->_state.HasRangePostings());
  }
  query->SetStats(ctx.Record());
  return query;
}

void MultiTermQuery::Visit(PreparedStateVisitor& visitor, score_t boost) const {
  visitor.Visit(*this, _state, boost * _boost);
}

}  // namespace irs
