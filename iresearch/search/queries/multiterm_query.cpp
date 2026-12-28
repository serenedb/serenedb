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
#include <memory>
#include <ranges>
#include <span>
#include <utility>
#include <vector>

#include "iresearch/formats/posting/doc_input.hpp"
#include "iresearch/formats/term_reader.hpp"
#include "iresearch/index/segment_view.hpp"
#include "iresearch/search/detail/bitset_of.hpp"
#include "iresearch/search/filters/all_filter.hpp"
#include "iresearch/search/queries/prepared_state_visitor.hpp"
#include "iresearch/search/queries/term_query.hpp"
#include "iresearch/search/scorers/constant_score.hpp"
#include "iresearch/search/scorers/scorer.hpp"
#include "iresearch/utils/down_cast.hpp"
#include "iresearch/utils/shared.hpp"

namespace irs {
namespace {

void PrefetchPostings(const TermReader& reader,
                      std::span<const MultiTermState::Entry> terms) {
  if (const auto* doc = reader.Handles().doc; doc != nullptr) {
    PrefetchDocExtents(
      *doc,
      terms | std::views::transform(
                [](const MultiTermState::Entry& entry) -> const PostingMeta& {
                  return entry.cookie;
                }));
  }
}

}  // namespace

bool MultiTermQuery::CollectsOnce(const SegmentView& segment, uint64_t terms,
                                  uint64_t docs) noexcept {
  constexpr uint64_t kMinTerms = 64;
  const auto docs_count = static_cast<doc_id_t>(segment.Docs());
  return terms >= kMinTerms &&
         docs <= terms * detail::SegmentWindows(docs_count) &&
         detail::FoldIsFaster(detail::kFoldPostings<detail::FillNode::ptr>,
                              terms, docs, docs_count);
}

QueryBuilder::ptr MultiTermQuery::Collected(
  const SegmentView& segment, std::span<const detail::PostingClause> terms,
  uint64_t docs) {
  auto query =
    std::make_unique<MultiTermQuery>(segment, kNoBoost, ScoreMergeType::Noop);
  query->_postings = docs;
  query->_leaves = static_cast<uint32_t>(terms.size());
  query->SetDocs(detail::BuildUnion(terms, nullptr,
                                    detail::DocOf(*terms.front().state.reader),
                                    static_cast<doc_id_t>(segment.Docs())));
  return query;
}

QueryBuilder::ptr MultiTermQuery::Joined(QueryBuilder::ptr lhs,
                                         QueryBuilder::ptr rhs) {
  const auto& left = irs::utils::downCast<MultiTermQuery>(*lhs);
  const auto& right = irs::utils::downCast<MultiTermQuery>(*rhs);
  SDB_ASSERT(left.Docs() && right.Docs());
  auto query = std::make_unique<MultiTermQuery>(left._segment, kNoBoost,
                                                ScoreMergeType::Noop);
  query->_postings = left._postings + right._postings;
  query->_leaves = left._leaves + right._leaves;
  detail::BitsetStorage docs{left._docs.End(), memory::kAllocateOnly};
  auto* const words = docs.Words();
  const auto* const left_words = left._docs.Words();
  const auto* const right_words = right._docs.Words();
  for (uint32_t w = 0, count = docs.WordCount(); w != count; ++w) {
    words[w] = left_words[w] | right_words[w];
  }
  docs.Trim();
  query->SetDocs(std::move(docs));
  return query;
}

void MultiTermQuery::SetDocs(detail::BitsetStorage&& docs) {
  const auto count = static_cast<uint32_t>(
    CountBits(std::as_const(docs).Words(), docs.WordCount()));
  _docs = std::move(docs);
  _state = {};
  _estimate_min = count;
  _estimate_max = count;
  _estimate_matches = count;
  _kind = QueryKind::CollectedTerms;
}

QueryBuilder::ptr MultiTermQuery::Finish(std::unique_ptr<MultiTermQuery> query,
                                         const PrepareContext& ctx) {
  auto& terms = query->_state.Terms();
  const auto sum = detail::SumDocs(std::span{terms});
  if (sum == 0) {
    return QueryBuilder::Empty();
  }
  query->_postings = sum;
  query->_leaves = static_cast<uint32_t>(terms.size());
  if (ctx.workers > 1 && !ctx.KeepsTerms() &&
      CollectsOnce(query->_segment, terms.size(), sum)) {
    const auto* const field = query->_state.Reader();
    query->SetDocs(
      detail::BuildUnion(terms, field, detail::DocOf(*field),
                         static_cast<doc_id_t>(query->_segment.Docs())));
    return query;
  }
  const auto* const scorer = ctx.Record().scorer;
  if (IsConstantScore(scorer)) {
    for (auto& entry : terms) {
      entry.boost = kNoBoost;
    }
  }
  query->_state.Sort([](const auto& l, const auto& r) {
    if (l.cookie.docs_count != r.cookie.docs_count) {
      return l.cookie.docs_count > r.cookie.docs_count;
    }
    return l.cookie.doc_start > r.cookie.doc_start;
  });
  query->_estimate_min = terms.front().cookie.docs_count;
  query->_estimate_max = ClampEstimate(sum, query->_segment);
  query->_estimate_matches = query->_estimate_max;
  if (terms.size() > 1 && !scorer && query->_state.Reader() != nullptr) {
    PrefetchPostings(*query->_state.Reader(), terms);
  }

  if (terms.size() == 1) {
    const auto& entry = terms.front();
    if (!ctx.KeepsTerms() &&
        entry.cookie.docs_count == query->_segment.Docs()) {
      return std::make_unique<AllQuery>(query->_segment,
                                        entry.boost * query->_boost);
    }
    const auto* positions = query->_state.PositionsAt(0);
    return MakeTermQuery(query->_segment, query->_state.Reader(), entry.cookie,
                         entry.boost * query->_boost,
                         detail::StatsRecord{entry.stats, scorer},
                         query->_state.HasRangePostings(),
                         positions ? *positions : PostingPositions{});
  }
  query->SetStats(ctx.Record());
  return query;
}

void MultiTermQuery::Visit(PreparedStateVisitor& visitor, score_t boost) const {
  visitor.Visit(*this, _state, boost * _boost);
}

}  // namespace irs
