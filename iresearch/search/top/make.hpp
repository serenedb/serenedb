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
#include <cstdint>
#include <memory>
#include <span>
#include <type_traits>
#include <utility>
#include <vector>

#include "iresearch/search/bitset/of.hpp"
#include "iresearch/search/bitset/window_set.hpp"
#include "iresearch/search/bitset/with_mask.hpp"
#include "iresearch/search/boolean/exclusion_of.hpp"
#include "iresearch/search/fill/leaves.hpp"
#include "iresearch/search/filters/filter.hpp"
#include "iresearch/search/match/phrase_match.hpp"
#include "iresearch/search/plan/make_shape.hpp"
#include "iresearch/search/plan/plan.hpp"
#include "iresearch/search/scorers/score_args.hpp"
#include "iresearch/search/top/posting_pruned_disj.hpp"
#include "iresearch/search/top/pruned_clause.hpp"
#include "iresearch/search/top/pruned_disjunction.hpp"
#include "iresearch/search/top/root.hpp"
#include "iresearch/search/top/union_member.hpp"
#include "iresearch/search/top/walk.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/debug/fault_points.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/empty.hpp"

namespace irs::top {

inline uint64_t PrunedCandidates(uint64_t docs, const Context& ctx) noexcept {
  if (docs <= ctx.k || ctx.k == 0) {
    return docs;
  }
  const auto k = static_cast<double>(ctx.k);
  return std::min(docs, static_cast<uint64_t>(
                          k * (1 + std::log(static_cast<double>(docs) / k))));
}

Root::ptr MakeRoot(const QueryBuilder& query, const Context& ctx);

Root::ptr MakeEmpty();

UnionMember::ptr MakeUnionMember(const QueryBuilder& query, const Context& ctx);

UnionMember::ptr MakeUnionMember(const irs::detail::PostingClause& posting,
                                 const SegmentView& segment,
                                 const Context& ctx);

PrunedClause::ptr MakeConjunctionClause(const QueryBuilder& query,
                                        const Context& ctx);

Root::ptr MakeTokenPhrasePruned(const TokenPhraseQuery& query,
                                const Context& ctx);

Root::ptr MakePrunedPosting(const irs::detail::PostingClause& posting,
                            const SegmentView& segment, const Context& ctx);
Root::ptr MakePrunedPosting(
  const irs::detail::PostingClause& posting,
  std::span<const irs::detail::PostingClause> excludes,
  std::span<const QueryBuilder::ptr> exclude_filters,
  const SegmentView& segment, const Context& ctx);

score_t MaxScoreOf(const irs::detail::PostingClause& posting,
                   const SegmentView& segment, const Context& ctx);

bool SeedsFromBestBlocks(const irs::detail::PostingClause& posting,
                         const Context& ctx, uint32_t most_blocks) noexcept;

score_t KthOfBestBlocks(const irs::detail::PostingClause& posting,
                        const SegmentView& segment, const Context& ctx,
                        uint32_t need, score_t bar);

Root::ptr MakePrunedReqOpt(const irs::detail::PostingClause& required,
                           std::span<const irs::detail::PostingClause> optional,
                           const SegmentView& segment, const Context& ctx,
                           ScoreMergeType merge);

Root::ptr MakePrunedUnion(std::span<const irs::detail::PostingClause> terms,
                          std::span<const QueryBuilder::ptr> filters,
                          irs::detail::Terms uniformity,
                          std::span<const irs::detail::PostingClause> excludes,
                          std::span<const QueryBuilder::ptr> exclude_filters,
                          const SegmentView& segment, const Context& ctx);

Root::ptr MakePrunedConjunction(
  std::span<const irs::detail::PostingClause> terms,
  std::span<const QueryBuilder::ptr> filters, irs::detail::Terms uniformity,
  std::span<const irs::detail::PostingClause> excludes,
  std::span<const QueryBuilder::ptr> exclude_filters,
  const SegmentView& segment, const Context& ctx);

enum class Walks : uint8_t {
  Never,
  Learned,
  Always,
};

struct ConjunctionPlan {
  std::span<const irs::detail::PostingClause> terms;
  std::vector<size_t> joined;
  Walks walks = Walks::Never;
  bool windowed = false;
};

template<typename P>
struct PrunedConjunctionMaker {
  static Root::ptr Make(const ConjunctionPlan& plan,
                        irs::detail::Exclusion& exclusion,
                        const SegmentView& segment, const Context& ctx);
};

struct NestedClause {
  std::span<const irs::detail::PostingClause> terms;
  uint64_t docs = 0;
  const QueryBuilder* constant = nullptr;
  const QueryBuilder* phrase = nullptr;
  score_t bound = 0;
};

struct NestedPlan {
  std::vector<NestedClause> clauses;
  std::vector<fill::Node::ptr> fills;
  std::vector<PrunedClause::ptr> phrases;
  Walks walks = Walks::Never;
  bool erased = false;
};

template<typename P>
struct NestedPrunedConjunctionMaker {
  static Root::ptr Make(NestedPlan& plan, irs::detail::Exclusion& exclusion,
                        const SegmentView& segment, const Context& ctx);
};

template<typename P>
struct PrunedDisjunctionMaker {
  static Root::ptr Make(std::span<const irs::detail::PostingClause> terms,
                        irs::detail::Exclusion& exclusion,
                        const SegmentView& segment, const Context& ctx);
};

template<typename P>
struct PrunedUnionMaker {
  static Root::ptr Make(std::span<UnionMember::ptr> members,
                        std::span<const uint32_t> costs,
                        irs::detail::Exclusion& exclusion,
                        const SegmentView& segment, const Context& ctx);
};

template<typename Leaf>
void PreparePosting(Leaf& leaf, const irs::detail::PostingClause& posting,
                    const duckdb::InputFile* doc, const SegmentView& segment,
                    const Context& ctx) {
  const auto& own = *posting.state.reader;
  SDB_ASSERT(irs::detail::DocOf(own) == doc);
  leaf.Prepare(posting.state.cookie, doc, irs::detail::LayoutOf(own), segment,
               own, posting.Args(&ctx.fetcher));
}

}  // namespace irs::top
