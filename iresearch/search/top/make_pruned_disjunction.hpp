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

#include <absl/cleanup/cleanup.h>

#include <algorithm>
#include <cstdint>
#include <duckdb/common/fault_points.hpp>
#include <span>
#include <type_traits>
#include <utility>

#include "iresearch/index/segment_view.hpp"
#include "iresearch/search/detail/exclusion_of.hpp"
#include "iresearch/search/detail/resolve.hpp"
#include "iresearch/search/detail/with_mask.hpp"
#include "iresearch/search/top/make.hpp"
#include "iresearch/search/top/posting_pruned_disj.hpp"
#include "iresearch/search/top/pruned_disjunction.hpp"
#include "iresearch/search/top/union_member.hpp"
#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/empty.hpp"
#include "iresearch/utils/owned.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

namespace irs::top {

template<bool kExcludes, typename Leaf, typename P = NoPins, typename Init>
Root::ptr MakeDisjunctionOf(
  Init& init, size_t size, uint64_t postings,
  std::span<const irs::detail::PostingClause> excludes,
  std::span<const QueryBuilder* const> exclude_filters,
  const SegmentView& segment, const Context& ctx) {
  const auto docs_count = static_cast<doc_id_t>(segment.Docs());
  if constexpr (kExcludes) {
    if (!excludes.empty() || !exclude_filters.empty()) {
      const auto candidates = std::min<uint64_t>(postings, segment.Docs());
      return irs::detail::BuildBlockExcludes<Root::ptr, P>(
        ctx.memory, excludes, exclude_filters, nullptr, segment, candidates,
        candidates, [&]<typename Exclude>(auto&& negated) -> Root::ptr {
          return irs::detail::MakeRemovable(
            std::type_identity<Exclude>{},
            std::forward<decltype(negated)>(negated),
            [&]<typename Removable>(auto&& args) -> Root::ptr {
              return MakeShape<PrunedDisjunction, Leaf, Removable>(
                ctx, ctx.memory, size, docs_count, init,
                std::forward<decltype(args)>(args));
            });
        });
    }
  }
  return MakeShape<PrunedDisjunction, Leaf, utils::Empty>(
    ctx, ctx.memory, size, docs_count, init, std::forward_as_tuple());
}

template<bool kExcludes, typename Term, typename P>
Root::ptr PrunedDisjunctionMaker<kExcludes, Term, P>::Make(
  std::span<const Term> terms, std::span<const QueryBuilder* const> filters,
  irs::detail::Terms uniformity, const TermReader* field, const Scorer* scorer,
  score_t boost, std::span<const irs::detail::PostingClause> excludes,
  std::span<const QueryBuilder* const> exclude_filters,
  const SegmentView& segment, const Context& ctx, ScoreMergeType merge,
  uint32_t min_match) {
  SDB_ASSERT(terms.size() + filters.size() > 1);
  SDB_ASSERT(min_match != 0);
  SDB_ASSERT(kExcludes || (excludes.empty() && exclude_filters.empty()));
  if (merge != ScoreMergeType::Sum ||
      uniformity != irs::detail::Terms::Bounded || min_match != 1) {
    return {};
  }
  for (size_t i = 0; i != terms.size(); ++i) {
    if (!irs::detail::ScoresOf(terms[i], scorer)) {
      return {};
    }
  }
  SDB_IF_FAILURE("irs::PruningIterator") {
    THROW_SQL_ERROR(ERR_MSG("intentional debug error"));
  }
  if (!filters.empty()) {
    const auto size = terms.size() + filters.size();
    auto scratch = ArenaAllocator{ctx.memory.Account()};
    containers::Fixed<UnionMember*> members{scratch, size};
    absl::Cleanup drop = [&] noexcept { DestroyEach(members); };
    const std::span costs{scratch.Allocate<uint32_t>(size), size};
    uint64_t postings = 0;
    for (size_t i = 0; i != terms.size(); ++i) {
      const auto posting =
        irs::detail::ClauseOf(terms[i], field, scorer, boost);
      const auto& own = *posting.state.reader;
      const auto* const doc = irs::detail::DocOf(own);
      members[i] = Resolve<P>(irs::detail::DocOf(own),
                              [&]<typename Input> -> UnionMember::ptr {
                                return MakeArenaUnique<TermUnionMember<Input>>(
                                  ctx.memory, posting.state.cookie, doc,
                                  irs::detail::LayoutOf(own), segment, own,
                                  posting.Args(ctx.memory, &ctx.fetcher));
                              })
                     .release();
      costs[i] = posting.state.cookie.docs_count;
      postings += costs[i];
    }
    for (size_t j = 0; j != filters.size(); ++j) {
      const auto i = terms.size() + j;
      members[i] = MakeUnionMember(*filters[j], ctx).release();
      if (!members[i]) {
        return {};
      }
      costs[i] = filters[j]->EstimateMax();
      postings += costs[i];
    }
    const auto init = [&](ErasedUnionLeaf& leaf, size_t i) {
      leaf.Reset(UnionMember::ptr{std::exchange(members[i], nullptr)});
      return costs[i];
    };
    return MakeDisjunctionOf<kExcludes, ErasedUnionLeaf, P>(
      init, size, postings, excludes, exclude_filters, segment, ctx);
  }
  const auto& lead = irs::detail::FieldOf(terms.front(), field);
  const auto* const doc = irs::detail::DocOf(lead);
  return Resolve<P>(irs::detail::DocOf(lead), [&]<typename Input> -> Root::ptr {
    using Leaf = PostingPrunedDisj<Input>;
    const auto init = [&](Leaf& leaf, size_t i) {
      const auto posting =
        irs::detail::ClauseOf(terms[i], field, scorer, boost);
      const auto& own = *posting.state.reader;
      SDB_ASSERT(irs::detail::DocOf(own) == doc);
      leaf.Prepare(posting.state.cookie, doc, irs::detail::LayoutOf(own),
                   segment, own, posting.Args(ctx.memory, &ctx.fetcher));
      return posting.state.cookie.docs_count;
    };
    return MakeDisjunctionOf<kExcludes, Leaf, P>(
      init, terms.size(), irs::detail::SumDocs(terms), excludes,
      exclude_filters, segment, ctx);
  });
}

}  // namespace irs::top
