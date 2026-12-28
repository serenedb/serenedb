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

#include <cstdint>
#include <span>
#include <tuple>
#include <type_traits>
#include <utility>

#include "iresearch/index/segment/view.hpp"
#include "iresearch/search/bitset/with_mask.hpp"
#include "iresearch/search/boolean/exclusion_of.hpp"
#include "iresearch/search/plan/resolve.hpp"
#include "iresearch/search/top/make.hpp"
#include "iresearch/search/top/posting_pruned_disj.hpp"
#include "iresearch/search/top/pruned_disjunction.hpp"
#include "iresearch/search/top/union_member.hpp"
#include "iresearch/utils/meta/empty.hpp"

namespace irs::top {

template<typename Leaf, typename P, typename Init>
Root::ptr MakeDisjunctionOf(Init& init, size_t size,
                            irs::detail::Exclusion& exclusion,
                            const SegmentView& segment, const Context& ctx) {
  const auto docs_count = static_cast<doc_id_t>(segment.Docs());
  if constexpr (irs::detail::kMayExcludeNothing<P>) {
    if (exclusion.Empty()) {
      return MakeShape<PrunedDisjunction, Leaf, utils::Empty>(
        ctx, size, docs_count, init, std::forward_as_tuple());
    }
  }
  return irs::detail::BuildExclusion<Root::ptr, P>(
    exclusion, segment, [&]<typename Exclude>(auto&& excluded) -> Root::ptr {
      return irs::detail::MakeRemovable(
        std::type_identity<Exclude>{},
        std::forward<decltype(excluded)>(excluded),
        [&]<typename Removable>(auto&& args) -> Root::ptr {
          return MakeShape<PrunedDisjunction, Leaf, Removable>(
            ctx, size, docs_count, init, std::forward<decltype(args)>(args));
        });
    });
}

template<typename P>
Root::ptr PrunedDisjunctionMaker<P>::Make(
  std::span<const irs::detail::PostingClause> terms,
  irs::detail::Exclusion& exclusion, const SegmentView& segment,
  const Context& ctx) {
  const auto* const doc = irs::detail::DocOf(*terms.front().state.reader);
  return Resolve<P>(doc, [&]<typename Input> -> Root::ptr {
    using Leaf = PostingPrunedDisj<Input>;
    const auto init = [&](Leaf& leaf, size_t i) {
      const auto& posting = terms[i];
      const auto& own = *posting.state.reader;
      SDB_ASSERT(irs::detail::DocOf(own) == doc);
      leaf.Prepare(posting.state.cookie, doc, irs::detail::LayoutOf(own),
                   segment, own, posting.Args(&ctx.fetcher));
      return posting.state.cookie.docs_count;
    };
    return MakeDisjunctionOf<Leaf, P>(init, terms.size(), exclusion, segment,
                                      ctx);
  });
}

template<typename P>
Root::ptr PrunedUnionMaker<P>::Make(std::span<UnionMember::ptr> members,
                                    std::span<const uint32_t> costs,
                                    irs::detail::Exclusion& exclusion,
                                    const SegmentView& segment,
                                    const Context& ctx) {
  const auto init = [&](ErasedUnionLeaf& leaf, size_t i) {
    leaf.Reset(std::move(members[i]));
    return costs[i];
  };
  return MakeDisjunctionOf<ErasedUnionLeaf, P>(init, members.size(), exclusion,
                                               segment, ctx);
}

}  // namespace irs::top
