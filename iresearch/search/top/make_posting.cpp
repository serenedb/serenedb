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

#include <memory>

#include "iresearch/index/segment_view.hpp"
#include "iresearch/search/detail/resolve.hpp"
#include "iresearch/search/lead/impl.hpp"
#include "iresearch/search/lead/plan.hpp"
#include "iresearch/search/scorers/all_docs_score.hpp"
#include "iresearch/search/top/family.hpp"
#include "iresearch/search/top/posting.hpp"
#include "iresearch/search/top/single_posting.hpp"
#include "iresearch/search/top/walk.hpp"

namespace irs::top {

Root::ptr Family::MakePosting(const irs::detail::PostingClause& posting,
                              const SegmentView& segment, const Context& ctx,
                              ScoreMergeType) {
  const auto& meta = posting.state.cookie;
  SDB_ASSERT(posting.state.reader != nullptr);
  const auto& own = *posting.state.reader;
  const auto args = posting.Args(&ctx.fetcher);
  if (meta.docs_count == 1) {
    return irs::detail::WithTable(ctx.table, [&](auto table) -> Root::ptr {
      auto root = std::make_unique<SinglePosting<decltype(table)>>(table);
      root->Prepare(meta, segment, own, args);
      return root;
    });
  }
  const auto* const doc = irs::detail::DocOf(own);
  if (const auto value = irs::detail::ConstantOf(segment, own, args)) {
    return lead::ResolvePostingDocs<Root::ptr>(
      posting, [&]<typename Leaf>(auto&&... rest) -> Root::ptr {
        return Constant<Leaf>(ctx, *value,
                              std::forward<decltype(rest)>(rest)...);
      });
  }
  if (IsInline(meta)) {
    return irs::detail::WithTable(ctx.table, [&](auto table) -> Root::ptr {
      auto root = std::make_unique<InlinePosting<decltype(table)>>(table);
      root->Prepare(meta, segment, own, args);
      return root;
    });
  }
  return Resolve(doc, [&]<typename Input> -> Root::ptr {
    return irs::detail::WithTable(ctx.table, [&](auto table) -> Root::ptr {
      auto root =
        std::make_unique<Posting<Input, utils::Empty, decltype(table)>>(
          table, std::piecewise_construct, std::forward_as_tuple());
      root->Prepare(meta, doc, segment, own, args, irs::detail::LayoutOf(own),
                    irs::detail::BoundsOf(own));
      return root;
    });
  });
}

}  // namespace irs::top
