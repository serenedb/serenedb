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

#include <span>

#include "iresearch/index/segment_view.hpp"
#include "iresearch/search/detail/resolve.hpp"
#include "iresearch/search/hits/family.hpp"
#include "iresearch/search/hits/posting.hpp"
#include "iresearch/search/queries/boolean_query.hpp"
#include "iresearch/search/scorers/all_docs_score.hpp"
#include "iresearch/utils/empty.hpp"

namespace irs::hits {

Root::ptr Family::MakeBoosted(
  std::span<const irs::detail::PostingClause> must,
  std::span<const QueryBuilder::ptr> must_filters,
  std::span<const irs::detail::PostingClause> should,
  std::span<const QueryBuilder::ptr> should_filters, const SegmentView& segment,
  const Context& ctx, ScoreMergeType merge, score_t absorbed) {
  if (merge != ScoreMergeType::Sum || absorbed != 0 || must.size() != 1 ||
      should.size() != 1 || !must_filters.empty() || !should_filters.empty()) {
    return {};
  }
  const auto& lead = must.front();
  const auto& boost = should.front();
  const auto& meta = lead.state.cookie;
  const auto& boost_meta = boost.state.cookie;
  if (meta.docs_count <= 1 || meta.docs_count < boost_meta.docs_count ||
      lead.stats.stats == nullptr || boost.stats.stats == nullptr) {
    return {};
  }
  SDB_ASSERT(lead.state.reader != nullptr);
  SDB_ASSERT(boost.state.reader != nullptr);
  const auto& own = *lead.state.reader;
  const auto& boost_own = *boost.state.reader;
  const auto* const doc = irs::detail::DocOf(own);
  if (irs::detail::DocOf(boost_own) != doc || !irs::detail::FreqOf(own) ||
      !irs::detail::FreqOf(boost_own)) {
    return {};
  }
  const auto args = lead.Args(ctx.memory, &ctx.fetcher);
  const auto boost_args = boost.Args(ctx.memory, &ctx.fetcher);
  if (irs::detail::ConstantOf(segment, own, args) ||
      irs::detail::ConstantOf(segment, boost_own, boost_args)) {
    return {};
  }
  return Resolve(doc, [&]<typename Input> -> Root::ptr {
    auto root = MakeArenaUnique<Posting<Input, BoostTerm<Input>, utils::Empty>>(
      ctx.memory, std::piecewise_construct, std::forward_as_tuple(ctx.fetcher),
      std::forward_as_tuple());
    root->Prepare(meta, doc, segment, own, args, irs::detail::LayoutOf(own),
                  irs::detail::BoundsOf(own));
    root->Optional().Prepare(boost_meta, doc, segment, boost_own, boost_args);
    return root;
  });
}

}  // namespace irs::hits
