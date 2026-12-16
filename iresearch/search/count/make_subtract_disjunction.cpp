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

#include <array>
#include <span>
#include <utility>

#include "iresearch/index/segment_view.hpp"
#include "iresearch/search/count/family.hpp"
#include "iresearch/search/count/subtract.hpp"
#include "iresearch/search/detail/boolean_builder.hpp"
#include "iresearch/utils/empty.hpp"

namespace irs::count {

Root::ptr MakeSubtractDisjunction(const detail::PostingClause& first,
                                  const detail::PostingClause& second,
                                  const SegmentView& segment,
                                  const Context& ctx) {
  SDB_ASSERT(!ctx.table);
  const auto* rarest = &first;
  const auto* densest = &second;
  if (rarest->state.cookie.docs_count > densest->state.cookie.docs_count) {
    std::swap(rarest, densest);
  }
  const std::array<detail::PostingClause, 2> terms{*rarest, *densest};
  auto conjunction = detail::builder::MakeSparseConjunction<Family>(
    terms, {}, segment, ctx, detail::NoScoring{}, utils::Empty{});
  if (!conjunction) {
    return {};
  }
  return MakeArenaUnique<Subtract>(
    ctx.memory,
    MakeSum(ctx.memory, MakeTermCount(ctx.memory, *rarest, ctx.partial),
            MakeTermCount(ctx.memory, *densest, ctx.partial)),
    std::move(conjunction), ctx.partial);
}

}  // namespace irs::count
