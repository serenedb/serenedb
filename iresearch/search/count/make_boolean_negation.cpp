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

#include <cstdint>
#include <span>
#include <utility>

#include "iresearch/index/docs_mask/docs_mask.hpp"
#include "iresearch/index/segment_view.hpp"
#include "iresearch/search/count/disjoint.hpp"
#include "iresearch/search/count/family.hpp"
#include "iresearch/search/count/live_count.hpp"
#include "iresearch/search/count/make.hpp"
#include "iresearch/search/count/subtract.hpp"
#include "iresearch/search/detail/boolean_builder.hpp"
#include "iresearch/search/detail/resolve.hpp"
#include "iresearch/search/detail/with_mask.hpp"

namespace irs::count {
namespace {

Root::ptr MakeLiveCount(PlanMemory& memory, const SegmentView& segment) {
  return ResolveDocsMask(segment,
                         [&]<DocsMaskType Mask>(Mask docs_mask) -> Root::ptr {
                           return MakeArenaUnique<LiveCount<Mask>>(
                             memory, std::move(docs_mask), LiveEnd(segment));
                         });
}

}  // namespace

Root::ptr MakeLiveTerm(PlanMemory& memory, const detail::PostingClause& term,
                       const SegmentView& segment) {
  const auto& field = *term.state.reader;
  const auto* doc = detail::DocOf(field);
  const auto& meta = detail::CookieOf(term);
  const bool many = meta.docs_count != 1;
  return ResolveDocsMask(
    segment, [&]<DocsMaskType Mask>(Mask docs_mask) -> Root::ptr {
      return Resolve(detail::DocOf(field), [&]<typename Input> -> Root::ptr {
        return MakeArenaUnique<LiveTermCount<Mask, Input>>(
          memory, std::move(docs_mask), meta, doc, detail::LayoutOf(field),
          many && detail::BoundsOf(field), many && detail::FreqOf(field));
      });
    });
}

Root::ptr Family::MakeNegation(const BooleanQuery& query,
                               const SegmentView& segment, uint64_t candidates,
                               const Context& ctx) {
  const auto exclude_terms = query.Terms(Occur::MustNot);
  const auto exclude_filters = query.Queries(Occur::MustNot);
  if (ctx.table != nullptr) {
    return detail::builder::MakeSparseNegation<Family>(
      exclude_terms, exclude_filters, segment, candidates, ctx);
  }
  if (detail::OnlyMask(exclude_terms, exclude_filters)) {
    return MakeLiveCount(ctx.memory, segment);
  }
  if (const auto split = detail::SplitMask(exclude_filters); split.masked) {
    if (exclude_terms.size() == 1 && split.rest.empty()) {
      if (auto live =
            MakeLiveTerm(ctx.memory, exclude_terms.front(), segment)) {
        return MakeArenaUnique<Subtract>(ctx.memory,
                                         MakeLiveCount(ctx.memory, segment),
                                         std::move(live), ctx.partial);
      }
    }
    return detail::builder::MakeWindowNegation<Family>(
      exclude_terms, exclude_filters, segment, ctx);
  }
  const auto plan_excluded = [=, &segment]() -> Root::ptr {
    if (exclude_terms.size() + exclude_filters.size() == 1) {
      return exclude_terms.empty() ? exclude_filters.front()->PlanCount(ctx)
                                   : MakePosting(exclude_terms.front(), segment,
                                                 ctx, ScoreMergeType::Noop);
    }
    if (exclude_filters.empty() &&
        SubtractsPair(exclude_terms, static_cast<doc_id_t>(segment.Docs()))) {
      if (auto subtracted = MakeSubtractDisjunction(
            exclude_terms.front(), exclude_terms.back(), segment, ctx)) {
        return subtracted;
      }
    }
    return detail::builder::MakeDisjunction<Family>(
      exclude_terms, exclude_filters, nullptr, segment, detail::NoScoring{},
      ctx, 0);
  };
  auto excluded =
    exclude_filters.empty() && query.Bucket(Occur::MustNot).disjoint
      ? MakeWholeCount(detail::SumDocs(exclude_terms), ctx,
                       [exclude_terms, ctx] {
                         return MakeTermsSum(exclude_terms, nullptr, ctx);
                       })
      : plan_excluded();
  if (!excluded) {
    return {};
  }
  return MakeArenaUnique<Subtract>(
    ctx.memory, MakeAllCount(ctx.memory, static_cast<doc_id_t>(segment.Docs())),
    std::move(excluded), ctx.partial);
}

}  // namespace irs::count
