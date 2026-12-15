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

#include "iresearch/search/queries/docs_mask_query.hpp"

#include <utility>

#include "iresearch/index/docs_mask/docs_mask.hpp"
#include "iresearch/index/segment_view.hpp"
#include "iresearch/search/fill/impl.hpp"
#include "iresearch/search/filters/all_filter.hpp"
#include "iresearch/search/probe/impl.hpp"
#include "iresearch/search/queries/boolean_query.hpp"
#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/down_cast.hpp"
#include "iresearch/utils/memory.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace irs {
namespace {

uint32_t MaskedCount(const SegmentView& segment) noexcept {
  return segment.Docs() - segment.LiveDocs();
}

class MaskQuery : public QueryBuilder {
 public:
  MaskQuery(const SegmentView& segment, uint32_t masked) noexcept
    : QueryBuilder{segment, masked, QueryKind::DocsMask} {}

  probe::Node::ptr PlanProbe(const detail::ScoredCtx& ctx,
                             uint64_t) const final {
    return ResolveDocsMask(
      _segment, [&]<DocsMaskType Mask>(Mask docs_mask) -> probe::Node::ptr {
        return MakeArenaUnique<probe::Impl<Mask>>(ctx.memory,
                                                  std::move(docs_mask));
      });
  }

  fill::Node::ptr PlanFill(const detail::ScoredCtx& ctx,
                           ScoreMergeType) const final {
    return ResolveDocsMask(
      _segment, [&]<DocsMaskType Mask>(Mask docs_mask) -> fill::Node::ptr {
        return MakeArenaUnique<fill::Impl<Mask>>(ctx.memory,
                                                 std::move(docs_mask));
      });
  }

  count::Root::ptr PlanCount(const count::Context&) const final { return {}; }
  docs::Root::ptr PlanDocs(const docs::Context&) const final { return {}; }
  hits::Root::ptr PlanScored(const hits::Context&) const final { return {}; }
  top::Root::ptr PlanTop(const top::Context&) const final { return {}; }
  lead::Node::ptr PlanLead(const detail::ScoredCtx&) const final { return {}; }

  void Visit(PreparedStateVisitor&, score_t) const final {}

  score_t Boost() const noexcept final { return kNoBoost; }
};

}  // namespace

QueryBuilder::ptr WithDocsMask(QueryBuilder::ptr query,
                               const SegmentView& segment,
                               const PrepareContext& ctx) {
  const auto masked = MaskedCount(segment);
  if (!query || masked == 0 || QueryBuilder::IsEmpty(*query) ||
      query->Kind() == QueryKind::Ann) {
    return query;
  }

  auto& memory = ctx.memory;
  auto mask = MakeArenaUnique<MaskQuery>(memory, segment, masked);
  auto* const profile = query->Profile();
  const auto node = query->ProfileNode();
  QueryBuilder::ptr result;
  if (ctx.collector != nullptr && query->Kind() == QueryKind::Boolean) {
    const auto& nested = irs::utils::downCast<BooleanQuery>(*query);
    const auto stats = nested.Stats();
    BooleanBuilder builder{memory,
                           segment,
                           nested.DeclaredMinShouldMatch(),
                           nested.Boost(),
                           nested.MergeType(),
                           ctx.collector,
                           ctx.needs_terms};
    builder.Inherit(nested);
    builder.Add(std::move(mask), Occur::MustNot);
    result = builder.Finish();
    if (result && result->Kind() == QueryKind::Boolean) {
      const_cast<QueryBuilder&>(*result).SetStats(stats);
    }
  } else {
    BooleanBuilder builder{
      memory,        segment,        0, kNoBoost, ScoreMergeType::Sum,
      ctx.collector, ctx.needs_terms};
    builder.Add(std::move(query), Occur::Must);
    builder.Add(std::move(mask), Occur::MustNot);
    result = builder.Finish();
  }
  if (profile && !QueryBuilder::IsEmpty(*result)) {
    result->SetProfile(*profile, node);
  }
  return result;
}

}  // namespace irs
