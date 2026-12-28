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
#include <tuple>
#include <utility>

#include "iresearch/index/segment/view.hpp"
#include "iresearch/search/boolean/exclusion_of.hpp"
#include "iresearch/search/plan/resolve.hpp"
#include "iresearch/search/scorers/scorer.hpp"
#include "iresearch/search/top/make.hpp"
#include "iresearch/search/top/pruned_posting.hpp"
#include "iresearch/utils/debug/fault_points.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/empty.hpp"

namespace irs::top {

Root::ptr MakePrunedPosting(
  const irs::detail::PostingClause& posting,
  std::span<const irs::detail::PostingClause> excludes,
  std::span<const QueryBuilder::ptr> exclude_filters,
  const SegmentView& segment, const Context& ctx) {
  SDB_ASSERT(posting.state.reader);
  if (posting.stats.stats == nullptr) {
    return {};
  }
  const auto& meta = posting.state.cookie;
  if (meta.docs_count <= doc_limits::kBlockSize) {
    return {};
  }
  const auto& own = *posting.state.reader;
  if (!irs::detail::BoundsOf(own) || !irs::detail::FreqOf(own)) {
    return {};
  }
  if (!HasScoreBounds(posting.stats.scorer)) {
    return {};
  }
  SDB_IF_FAILURE("irs::PruningIterator") {
    THROW_SQL_ERROR(ERR_MSG("intentional debug error"));
  }
  const auto* const doc = irs::detail::DocOf(own);
  const auto args = posting.Args(&ctx.fetcher);
  auto exclusion = irs::detail::PlanExclusion(
    irs::detail::ExcludeUse::PerBlock, excludes, exclude_filters, segment,
    PrunedCandidates(meta.docs_count, ctx), meta.docs_count);
  if (!exclusion) {
    return {};
  }
  return ResolvePins<InputAxis>(
    std::forward_as_tuple(doc), [&]<typename P> -> Root::ptr {
      return Resolve<P>(doc, [&]<typename Input> -> Root::ptr {
        const auto shape = [&]<typename Exclude>(auto&& excluded) -> Root::ptr {
          return MakeShape<PrunedPosting, Input, Exclude>(
            ctx, std::forward<decltype(excluded)>(excluded), meta, doc,
            irs::detail::LayoutOf(own), segment, own, args);
        };
        if (exclusion->Empty()) {
          return shape.template operator()<utils::Empty>(
            std::forward_as_tuple());
        }
        return irs::detail::BuildExclusion<Root::ptr, P>(*exclusion, segment,
                                                         shape);
      });
    });
}

Root::ptr MakePrunedPosting(const irs::detail::PostingClause& posting,
                            const SegmentView& segment, const Context& ctx) {
  return MakePrunedPosting(posting, {}, {}, segment, ctx);
}

score_t MaxScoreOf(const irs::detail::PostingClause& posting,
                   const SegmentView& segment, const Context& ctx) {
  SDB_ASSERT(posting.state.reader);
  SDB_ASSERT(HasScoreBounds(posting.stats.scorer));
  const auto& meta = posting.state.cookie;
  if (!posting.stats.stats || meta.best_freq == 0) {
    return std::numeric_limits<score_t>::max();
  }
  const auto args = posting.Args(&ctx.fetcher);
  auto source = args.scorer->PrepareScoreBoundSource();
  SDB_ASSERT(source);
  const auto bound = irs::detail::PrepareScore(
    args, segment, posting.state.reader->meta(), *source);
  source->Set(meta.best_freq, meta.best_norm);
  return bound.Score();
}

bool SeedsFromBestBlocks(const irs::detail::PostingClause& posting,
                         const Context& ctx, uint32_t most_blocks) noexcept {
  const auto docs = posting.state.cookie.docs_count;
  return posting.stats.stats && docs >= ctx.k &&
         docs > doc_limits::kBlockSize &&
         BlockIndex::Blocks(docs) <= most_blocks;
}

score_t KthOfBestBlocks(const irs::detail::PostingClause& posting,
                        const SegmentView& segment, const Context& ctx,
                        uint32_t need, score_t bar) {
  SDB_ASSERT(posting.state.reader);
  const auto& meta = posting.state.cookie;
  const auto& own = *posting.state.reader;
  SDB_ASSERT(irs::detail::BoundsOf(own) && irs::detail::FreqOf(own) &&
             HasScoreBounds(posting.stats.scorer));
  const auto* const doc = irs::detail::DocOf(own);
  const auto args = posting.Args(&ctx.fetcher);
  return Resolve(doc, [&]<typename Input> -> score_t {
    return irs::detail::WithTable(ctx.table, [&](auto table) -> score_t {
      PrunedPosting<Input, utils::Empty, decltype(table)> root{
        table,
        std::forward_as_tuple(),
        meta,
        doc,
        irs::detail::LayoutOf(own),
        segment,
        own,
        args};
      return root.KthOfBestBlocks(ctx.k, need, bar);
    });
  });
}

}  // namespace irs::top
