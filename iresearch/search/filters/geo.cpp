////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2014-2023 ArangoDB GmbH, Cologne, Germany
/// Copyright 2004-2014 triAGENS GmbH, Cologne, Germany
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
////////////////////////////////////////////////////////////////////////////////

#include "iresearch/search/filters/geo.hpp"

#include <absl/algorithm/container.h>

#include <utility>

#include "iresearch/index/segment/reader.hpp"
#include "iresearch/index/segment/view.hpp"
#include "iresearch/search/filters/all.hpp"
#include "iresearch/search/queries/approx.hpp"
#include "iresearch/search/queries/geo.hpp"
#include "iresearch/search/queries/multiterm.hpp"
#include "iresearch/search/scorers/collectors.hpp"
#include "iresearch/utils/debug/assert.hpp"

namespace irs {
namespace {

QueryBuilder::ptr PrepareCells(const SegmentView& segment,
                               const PrepareContext& ctx,
                               std::span<const std::string> cells,
                               const TermReader* reader) {
  SDB_ASSERT(absl::c_is_sorted(cells));
  if (!reader) {
    return QueryBuilder::Empty();
  }
  auto terms = reader->iterator();
  if (!terms) [[unlikely]] {
    return QueryBuilder::Empty();
  }
  auto query =
    std::make_unique<MultiTermQuery>(segment, kNoBoost, ScoreMergeType::Noop);
  auto& state = query->State();
  state.Prepare(reader);
  for (const std::string_view cell : cells) {
    if (terms->seek(ViewCast<byte_type>(cell))) {
      state.Push(terms->cookie(), kNoBoost);
    }
  }
  PrepareContext of_cells = ctx;
  of_cells.needs_terms = ctx.KeepsTerms();
  of_cells.collector = nullptr;
  return MultiTermQuery::Finish(std::move(query), of_cells);
}

}  // namespace

QueryBuilder::ptr GeoFilter::PrepareSegment(const SegmentView& segment,
                                            const PrepareContext& ctx) const {
  const auto& own = options();
  auto candidates = own.everywhere
                      ? irs::All{}.PrepareSegment(segment, ctx)
                      : PrepareCells(segment, ctx, own.terms,
                                     segment.Field(field_id(), dict()));
  if (!candidates || candidates->Kind() == QueryKind::Empty) {
    return QueryBuilder::Empty();
  }
  const auto boost = ctx.boost * GetBoost();
  if (!field_limits::valid(own.store_field_id)) {
    auto query =
      std::make_unique<ApproxQuery>(segment, std::move(candidates), boost);
    query->SetStats(ctx.Record());
    return query;
  }
  SDB_ASSERT(own.check);
  auto query = std::make_unique<GeoQuery>(segment, std::move(candidates),
                                          own.store_field_id, own.check, boost);
  query->SetStats(ctx.Record());
  return query;
}

PrepareCollector::ptr GeoFilter::MakeCollectorImpl(const Scorer* scorer,
                                                   StatsArena& stats,
                                                   uint32_t) const {
  return std::make_unique<AllCollector>(scorer, stats);
}

}  // namespace irs
