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

#include "iresearch/search/filters/vector_exact.hpp"

#include "iresearch/formats/hnsw/reader.hpp"
#include "iresearch/formats/ivf/reader.hpp"
#include "iresearch/index/segment/reader.hpp"
#include "iresearch/search/filters/vector_options.hpp"
#include "iresearch/search/queries/vector_exact.hpp"
#include "iresearch/search/scorers/collectors.hpp"
#include "iresearch/utils/memory/tracked.hpp"

namespace irs {

QueryBuilder::ptr PrepareExactVectors(
  const SegmentView& segment, const PrepareContext& ctx, field_id column_id,
  std::span<const float> query, field_id ann_id, VectorMetric metric,
  const std::shared_ptr<const Filter>& inner_filter,
  const std::shared_ptr<const Filter>& index_part, bool has_column_part,
  float radius, bool inclusive, score_t boost, bool maxsim) {
  const bool bounded = radius != std::numeric_limits<float>::max();
  const auto* column = segment.Column(column_id);
  const AnnEntries* entries = nullptr;
  if (column && column->RowCount() == 0) {
    column = nullptr;
  }
  if (column && maxsim) {
    entries = segment.Base().Reader().Entries(column_id);
    column = entries ? &entries->Vectors() : nullptr;
  }
  if (!column) {
    if (bounded) {
      return QueryBuilder::Empty();
    }
  } else if (maxsim) {
    if (!column->Child() || column->ArraySize() == 0 ||
        query.size() % column->ArraySize() != 0) {
      return QueryBuilder::Empty();
    }
  } else if (!column->Child() || column->ArraySize() != query.size()) {
    return QueryBuilder::Empty();
  }
  QueryBuilder::ptr inner;
  if (!PrepareInnerFilter(inner_filter, segment, ctx, inner)) {
    return QueryBuilder::Empty();
  }
  AnnExactCodes codes;
  if (const auto* hnsw = segment.Hnsw(ann_id); hnsw && column && !entries) {
    codes = hnsw->PrepareExact(ctx, query, metric);
  }
  std::optional<score_t> threshold;
  if (bounded) {
    threshold = RadiusThreshold(metric, radius);
  }
  auto built = std::make_unique<ExactVectorQuery>(
    segment, column, segment.Base().Reader(),
    TrackedVector<float>{query.begin(), query.end(), ctx.memory}, metric,
    ctx.boost * boost,
    PrefilterOf(std::move(inner), index_part, has_column_part, segment, ctx),
    std::move(codes), threshold, inclusive, entries);
  built->SetStats(ctx.Record());
  return built;
}

QueryBuilder::ptr ByVectorExact::PrepareSegment(
  const SegmentView& segment, const PrepareContext& ctx) const {
  const auto& opts = options();
  return PrepareExactVectors(segment, ctx, field_id(), opts.query, opts.ann_id,
                             opts.metric, opts.inner, opts.index_part,
                             opts.has_column_part, opts.radius, opts.inclusive,
                             GetBoost(), opts.maxsim);
}

}  // namespace irs
