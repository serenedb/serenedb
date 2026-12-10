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

#include "iresearch/search/filters/vector_radius_filter.hpp"

#include "iresearch/formats/hnsw/hnsw_reader.hpp"
#include "iresearch/formats/ivf/ivf_reader.hpp"
#include "iresearch/search/detail/collectors.hpp"
#include "iresearch/search/filters/vector_exact_filter.hpp"

namespace irs {

QueryBuilder::ptr ByRadius::PrepareSegment(const SegmentView& segment,
                                           const PrepareContext& ctx) const {
  const auto& opts = options();
  auto sub_ctx = ctx;
  sub_ctx.Boost(GetBoost());
  if (const auto* hnsw = segment.Hnsw(opts.ann_id)) {
    return hnsw->PrepareRange(segment, sub_ctx, opts, opts.radius,
                              opts.inclusive, 0, &_cache);
  }
  if (const auto* tree = segment.Centroids(opts.ann_id)) {
    return PrepareIvfRange(*tree, segment, sub_ctx, opts, opts.radius,
                           opts.inclusive);
  }
  return PrepareExactVectors(segment, ctx, field_id(), opts.query, opts.ann_id,
                             opts.metric, opts.inner, opts.index_part,
                             opts.has_column_part, opts.radius, opts.inclusive,
                             opts.floor, opts.floor_mode, GetBoost());
}

PrepareCollector::ptr ByRadius::MakeCollectorImpl(const Scorer* scorer,
                                                  StatsArena& stats,
                                                  uint32_t) const {
  return std::make_unique<AllCollector>(scorer, stats);
}

}  // namespace irs
