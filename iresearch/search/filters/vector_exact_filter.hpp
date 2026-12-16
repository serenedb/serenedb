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

#include <memory>
#include <vector>

#include "iresearch/index/column_info.hpp"
#include "iresearch/search/filters/filter.hpp"
#include "iresearch/utils/tracked.hpp"

namespace irs {

class ByVectorExact;

struct ByVectorExactOptions {
  using FilterType = ByVectorExact;

  explicit ByVectorExactOptions(TrackedAllocator<> alloc)
    : query{TrackedAllocator<float>{alloc}} {}

  TrackedVector<float> query;
  field_id ann_id = field_limits::invalid();
  VectorMetric metric = VectorMetric::L2Sqr;
  float radius = std::numeric_limits<float>::max();
  bool inclusive = false;
  bool has_column_part = false;
  std::shared_ptr<const Filter> inner;
  std::shared_ptr<const Filter> index_part;

  bool operator==(const ByVectorExactOptions& rhs) const noexcept = default;
};

QueryBuilder::ptr PrepareExactVectors(
  const SegmentView& segment, const PrepareContext& ctx, field_id column_id,
  std::span<const float> query, field_id ann_id, VectorMetric metric,
  const std::shared_ptr<const Filter>& inner_filter,
  const std::shared_ptr<const Filter>& index_part, bool has_column_part,
  float radius, bool inclusive, score_t boost);

class ByVectorExact final : public FilterWithField<ByVectorExactOptions> {
 public:
  using FilterWithField::FilterWithField;

  QueryBuilder::ptr PrepareSegment(const SegmentView& segment,
                                   const PrepareContext& ctx) const final;

  PrepareCollector::ptr MakeCollectorImpl(const Scorer* scorer,
                                          StatsArena& stats,
                                          uint32_t threads) const final;
};

}  // namespace irs
