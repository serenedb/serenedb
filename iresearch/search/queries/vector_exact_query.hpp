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

#include <absl/algorithm/container.h>

#include <optional>
#include <span>

#include "iresearch/formats/column/column_reader.hpp"
#include "iresearch/index/column_info.hpp"
#include "iresearch/index/segment_view.hpp"
#include "iresearch/search/detail/vector_filter_options.hpp"
#include "iresearch/search/queries/query_builder_impl.hpp"
#include "iresearch/utils/query_memory.hpp"

namespace irs {

class ExactVectorQuery : public QueryBuilderImpl<ExactVectorQuery> {
 public:
  ExactVectorQuery(QueryMemory& memory, const SegmentView& segment,
                   const ColumnReader& column, const SegmentColumns& columns,
                   std::span<const float> query, VectorMetric metric,
                   score_t boost, VectorPrefilter prefilter,
                   AnnExactCodes codes = {},
                   std::optional<score_t> threshold = {},
                   bool inclusive = false)
    : QueryBuilderImpl{segment, static_cast<uint32_t>(segment.Docs()),
                       QueryKind::Ann},
      _column{&column},
      _columns{&columns},
      _prefilter{std::move(prefilter)},
      _codes{std::move(codes)},
      _query{memory.Allocate<float>(query.size()), query.size()},
      _metric{metric},
      _boost{boost},
      _threshold{threshold},
      _inclusive{inclusive} {
    absl::c_copy(query, _query.begin());
  }

  const ColumnReader& Column() const noexcept { return *_column; }
  const SegmentColumns& Columns() const noexcept { return *_columns; }
  std::span<const float> Query() const noexcept { return _query; }
  VectorMetric Metric() const noexcept { return _metric; }
  const QueryBuilder* Inner() const noexcept { return _prefilter.inner.get(); }
  const QueryBuilder* IndexPart() const noexcept {
    return _prefilter.index_part.get();
  }
  bool HasColumnPart() const noexcept { return _prefilter.has_column_part; }
  const AnnExactCodes& Codes() const noexcept { return _codes; }

  ann::Root::ptr PlanAnn(const ann::Context& ctx) const final;
  std::optional<score_t> Threshold() const noexcept { return _threshold; }
  bool Inclusive() const noexcept { return _inclusive; }

  void Visit(PreparedStateVisitor&, score_t) const final {}

  score_t Boost() const noexcept final { return _boost; }

 private:
  const ColumnReader* _column;
  const SegmentColumns* _columns;
  VectorPrefilter _prefilter;
  AnnExactCodes _codes;
  std::span<float> _query;
  VectorMetric _metric;
  score_t _boost;
  std::optional<score_t> _threshold;
  bool _inclusive;
};

extern template class QueryBuilderImpl<ExactVectorQuery>;

}  // namespace irs
