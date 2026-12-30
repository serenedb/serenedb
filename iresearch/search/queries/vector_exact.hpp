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

#include <optional>
#include <span>

#include "iresearch/formats/ann_entries.hpp"
#include "iresearch/formats/column/reader.hpp"
#include "iresearch/index/column_info.hpp"
#include "iresearch/index/segment/view.hpp"
#include "iresearch/search/filters/vector_options.hpp"
#include "iresearch/search/queries/builder_impl.hpp"
#include "iresearch/utils/memory/tracked.hpp"

namespace irs {

class ExactVectorQuery : public QueryBuilderImpl<ExactVectorQuery> {
 public:
  ExactVectorQuery(const SegmentView& segment, const ColumnReader& column,
                   const SegmentReader& columns, TrackedVector<float> query,
                   VectorMetric metric, score_t boost,
                   VectorPrefilter&& prefilter, AnnExactCodes codes = {},
                   std::optional<score_t> threshold = {},
                   bool inclusive = false, const AnnEntries* entries = nullptr)
    : QueryBuilderImpl{segment, static_cast<uint32_t>(segment.Docs()),
                       QueryKind::Ann},
      _column{&column},
      _columns{&columns},
      _prefilter{std::move(prefilter)},
      _codes{std::move(codes)},
      _query{std::move(query)},
      _metric{metric},
      _inclusive{inclusive},
      _boost{boost},
      _threshold{threshold},
      _entries{entries} {}

  const AnnEntries* Entries() const noexcept { return _entries; }

  const ColumnReader& Column() const noexcept { return *_column; }
  const SegmentReader& Columns() const noexcept { return *_columns; }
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
  const SegmentReader* _columns;
  VectorPrefilter _prefilter;
  AnnExactCodes _codes;
  TrackedVector<float> _query;
  VectorMetric _metric;
  bool _inclusive;
  score_t _boost;
  std::optional<score_t> _threshold;
  const AnnEntries* _entries;
};

extern template class QueryBuilderImpl<ExactVectorQuery>;

}  // namespace irs
