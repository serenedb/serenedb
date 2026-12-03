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
#include <span>

#include "iresearch/formats/hnsw/hnsw_bases.hpp"
#include "iresearch/formats/hnsw/hnsw_reader.hpp"
#include "iresearch/index/column_info.hpp"
#include "iresearch/index/iterators.hpp"
#include "iresearch/index/segment_view.hpp"
#include "iresearch/search/detail/table_filter.hpp"
#include "iresearch/search/queries/query_builder_impl.hpp"
#include "iresearch/utils/query_memory.hpp"
#include "iresearch/utils/tracked.hpp"

namespace irs {

class HnswQuery : public QueryBuilderImpl<HnswQuery> {
 public:
  HnswQuery(QueryMemory& memory, const SegmentView& segment,
            std::shared_ptr<const HnswData> data,
            const VectorFilterOptions& opts, uint32_t record_size,
            HnswSearchLimits limits, score_t boost, QueryBuilder::ptr inner,
            QueryBuilder::ptr index_part, AnnQueryCache* cache);

  std::span<ScoreDoc> RunSearch(PlanMemory& memory,
                                detail::TableFilter* table = nullptr,
                                detail::TableFilter* columns = nullptr,
                                std::span<score_t>* spreads = nullptr) const;

  ann::Root::ptr PlanAnn(const ann::Context& ctx) const final;

  const QueryBuilder* Inner() const noexcept { return _inner; }

  void Visit(PreparedStateVisitor&, score_t) const final {}

  score_t Boost() const noexcept final { return _boost; }

 private:
  template<typename Dist>
  void RunRadius(PlanMemory& memory, Dist& dist, detail::TableFilter* table,
                 HnswSearchScratch& scratch) const;

  template<typename Dist>
  void RunFiltered(PlanMemory& memory, Dist& dist, detail::TableFilter* table,
                   detail::TableFilter* columns,
                   HnswSearchScratch& scratch) const;

  bool ScansByColumn() const;

  void ScanColumn(PlanMemory& memory, HnswSearchScratch& scratch) const;

  std::span<score_t> Widen(MemoryArena& arena, QuantizerReader& reader,
                           HnswSearchScratch& scratch) const;

  std::shared_ptr<const HnswData> _data;
  LocalBudget _budget;
  std::shared_ptr<const PanoramaQuery> _panorama;
  std::shared_ptr<const QuantizerCodebook> _codebook;
  QueryBuilder::ptr _inner;
  QueryBuilder::ptr _index_part;
  uint64_t _index_part_postings;
  const ColumnReader* _exact;
  std::span<float> _query;
  VectorMetric _metric;
  uint32_t _d;
  uint32_t _record_size;
  uint32_t _ef;
  uint32_t _top_k;
  float _rescore_width;
  score_t _threshold;
  size_t _max_results;
  score_t _boost;
  HnswFilterMode _filter_mode;
  HnswColumnFilter _column_filter;
  bool _has_column_part;
  bool _inclusive;
};

extern template class QueryBuilderImpl<HnswQuery>;

}  // namespace irs
