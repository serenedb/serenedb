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

#include <cstdint>
#include <iresearch/storage/external_file_cache/input_file_reader.hpp>
#include <memory>
#include <vector>

#include "iresearch/formats/hnsw/hnsw_bases.hpp"
#include "iresearch/formats/hnsw/hnsw_graph.hpp"
#include "iresearch/formats/index/index_meta.hpp"
#include "iresearch/formats/ivf/quantizer.hpp"
#include "iresearch/search/detail/vector_filter_options.hpp"
#include "iresearch/utils/huge_page_allocator.hpp"
#include "iresearch/utils/lazy.hpp"
#include "iresearch/utils/parallel_for.hpp"

namespace irs {

struct HnswData {
  explicit HnswData(TrackedAllocator<> alloc)
    : graph{alloc},
      vectors{alloc},
      norms{alloc},
      tails{alloc},
      codes{alloc},
      centroid{alloc} {}

  HnswGraph graph;
  TrackedHugePageVector<float> vectors;
  HnswBases::Basis rotation;
  HnswBases::ByteBasis byte_rotation;
  TrackedHugePageVector<float> norms;
  TrackedHugePageVector<float> tails;
  TrackedHugePageVector<byte_type> codes;
  TrackedVector<float> centroid;
  std::shared_ptr<const QuantizerStats> stats;
};

struct HnswSearchLimits {
  uint32_t ef = 0;
  score_t threshold = kHnswNoThreshold;
  size_t max_results = 0;
  bool inclusive = false;
};

class HnswIndex final {
 public:
  HnswIndex(HnswMeta meta, field_id field, HnswBases& bases,
            const duckdb::InputFile& file, TrackedAllocator<> alloc) noexcept
    : _meta{std::move(meta)},
      _field{field},
      _bases{bases},
      _file{file},
      _budget{alloc} {}

  QueryBuilder::ptr PrepareKnn(const SegmentView& segment,
                               const PrepareContext& ctx,
                               const VectorFilterOptions& opts, uint32_t effort,
                               AnnQueryCache* cache) const;

  QueryBuilder::ptr PrepareRange(const SegmentView& segment,
                                 const PrepareContext& ctx,
                                 const VectorFilterOptions& opts, float radius,
                                 bool inclusive, uint32_t effort,
                                 AnnQueryCache* cache) const;

  AnnExactCodes PrepareExact(const PrepareContext& ctx,
                             std::span<const float> query,
                             VectorMetric metric) const;

  const HnswData& Load(Parallel parallel) const;

  const HnswHeader& Header() const noexcept { return _meta.header; }

 private:
  QueryBuilder::ptr PrepareSearch(const SegmentView& segment,
                                  const PrepareContext& ctx,
                                  const VectorFilterOptions& opts,
                                  HnswSearchLimits limits,
                                  AnnQueryCache* cache) const;
  HnswData Decode(duckdb::InputFileReader& in, Parallel parallel) const;

  HnswMeta _meta;
  field_id _field;
  HnswBases& _bases;
  const duckdb::InputFile& _file;
  mutable LocalBudget _budget;
  Lazy<HnswData> _data;
};

}  // namespace irs
