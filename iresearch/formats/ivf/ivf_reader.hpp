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

#include <absl/base/internal/endian.h>

#include <cstdint>
#include <iresearch/common/types/vector.hpp>
#include <iresearch/common/types/vector_cache.hpp>
#include <memory>
#include <span>
#include <utility>
#include <vector>

#include "iresearch/formats/column/column_reader.hpp"
#include "iresearch/formats/ivf/centroids.hpp"
#include "iresearch/formats/ivf/quantizer.hpp"
#include "iresearch/index/column_info.hpp"
#include "iresearch/search/ann/batch.hpp"
#include "iresearch/search/ann/collector.hpp"
#include "iresearch/search/detail/vector_filter_options.hpp"
#include "iresearch/types.hpp"
#include "iresearch/utils/bytes_utils.hpp"

namespace irs {

class ReadContext;
class SegmentReader;

inline constexpr size_t kCentroidTermWidth = 4;

inline void EncodeCentroidTerm(uint32_t id, byte_type* out) noexcept {
  absl::big_endian::Store32(out, id);
}

using VectorDistanceFn = float (*)(const byte_type*, const byte_type*, size_t);

VectorDistanceFn ResolveScoringDistance(VectorMetric metric);

uint32_t IvfAutoNprobe(uint64_t rows, uint32_t posting_size, uint32_t top_k,
                       uint64_t leaves = 0) noexcept;

uint32_t IvfSearchBeam(uint32_t nprobe, uint32_t min_fanout,
                       uint32_t max_fanout) noexcept;

bool VectorMetricIsAngular(VectorMetric metric) noexcept;

score_t RadiusThreshold(VectorMetric metric, float radius) noexcept;

class IvfVectorReader {
 public:
  IvfVectorReader(const ColumnReader& vector_column, ReadContext& ctx);

  uint32_t Dimension() const noexcept { return _d; }

  const float* ReadDocBatch(doc_id_t first, size_t count);

 private:
  void Seek(uint64_t row);

  uint32_t _d;
  const ColumnReader* _reader;
  ReadContext* _ctx;
  ColumnReader::ScanState _scan;
  duckdb::VectorCache _cache;
  size_t _cap = 0;
};

QueryBuilder::ptr PrepareIvfKnn(const CentroidsTree& tree,
                                const SegmentView& segment,
                                const PrepareContext& ctx,
                                const VectorFilterOptions& opts,
                                uint32_t effort);

QueryBuilder::ptr PrepareIvfRange(const CentroidsTree& tree,
                                  const SegmentView& segment,
                                  const PrepareContext& ctx,
                                  const VectorFilterOptions& opts, float radius,
                                  bool inclusive);

void IvfSearchBatch(const CentroidsTree& tree, const SegmentView& segment,
                    const PrepareContext& ctx, const VectorFilterOptions& opts,
                    const ann::QueryBatch& batch, uint32_t effort,
                    std::span<ann::Collector> collectors);

}  // namespace irs
