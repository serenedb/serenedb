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

#include <absl/functional/function_ref.h>

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <iresearch/common/vector/array_vector.hpp>
#include <span>
#include <vector>

#include "iresearch/formats/column/column_reader.hpp"
#include "iresearch/index/column_info.hpp"

namespace irs {

class ReadContext;

void NormalizeRows(float* data, size_t n, uint32_t d);

std::span<const float> TrainableRows(std::span<const float> rows, size_t d,
                                     std::vector<float>& kept);

enum class ClusteringAlgo : uint8_t {
  Auto,
  Lloyd,
  FlatSuperKMeans,
  EMeans,
  SuperEMeans,
};

void MatrixQr(int m, int n, float* a);

std::vector<float> MakeRotation(uint32_t d, uint32_t seed);

std::vector<float> TrainPcaRotation(const float* data, size_t n, uint32_t d);

void ApplyRotation(const float* rotation, size_t d, size_t n, const float* in,
                   float* out);

void ApplyRotationTransposed(const float* rotation, size_t d, size_t n,
                             const float* in, float* out);

void RotateVector(const float* rotation, const float* in, float* out,
                  uint32_t d);

std::vector<float> TrainCentroids(VectorMetric metric, const float* data,
                                  size_t n, uint32_t k, uint32_t d,
                                  uint32_t seed, uint32_t niter = 0,
                                  uint32_t nredo = 1,
                                  ClusteringAlgo algo = ClusteringAlgo::Auto,
                                  const float* rotation = nullptr);

struct TrainingRange {
  size_t first;
  size_t count;
};

using EMeansSink = absl::FunctionRef<void(std::span<const float>)>;
using EMeansReader =
  absl::FunctionRef<void(std::span<const TrainingRange>, EMeansSink)>;

std::vector<float> TrainStreamingEMeans(VectorMetric metric, size_t rows,
                                        size_t rows_per_epoch, uint32_t k,
                                        uint32_t d, uint32_t seed,
                                        uint32_t epochs,
                                        std::span<float> window,
                                        EMeansReader read);

void AssignNearestGrouped(VectorMetric metric, std::span<const float> centroids,
                          size_t d, std::span<float> data,
                          std::span<size_t> ids, std::span<size_t> perm = {});

// Streams the vector column row-batch by row-batch. `vector_column` is the
// parent ARRAY(FLOAT,d) reader; each batch is materialized through the modern
// reader API (Scan resets its own scratch, so no cross-batch segment
// accumulation) and the sink receives the batch's flat float child plus the
// per-row validity mask.
template<typename Sink>
void StreamRowBatches(const ColumnReader& vector_column,
                      std::span<const TrainingRange> ranges, ReadContext& ctx,
                      Sink&& sink) {
  ColumnReader::VectorScratch scratch{vector_column.Type()};
  auto scan = vector_column.InitScan(ctx);
  size_t cursor = 0;
  for (const auto [first, count] : ranges) {
    SDB_ASSERT(first >= cursor);
    if (first > cursor) {
      vector_column.Skip(scan, first - cursor);
    }
    cursor = first;
    while (cursor < first + count) {
      const auto n = static_cast<duckdb::idx_t>(
        std::min<size_t>(STANDARD_VECTOR_SIZE, first + count - cursor));
      auto& out = scratch.Reset();
      vector_column.Scan(scan, out, n);
      sink(cursor, n,
           duckdb::FlatVector::GetData<float>(
             duckdb::ArrayVector::GetChildMutable(out)),
           duckdb::FlatVector::Validity(out));
      cursor += n;
    }
  }
}

void GatherRowBatches(const ColumnReader& vector_column,
                      std::span<const doc_id_t> docs, ReadContext& ctx,
                      absl::FunctionRef<void(size_t, size_t, float*)> sink);

}  // namespace irs
