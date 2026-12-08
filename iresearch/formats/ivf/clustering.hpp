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

#include <faiss/Index.h>
#include <faiss/impl/MemoryAllocator.h>

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <duckdb/common/vector/array_vector.hpp>
#include <span>

#include "iresearch/formats/column/column_reader.hpp"
#include "iresearch/index/column_info.hpp"
#include "iresearch/utils/tracked.hpp"

namespace irs {

class ReadContext;

void NormalizeRows(float* data, size_t n, uint32_t d);

std::span<const float> TrainableRows(std::span<const float> rows, size_t d,
                                     TrackedVector<float>& kept);

void KeepTrainableRows(TrackedVector<float>& rows, size_t d);

enum class ClusteringAlgo {
  Auto,
  Lloyd,
  FlatSuperKMeans,
};

TrackedVector<float> MakeRotation(TrackedAllocator<> alloc, uint32_t d,
                                  uint32_t seed);

bool UsesSuperKMeans(VectorMetric metric, size_t n, uint32_t k, uint32_t d,
                     ClusteringAlgo algo = ClusteringAlgo::Auto);

TrackedVector<float> TrainPcaRotation(TrackedAllocator<> alloc,
                                      TrackedAllocator<> out, const float* data,
                                      size_t n, uint32_t d);

inline TrackedVector<float> TrainPcaRotation(TrackedAllocator<> alloc,
                                             const float* data, size_t n,
                                             uint32_t d) {
  return TrainPcaRotation(alloc, alloc, data, n, d);
}

void RotateVector(const float* rotation, const float* in, float* out,
                  uint32_t d);

void ApplyRotation(std::span<const float> rotation, uint32_t d, const float* in,
                   size_t n, float* out);

faiss::MemoryAllocator ClusteringMemory(TrackedAllocator<> alloc) noexcept;

class TrackedFlatIndex final : public faiss::Index {
 public:
  TrackedFlatIndex(TrackedAllocator<> alloc, size_t d,
                   faiss::MetricType metric);

  void add(faiss::idx_t n, const float* x) final;

  void search(faiss::idx_t n, const float* x, faiss::idx_t k, float* distances,
              faiss::idx_t* labels,
              const faiss::SearchParameters* params) const final;

  void reset() final;

 private:
  TrackedVector<float> _vectors;
};

using TrainedCentroids = faiss::detail::AllocatedVector<float>;

size_t TrainCentroidsInto(TrackedAllocator<> alloc, VectorMetric metric,
                          const float* data, size_t n, uint32_t k, uint32_t d,
                          uint32_t seed, uint32_t niter, uint32_t nredo,
                          ClusteringAlgo algo, const float* rotation,
                          std::span<float> out);

TrainedCentroids TrainCentroids(TrackedAllocator<> alloc, VectorMetric metric,
                                const float* data, size_t n, uint32_t k,
                                uint32_t d, uint32_t seed, uint32_t niter = 8,
                                uint32_t nredo = 1,
                                ClusteringAlgo algo = ClusteringAlgo::Auto,
                                const float* rotation = nullptr);

void AssignNearestGrouped(TrackedAllocator<> alloc, VectorMetric metric,
                          std::span<const float> centroids, size_t d,
                          std::span<float> data, std::span<size_t> ids,
                          std::span<size_t> perm = {},
                          std::span<std::span<const float>> gathered = {});

// Streams the vector column row-batch by row-batch. `vector_column` is the
// parent ARRAY(FLOAT,d) reader; each batch is materialized through the modern
// reader API (Scan resets its own scratch, so no cross-batch segment
// accumulation) and the sink receives the batch's flat float child plus the
// per-row validity mask.
template<typename Sink>
void StreamRowBatches(const ColumnReader& vector_column, uint64_t rows,
                      ReadContext& ctx, Sink&& sink) {
  ColumnReader::VectorScratch scratch{vector_column.Type()};
  auto scan = vector_column.InitScan(ctx);
  for (uint64_t first = 0; first < rows; first += STANDARD_VECTOR_SIZE) {
    const auto n = static_cast<duckdb::idx_t>(
      std::min<uint64_t>(STANDARD_VECTOR_SIZE, rows - first));
    auto& out = scratch.Reset();
    vector_column.Scan(scan, out, n);
    sink(first, n,
         duckdb::FlatVector::GetData<float>(
           duckdb::ArrayVector::GetChildMutable(out)),
         duckdb::FlatVector::Validity(out));
  }
}

}  // namespace irs
