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

#include <faiss/Clustering.h>
#include <faiss/gpu/GpuIndexFlat.h>

#include <cstddef>
#include <cstdint>
#include <memory>
#include <vector>

#include "iresearch/formats/ivf/cuda/runtime.hpp"
#include "iresearch/index/column_info.hpp"

namespace irs::cuda {

class FlatSearch final : public faiss::gpu::GpuIndexFlat {
 public:
  explicit FlatSearch(uint32_t d);

  void Train(faiss::Clustering& clustering, size_t n, const float* rows);

  void Assign(VectorMetric metric, size_t k, const float* centroids, size_t n,
              const float* rows, std::vector<uint32_t>& out);

  void search(faiss::idx_t n, const float* x, faiss::idx_t k, float* distances,
              faiss::idx_t* labels,
              const faiss::SearchParameters* params) const final;

 private:
  FlatSearch(uint32_t d, std::shared_ptr<faiss::gpu::GpuResources> resources);

  const float* Vectors(faiss::idx_t n, const float* x) const;

  std::shared_ptr<faiss::gpu::GpuResources> _resources;
  std::vector<faiss::idx_t> _labels;
  std::vector<float> _distances;
  const float* _training = nullptr;
  faiss::idx_t _training_rows = 0;
  mutable float* _sample = nullptr;
  mutable bool _paged = false;
  mutable faiss::gpu::GpuMemoryReservation _small_sample;
  mutable DeviceRows _large_sample;
};

}  // namespace irs::cuda
