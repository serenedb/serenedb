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

#include "iresearch/formats/ivf/build_backend.hpp"
#include "iresearch/formats/ivf/cuda/flat_search.hpp"
#include "iresearch/formats/ivf/cuda/rotation.hpp"

namespace irs {

class CudaIvfBuildBackend final : public IvfBuildBackend {
 public:
  explicit CudaIvfBuildBackend(uint32_t d) : _d{d} {}

  static bool Available();

  ClusteringAlgo Clustering() const final { return ClusteringAlgo::Lloyd; }

  void TrainKMeans(faiss::Clustering& clustering, size_t n,
                   const float* rows) final;

  void FindNearestCentroids(VectorMetric metric,
                            std::span<const float> centroids, size_t d,
                            std::span<const float> rows,
                            std::vector<uint32_t>& out) final;

  void EncodePayload(QuantizerWriter& qw, duckdb::WriteStream& out,
                     const float* rows, size_t n) final;

  std::unique_ptr<IvfVectorCache> MakeVectorCache(size_t rows) final;

  void RegisterTransferBuffer(std::span<float> buffer) final;

  void UnregisterTransferBuffer(std::span<float> buffer) noexcept final;

 private:
  cuda::FlatSearch& Search();

  uint32_t _d;
  std::unique_ptr<cuda::FlatSearch> _search;
  std::unique_ptr<cuda::HostRotation> _rotation;
  const float* _pinned = nullptr;
};

}  // namespace irs
