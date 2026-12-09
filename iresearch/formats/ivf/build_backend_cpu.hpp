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

#include "iresearch/formats/ivf/build_backend.hpp"

namespace irs {

class CpuIvfBuildBackend final : public IvfBuildBackend {
 public:
  ClusteringAlgo Clustering() const final { return ClusteringAlgo::Auto; }

  void TrainKMeans(faiss::Clustering& clustering, size_t n,
                   const float* rows) final;

  void FindNearestCentroids(VectorMetric metric,
                            std::span<const float> centroids, size_t d,
                            std::span<const float> rows,
                            std::vector<uint32_t>& out) final;

  void EncodePayload(QuantizerWriter& qw, duckdb::WriteStream& out,
                     const float* rows, size_t n) final {
    qw.Encode(out, rows, n);
  }

  std::unique_ptr<IvfVectorCache> MakeVectorCache(size_t /*rows*/) final {
    return nullptr;
  }

  void RegisterTransferBuffer(std::span<float> /*buffer*/) final {}

  void UnregisterTransferBuffer(std::span<float> /*buffer*/) noexcept final {}
};

}  // namespace irs
