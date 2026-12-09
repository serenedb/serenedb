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

#include <cstddef>
#include <cstdint>
#include <duckdb/common/serializer/write_stream.hpp>
#include <memory>
#include <span>
#include <vector>

#include "iresearch/formats/ivf/quantizer.hpp"
#include "iresearch/index/column_info.hpp"

namespace irs {

enum class ClusteringAlgo : uint8_t {
  Auto,
  Lloyd,
  FlatSuperKMeans,
};

class IvfVectorCache {
 public:
  virtual ~IvfVectorCache() = default;

  virtual void Append(const float* rows, size_t n) = 0;

  virtual void EncodePayload(QuantizerWriter& qw, duckdb::WriteStream& out,
                             std::span<const uint32_t> cache_rows) = 0;

  virtual void FinishPayload(QuantizerWriter& qw, duckdb::WriteStream& out) = 0;
};

class IvfBuildBackend {
 public:
  virtual ~IvfBuildBackend() = default;

  virtual ClusteringAlgo Clustering() const = 0;

  virtual void TrainKMeans(faiss::Clustering& clustering, size_t n,
                           const float* rows) = 0;

  virtual void FindNearestCentroids(VectorMetric metric,
                                    std::span<const float> centroids, size_t d,
                                    std::span<const float> rows,
                                    std::vector<uint32_t>& out) = 0;

  virtual void EncodePayload(QuantizerWriter& qw, duckdb::WriteStream& out,
                             const float* rows, size_t n) = 0;

  virtual std::unique_ptr<IvfVectorCache> MakeVectorCache(size_t rows) = 0;

  virtual void RegisterTransferBuffer(std::span<float> buffer) = 0;

  virtual void UnregisterTransferBuffer(std::span<float> buffer) noexcept = 0;
};

std::unique_ptr<IvfBuildBackend> MakeIvfBuildBackend(const AnnInfo& info,
                                                     uint32_t d);

}  // namespace irs
