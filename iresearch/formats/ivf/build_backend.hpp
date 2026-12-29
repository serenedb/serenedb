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

#include <cstddef>
#include <cstdint>
#include <memory>
#include <span>
#include <stdexcept>
#include <vector>

#include "iresearch/formats/ivf/kmeans.hpp"
#include "iresearch/formats/ivf/quantizer.hpp"
#include "iresearch/index/column_info.hpp"
#include "iresearch/utils/serializer/write_stream.hpp"

namespace irs {

class IvfBackendException : public std::runtime_error {
 public:
  using std::runtime_error::runtime_error;
};

////////////////////////////////////////////////////////////////////////////////

class IvfBuildBackend {
 public:
  virtual ~IvfBuildBackend() = default;

  virtual std::vector<float> TrainKMeans(const float* rows, size_t n, size_t d,
                                         size_t k,
                                         const KMeansParams& params) = 0;

  virtual void FindNearestCentroids(VectorMetric metric,
                                    std::span<const float> centroids, size_t d,
                                    std::span<const float> rows,
                                    std::vector<uint32_t>& out) = 0;

  virtual void EncodePayload(QuantizerWriter& qw, duckdb::WriteStream& out,
                             const float* rows, size_t n) = 0;
};

////////////////////////////////////////////////////////////////////////////////

std::unique_ptr<IvfBuildBackend> MakeIvfBuildBackend(const AnnInfo& info,
                                                     uint32_t d);

void RunWithCpuFallback(std::unique_ptr<IvfBuildBackend>& backend,
                        absl::FunctionRef<void(IvfBuildBackend&)> work);

}  // namespace irs
