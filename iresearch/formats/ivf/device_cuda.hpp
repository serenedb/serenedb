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

#include "iresearch/formats/ivf/device.hpp"

namespace irs {

class CudaIvfDevice final : public IvfDevice {
 public:
  explicit CudaIvfDevice(uint32_t d);
  ~CudaIvfDevice() final;

  static bool Available();

  std::vector<float> TrainKMeans(const float* rows, size_t n, size_t d, size_t k,
                                 const KMeansParams& params) final;

  void AssignNearest(VectorMetric metric, std::span<const float> centroids,
                     size_t d, std::span<const float> rows,
                     std::vector<uint32_t>& out) final;

  void Encode(QuantizerWriter& qw, duckdb::WriteStream& out, const float* rows,
              size_t n) final;

 private:
  class Search;
  class Rotation;

  Search& GetSearch();

  uint32_t _d;
  std::unique_ptr<Search> _search;
  std::unique_ptr<Rotation> _rotation;
};

}  // namespace irs
