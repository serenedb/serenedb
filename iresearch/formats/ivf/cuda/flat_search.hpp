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

#include <cstddef>
#include <cstdint>
#include <vector>

#include "iresearch/formats/ivf/cuda/runtime.hpp"
#include "iresearch/formats/ivf/kmeans.hpp"

namespace irs::cuda {

class FlatSearch final : public KMeansAssigner {
 public:
  explicit FlatSearch(uint32_t d);

  void Load(const float* x, size_t n) final;

  void Unload() noexcept;

  void Assign(const float* centroids, size_t k, float* dis, int64_t* ids) final;

  void AssignRows(size_t k, const float* centroids, size_t n, const float* rows,
                  std::vector<uint32_t>& out);

 private:
  void UploadCentroids(const float* centroids, size_t k);

  void Search(const float* host_rows, const float* device_rows, size_t n,
              size_t k);

  uint32_t _d;
  Context _context;
  const float* _rows = nullptr;
  size_t _n = 0;
  DeviceBuffer<float> _sample;
  GrowingBuffer<float> _centroids;
  GrowingBuffer<float> _scores;
  GrowingBuffer<float> _staging;
  GrowingBuffer<float> _best;
  GrowingBuffer<uint32_t> _best_id;
  std::vector<uint32_t> _ids;
};

}  // namespace irs::cuda
