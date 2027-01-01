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

namespace irs {

struct KMeansParams {
  uint32_t niter = 25;
  uint32_t nredo = 1;
  int32_t seed = 1234;
  uint32_t max_points_per_centroid = 256;
  bool spherical = false;
  bool inner_product = false;
};

class KMeansAssigner {
 public:
  virtual ~KMeansAssigner() = default;

  virtual void Load(const float* x, size_t n) = 0;

  virtual void Assign(const float* centroids, size_t k, float* dis,
                      int64_t* ids) = 0;
};

std::vector<float> TrainLloyd(const float* x, size_t n, size_t d, size_t k,
                              const KMeansParams& params,
                              KMeansAssigner* assigner = nullptr);

std::vector<float> TrainSuperKMeans(const float* x, size_t n, size_t d,
                                    size_t k, const KMeansParams& params,
                                    const float* rotation);

}  // namespace irs
