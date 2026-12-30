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

struct AssignScratch {
  std::vector<float> y_trail;
  std::vector<float> y_pdx;
  std::vector<float> x_norms;
  std::vector<float> y_norms;
  std::vector<float> partial_ip;
};

class PrunedAssignment {
 public:
  explicit PrunedAssignment(int d);

  void Assign(const float* x, int n, const float* y, int k, float* tau,
              int32_t* assignments);

  void Adapt();

 private:
  AssignScratch _scratch;
  std::vector<float> _ad_coeff;
  int64_t _total = 0;
  int64_t _pruned = 0;
  int _d;
  int _d_prime;
};

std::vector<float> TrainLloyd(const float* x, size_t n, size_t d, size_t k,
                              const KMeansParams& params);

std::vector<float> TrainSuperKMeans(const float* x, size_t n, size_t d,
                                    size_t k, const KMeansParams& params,
                                    const float* rotation);

}  // namespace irs
