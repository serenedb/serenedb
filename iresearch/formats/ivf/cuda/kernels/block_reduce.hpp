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

#include <cstdint>

namespace irs::cuda {

inline constexpr int32_t kWarpSize = 32;
inline constexpr uint32_t kEncodeThreads = 256;
inline constexpr uint32_t kEncodeWarps = kEncodeThreads / kWarpSize;
inline constexpr uint32_t kReduceValues = 5;

using ReduceShared = double[kEncodeWarps][kReduceValues];

template<uint32_t N, typename Op>
__device__ void BlockReduce(double (&values)[N], ReduceShared& shared, Op op) {
  static_assert(N <= kReduceValues);
  const uint32_t warp = threadIdx.x / kWarpSize;
  const uint32_t lane = threadIdx.x % kWarpSize;
  for (auto& value : values) {
    for (int32_t offset = kWarpSize / 2; offset > 0; offset /= 2) {
      value = op(value, __shfl_down_sync(0xFFFFFFFFU, value, offset));
    }
  }
  if (lane == 0) {
    for (uint32_t k = 0; k < N; ++k) {
      shared[warp][k] = values[k];
    }
  }
  __syncthreads();
  for (uint32_t k = 0; k < N; ++k) {
    values[k] = shared[0][k];
    for (uint32_t w = 1; w < kEncodeWarps; ++w) {
      values[k] = op(values[k], shared[w][k]);
    }
  }
  __syncthreads();
}

}  // namespace irs::cuda
