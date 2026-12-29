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

#include "iresearch/formats/ivf/cuda/kernels/select_best.hpp"

#include <cstddef>

namespace irs::cuda {
namespace {

constexpr uint32_t kWarpSize = 32;
constexpr uint32_t kRowsPerBlock = 8;
constexpr uint32_t kFullMask = 0xFFFFFFFFU;

__global__ void SelectBestKernel(const float* __restrict__ scores,
                                 uint32_t rows, uint32_t cols, uint32_t first,
                                 float* __restrict__ best,
                                 uint32_t* __restrict__ best_id) {
  const uint32_t lane = threadIdx.x % kWarpSize;
  const uint32_t row = blockIdx.x * kRowsPerBlock + threadIdx.x / kWarpSize;
  if (row >= rows) {
    return;
  }
  const float* row_scores = scores + size_t{row} * cols;
  float value = -__builtin_huge_valf();
  uint32_t id = 0;
  for (uint32_t c = lane; c < cols; c += kWarpSize) {
    const float score = row_scores[c];
    if (score > value) {
      value = score;
      id = c;
    }
  }
  for (uint32_t offset = kWarpSize / 2; offset > 0; offset /= 2) {
    const float other = __shfl_down_sync(kFullMask, value, offset);
    const uint32_t other_id = __shfl_down_sync(kFullMask, id, offset);
    if (other > value || (other == value && other_id < id)) {
      value = other;
      id = other_id;
    }
  }
  if (lane == 0 && (first == 0 || value > best[row])) {
    best[row] = value;
    best_id[row] = first + id;
  }
}

}  // namespace

////////////////////////////////////////////////////////////////////////////////

void SelectBest(const float* scores, uint32_t rows, uint32_t cols,
                uint32_t first, float* best, uint32_t* best_id,
                cudaStream_t stream) {
  const uint32_t blocks = (rows + kRowsPerBlock - 1) / kRowsPerBlock;
  SelectBestKernel<<<blocks, kRowsPerBlock * kWarpSize, 0, stream>>>(
    scores, rows, cols, first, best, best_id);
}

}  // namespace irs::cuda
