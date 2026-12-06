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

#include "iresearch/formats/ivf/cuda/kernels/panorama.hpp"

#include <cstddef>

namespace irs::cuda {
namespace {

constexpr uint32_t kWarpSize = 32;
constexpr uint32_t kWarps = 4;
constexpr uint32_t kRowsPerBlock = 32;

__global__ void PackPanoramaKernel(PanoramaShape shape, uint32_t d,
                                   const float* __restrict__ tail,
                                   uint32_t pending,
                                   const float* __restrict__ rows,
                                   uint32_t filled,
                                   float* __restrict__ payload) {
  __shared__ float values[kRowsPerBlock][kWarpSize];
  const uint32_t thread = threadIdx.x;
  const uint32_t warp = thread / kWarpSize;
  const uint32_t lane = thread % kWarpSize;
  const uint32_t block_row = blockIdx.x * kRowsPerBlock;
  const uint32_t batch_row = blockIdx.y * shape.batch_size;
  const size_t record = size_t{1} + shape.levels + d;
  float* const norms = payload + batch_row * record;
  float* const codes =
    norms + (size_t{1} + shape.levels) * shape.batch_size;
  const uint32_t norm_row = block_row + thread;
  const bool has_norm = thread < kRowsPerBlock && norm_row < shape.batch_size;
  float sum = 0.f;
  for (uint32_t level = shape.levels; level-- > 0;) {
    const uint32_t first = level * shape.level_width;
    const uint32_t rest = d - first;
    const uint32_t width = shape.level_width < rest ? shape.level_width : rest;
    float* const level_codes = codes + size_t{first} * shape.batch_size;
    if (lane < width) {
      for (uint32_t i = warp; i < kRowsPerBlock; i += kWarps) {
        const uint32_t row = block_row + i;
        if (row >= shape.batch_size) {
          break;
        }
        const uint32_t source = batch_row + row;
        float value = 0.f;
        if (source < filled) {
          const float* vector = source < pending
                                  ? tail + size_t{source} * d
                                  : rows + size_t{source - pending} * d;
          value = vector[first + lane];
        }
        level_codes[size_t{row} * width + lane] = value;
        values[i][lane] = value;
      }
    }
    __syncthreads();
    if (has_norm) {
      for (uint32_t i = 0; i < width; ++i) {
        const float value = values[thread][i];
        sum = __fmaf_rn(value, value, sum);
      }
      norms[size_t{level} * shape.batch_size + norm_row] = __fsqrt_rn(sum);
    }
    __syncthreads();
  }
  if (has_norm) {
    norms[size_t{shape.levels} * shape.batch_size + norm_row] = 0.f;
  }
}

}  // namespace

////////////////////////////////////////////////////////////////////////////////

void PackPanorama(PanoramaShape shape, uint32_t d, const float* tail,
                  uint32_t pending, const float* rows, uint32_t filled,
                  uint32_t packed, float* payload, cudaStream_t stream) {
  const dim3 blocks{(shape.batch_size + kRowsPerBlock - 1) / kRowsPerBlock,
                    packed / shape.batch_size};
  PackPanoramaKernel<<<blocks, kWarps * kWarpSize, 0, stream>>>(
    shape, d, tail, pending, rows, filled, payload);
}

}  // namespace irs::cuda
