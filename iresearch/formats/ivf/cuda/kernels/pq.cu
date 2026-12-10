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

#include "iresearch/formats/ivf/cuda/kernels/pq.hpp"

#include <cmath>
#include <cstddef>
#include <cstring>
#include <functional>
#include <limits>

#include "iresearch/formats/ivf/cuda/kernels/block_reduce.hpp"

namespace irs::cuda {
namespace {

constexpr uint32_t kNibbleBits = 4;

__global__ void EncodePqKernel(PqParams params,
                               const float* __restrict__ codebook,
                               const float* __restrict__ centroid,
                               const float* __restrict__ rows,
                               uint8_t* __restrict__ records) {
  __shared__ ReduceShared shared;
  const uint32_t dsub = params.dsub;
  const float* row = rows + size_t{blockIdx.x} * params.d;
  uint8_t* record = records + size_t{blockIdx.x} * params.record_size;

  double norm[1] = {};
  const auto nearest = [&](uint32_t m) {
    const uint32_t base = m * dsub;
    const float* words = codebook + size_t{m} * params.ksub * dsub;
    uint32_t best = 0;
    float best_distance = std::numeric_limits<float>::infinity();
    for (uint32_t k = 0; k < params.ksub; ++k) {
      const float* word = words + size_t{k} * dsub;
      float distance = 0.f;
      for (uint32_t j = 0; j < dsub; ++j) {
        const float t = (row[base + j] - centroid[base + j]) - word[j];
        distance = std::fma(t, t, distance);
      }
      if (distance < best_distance) {
        best_distance = distance;
        best = k;
      }
    }
    if (params.l2) {
      const float* word = words + size_t{best} * dsub;
      for (uint32_t j = 0; j < dsub; ++j) {
        const float v = word[j] + centroid[base + j];
        norm[0] += static_cast<double>(v) * v;
      }
    }
    return best;
  };

  for (uint32_t byte = threadIdx.x; byte < params.code_size;
       byte += kEncodeThreads) {
    const uint32_t m = 2 * byte;
    uint32_t packed = nearest(m);
    if (m + 1 < params.m) {
      packed |= nearest(m + 1) << kNibbleBits;
    }
    record[byte] = static_cast<uint8_t>(packed);
  }
  if (params.l2) {
    BlockReduce(norm, shared, std::plus<>{});
    if (threadIdx.x == 0) {
      const auto value = static_cast<float>(norm[0]);
      std::memcpy(record + params.code_size, &value, sizeof(value));
    }
  }
}

}  // namespace

void EncodePq(const PqParams& params, const float* codebook,
              const float* centroid, const float* rows, uint32_t count,
              uint8_t* records, cudaStream_t stream) {
  EncodePqKernel<<<count, kEncodeThreads, 0, stream>>>(params, codebook,
                                                       centroid, rows, records);
}

}  // namespace irs::cuda
