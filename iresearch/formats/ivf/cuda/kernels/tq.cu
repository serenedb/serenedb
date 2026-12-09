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

#include "iresearch/formats/ivf/cuda/kernels/tq.hpp"

#include <algorithm>
#include <bit>
#include <cmath>
#include <cstddef>
#include <cstring>
#include <functional>
#include <limits>

#include "iresearch/formats/ivf/cuda/kernels/block_reduce.hpp"

namespace irs::cuda {
namespace {

constexpr uint32_t kNibbleBits = 4;

__device__ void Fwht(float* v, uint32_t len) {
  for (uint32_t h = 1; h < len; h <<= 1) {
    for (uint32_t p = threadIdx.x; p < len / 2; p += kEncodeThreads) {
      const uint32_t j = p / h * (h << 1) + p % h;
      const float x = v[j];
      const float y = v[j + h];
      v[j] = x + y;
      v[j + h] = x - y;
    }
    __syncthreads();
  }
}

__device__ void WhtChunks(float* v, uint32_t rd) {
  for (uint32_t off = 0; off < rd;) {
    const uint32_t n = std::bit_floor(rd - off);
    Fwht(v + off, n);
    const float scale = 1.f / std::sqrt(static_cast<float>(n));
    for (uint32_t i = off + threadIdx.x; i < off + n; i += kEncodeThreads) {
      v[i] *= scale;
    }
    __syncthreads();
    off += n;
  }
}

__global__ void EncodeTqKernel(TqParams params, TqTables tables,
                               const float* __restrict__ centroid,
                               const float* __restrict__ rows,
                               uint8_t* __restrict__ records) {
  extern __shared__ float rotated[];
  __shared__ ReduceShared shared;
  const uint32_t rd = params.rd;
  float* scratch = rotated + rd;
  const float* row = rows + size_t{blockIdx.x} * params.d;
  uint8_t* record = records + size_t{blockIdx.x} * params.record_size;

  for (uint32_t i = threadIdx.x; i < rd; i += kEncodeThreads) {
    rotated[i] = i < params.d ? row[i] * tables.signs[i] : 0.f;
  }
  __syncthreads();
  WhtChunks(rotated, rd);
  for (uint32_t round = 0; round < params.mix_rounds; ++round) {
    const uint32_t* perm = tables.perms + size_t{round} * rd;
    const float* signs = tables.signs + size_t{round + 1} * rd;
    for (uint32_t k = threadIdx.x; k < rd; k += kEncodeThreads) {
      scratch[k] = rotated[perm[k]] * signs[k];
    }
    __syncthreads();
    WhtChunks(scratch, rd);
    for (uint32_t k = threadIdx.x; k < rd; k += kEncodeThreads) {
      rotated[k] = scratch[k];
    }
    __syncthreads();
  }

  double sums[2] = {};
  for (uint32_t j = threadIdx.x; j < rd; j += kEncodeThreads) {
    const float r = rotated[j] - centroid[j];
    rotated[j] = r;
    sums[0] += centroid[j] * r;
    sums[1] += static_cast<double>(r) * r;
  }
  BlockReduce(sums, shared, std::plus<>{});
  constexpr float kEpsilon = std::numeric_limits<float>::epsilon();
  const float sqrt_rd = std::sqrt(static_cast<float>(rd));
  const float norm =
    std::max(static_cast<float>(std::sqrt(sums[1])), kEpsilon);
  const float scale = sqrt_rd / norm;
  for (uint32_t j = threadIdx.x; j < rd; j += kEncodeThreads) {
    rotated[j] *= scale;
  }
  __syncthreads();

  double acc[3] = {};
  for (uint32_t byte = threadIdx.x; byte < params.code1_bytes;
       byte += kEncodeThreads) {
    uint32_t packed = 0;
    for (uint32_t mi = 2 * byte; mi < std::min(2 * byte + 2, params.m1);
         ++mi) {
      const bool hi = mi < params.m_hi;
      const uint32_t bits = hi ? params.bits_hi : params.bits_lo;
      const uint32_t k = 1U << bits;
      const uint32_t dims = kNibbleBits / bits;
      const uint32_t base =
        hi ? mi * dims : rd / 2 + (mi - params.m_hi) * dims;
      const float* cent = hi ? tables.hi : tables.lo;
      const float* bound = cent + k;
      uint32_t nib = 0;
      for (uint32_t t = 0; t < dims; ++t) {
        const uint32_t j = base + t;
        const float x = rotated[j];
        const auto idx = static_cast<uint32_t>(
          std::upper_bound(bound, bound + k - 1, x) - bound);
        nib |= idx << (t * bits);
        const float cr = cent[idx];
        acc[0] += static_cast<double>(cr) * cr;
        acc[1] += static_cast<double>(cr) * x;
        acc[2] += static_cast<double>(cr) * centroid[j];
      }
      packed |= nib << (mi % 2 * kNibbleBits);
    }
    record[byte] = static_cast<uint8_t>(packed);
  }
  BlockReduce(acc, shared, std::plus<>{});
  if (threadIdx.x == 0) {
    const float inv_sqrt_rd = 1.f / sqrt_rd;
    const auto cn = static_cast<float>(std::sqrt(acc[0]));
    float scaled = norm;
    if (acc[1] > kEpsilon) {
      scaled = norm * static_cast<float>(rd) / static_cast<float>(acc[1]);
    } else if (cn > kEpsilon) {
      scaled = norm * sqrt_rd / cn;
    }
    const float estimate = scaled * static_cast<float>(acc[2]) * inv_sqrt_rd;
    const float terms[2] = {
      scaled,
      params.l2 ? norm * norm + 2.f * estimate
                : static_cast<float>(sums[0]) - estimate,
    };
    std::memcpy(record + params.code1_bytes, terms, sizeof(terms));
  }
}

}  // namespace

void EncodeTq(const TqParams& params, const TqTables& tables,
              const float* centroid, const float* rows, uint32_t count,
              uint8_t* records, cudaStream_t stream) {
  const size_t shared = 2 * size_t{params.rd} * sizeof(float);
  EncodeTqKernel<<<count, kEncodeThreads, shared, stream>>>(
    params, tables, centroid, rows, records);
}

}  // namespace irs::cuda
