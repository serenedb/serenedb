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

#include "iresearch/formats/ivf/cuda/kernels/osq.hpp"

#include <algorithm>
#include <cmath>
#include <cstddef>
#include <cstring>
#include <functional>
#include <limits>

#include "iresearch/formats/ivf/cuda/kernels/block_reduce.hpp"

namespace irs::cuda {
namespace {

__global__ void EncodeOsqKernel(OsqParams params,
                                const float* __restrict__ centroid,
                                const float* __restrict__ rows,
                                uint8_t* __restrict__ records) {
  __shared__ ReduceShared shared;
  const uint32_t d = params.d;
  const float* row = rows + size_t{blockIdx.x} * d;
  uint8_t* record = records + size_t{blockIdx.x} * params.record_size;
  const auto residual = [&](uint32_t i) {
    return static_cast<double>(row[i] - centroid[i]);
  };
  const auto min = [](double a, double b) { return std::min(a, b); };

  double stats[3] = {};
  double range[2] = {std::numeric_limits<double>::max(),
                     std::numeric_limits<double>::max()};
  for (uint32_t i = threadIdx.x; i < d; i += kEncodeThreads) {
    const double x = residual(i);
    stats[0] += x;
    stats[1] += x * x;
    stats[2] += static_cast<double>(row[i]) * centroid[i];
    range[0] = min(range[0], x);
    range[1] = min(range[1], -x);
  }
  BlockReduce(stats, shared, std::plus<>{});
  BlockReduce(range, shared, min);
  const double mean = stats[0] / d;
  const double norm2 = stats[1];
  double spread[1] = {};
  for (uint32_t i = threadIdx.x; i < d; i += kEncodeThreads) {
    const double t = residual(i) - mean;
    spread[0] += t * t;
  }
  BlockReduce(spread, shared, std::plus<>{});
  const double sd = std::sqrt(spread[0] / d);
  const double points = static_cast<double>(1U << params.bits);
  double a = std::clamp(mean - params.grid * sd, range[0], -range[1]);
  double b = std::clamp(mean + params.grid * sd, range[0], -range[1]);

  const auto loss_of = [&](double from, double to) {
    const double step = (to - from) / (points - 1.0);
    const double inv = 1.0 / step;
    double sums[2] = {};
    for (uint32_t i = threadIdx.x; i < d; i += kEncodeThreads) {
      const double x = residual(i);
      const double xq =
        from + step * std::round((std::clamp(x, from, to) - from) * inv);
      sums[0] += x * (x - xq);
      sums[1] += (x - xq) * (x - xq);
    }
    BlockReduce(sums, shared, std::plus<>{});
    return (1.0 - params.lambda) * sums[0] * sums[0] / norm2 +
           params.lambda * sums[1];
  };
  if (b > a && norm2 > 0.0) {
    double loss = loss_of(a, b);
    const double scale = (1.0 - params.lambda) / norm2;
    for (uint32_t it = 0; it < params.iters; ++it) {
      const double inv = (points - 1.0) / (b - a);
      double sums[kReduceValues] = {};
      for (uint32_t i = threadIdx.x; i < d; i += kEncodeThreads) {
        const double x = residual(i);
        const double s =
          std::round((std::clamp(x, a, b) - a) * inv) / (points - 1.0);
        sums[0] += (1.0 - s) * (1.0 - s);
        sums[1] += (1.0 - s) * s;
        sums[2] += s * s;
        sums[3] += x * (1.0 - s);
        sums[4] += x * s;
      }
      BlockReduce(sums, shared, std::plus<>{});
      const double m0 = scale * sums[3] * sums[3] + params.lambda * sums[0];
      const double m1 = scale * sums[3] * sums[4] + params.lambda * sums[1];
      const double mb = scale * sums[4] * sums[4] + params.lambda * sums[2];
      const double det = m0 * mb - m1 * m1;
      if (det == 0.0) {
        break;
      }
      const double na = (mb * sums[3] - m1 * sums[4]) / det;
      const double nb = (m0 * sums[4] - m1 * sums[3]) / det;
      if (std::fabs(a - na) < 1e-8 && std::fabs(b - nb) < 1e-8) {
        break;
      }
      if (!(nb > na)) {
        break;
      }
      const double next = loss_of(na, nb);
      if (next > loss) {
        break;
      }
      a = na;
      b = nb;
      loss = next;
    }
  }

  const double step = b > a ? (b - a) / (points - 1.0) : 0.0;
  const double inv = step > 0.0 ? 1.0 / step : 0.0;
  const auto code = [&](uint32_t i) {
    return static_cast<uint32_t>(
      std::llround((std::clamp(residual(i), a, b) - a) * inv));
  };
  double total[1] = {};
  switch (params.packing) {
    case OsqPacking::Planes:
      for (uint32_t byte = threadIdx.x; byte < params.plane_bytes;
           byte += kEncodeThreads) {
        uint32_t planes[2] = {};
        for (uint32_t i = byte * 8; i < std::min(byte * 8 + 8, d); ++i) {
          const uint32_t k = code(i);
          total[0] += k;
          for (uint32_t p = 0; p < params.bits; ++p) {
            planes[p] |= ((k >> p) & 1U) << (i % 8);
          }
        }
        for (uint32_t p = 0; p < params.bits; ++p) {
          record[p * params.plane_bytes + byte] =
            static_cast<uint8_t>(planes[p]);
        }
      }
      break;
    case OsqPacking::Nibbles:
      for (uint32_t j = threadIdx.x; j < params.half; j += kEncodeThreads) {
        const uint32_t low = code(j);
        const uint32_t high = j + params.half < d ? code(j + params.half) : 0;
        record[j] = static_cast<uint8_t>(low | high << 4);
        total[0] += low + high;
      }
      break;
    case OsqPacking::Bytes:
      for (uint32_t i = threadIdx.x; i < d; i += kEncodeThreads) {
        const uint32_t k = code(i);
        record[i] = static_cast<uint8_t>(k);
        total[0] += k;
      }
      break;
  }
  BlockReduce(total, shared, std::plus<>{});
  if (threadIdx.x == 0) {
    const float terms[4] = {
      static_cast<float>(a),
      static_cast<float>(step),
      static_cast<float>(params.inner_product ? stats[2] : norm2),
      static_cast<float>(total[0]),
    };
    std::memcpy(record + params.code_bytes, terms, sizeof(terms));
  }
}

}  // namespace

void EncodeOsq(const OsqParams& params, const float* centroid,
               const float* rows, uint32_t count, uint8_t* records,
               cudaStream_t stream) {
  EncodeOsqKernel<<<count, kEncodeThreads, 0, stream>>>(params, centroid, rows,
                                                        records);
}

}  // namespace irs::cuda
