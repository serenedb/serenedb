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

#include "iresearch/formats/ivf/quantizers/pq_codebook.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <cmath>
#include <cstring>

#include "iresearch/formats/ivf/kmeans.hpp"
#include "iresearch/utils/bits/simd.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/distance/vector_kernels.hpp"
#include "iresearch/utils/math/blas.hpp"
#include "iresearch/utils/memory/default_init_allocator.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "iresearch/utils/system/cpu_features.hpp"

namespace irs::quantizers {
namespace {

constexpr size_t kCodesBlock = size_t{256} * 1024;

constexpr bool Transposed(uint32_t dsub) noexcept {
  return dsub == 2 || dsub == 4 || dsub == 8;
}

template<size_t W, bool kLaterOnTie, uint32_t kDsub>
IRS_FORCE_INLINE uint32_t NearestTransposed(const float* ct, const float* x,
                                            uint32_t ksub) noexcept {
  using F = simd::Vec<float, W>;
  using U = simd::Vec<uint32_t, W>;
  SDB_ASSERT(ksub % W == 0);
  F lane_min = F{} + HUGE_VALF;
  U lane_id{};
  U id = simd::Iota<U>();
  for (uint32_t r = 0; r < ksub; r += W) {
    F t = x[0] - simd::Load<F>(ct + r);
    F dist = t * t;
#pragma clang loop unroll(full)
    for (uint32_t k = 1; k < kDsub; ++k) {
      t = x[k] - simd::Load<F>(ct + size_t{k} * ksub + r);
      dist = __builtin_elementwise_fma(t, t, dist);
    }
    if constexpr (kLaterOnTie) {
      const auto keep = lane_min < dist;
      lane_min = dist < lane_min ? dist : lane_min;
      lane_id = keep ? lane_id : id;
    } else {
      const auto take = dist < lane_min;
      lane_min = take ? dist : lane_min;
      lane_id = take ? id : lane_id;
    }
    id += static_cast<uint32_t>(W);
  }
  float best = HUGE_VALF;
  uint32_t best_id = 0;
  for (size_t l = 0; l < W; ++l) {
    if (best > lane_min[l]) {
      best = lane_min[l];
      best_id = lane_id[l];
    }
  }
  return best_id;
}

template<size_t W, bool kLaterOnTie>
IRS_FORCE_INLINE uint32_t NearestRow(const PqCodebook& pq, uint32_t sub,
                                     const float* x, float* dist) noexcept {
  const size_t stride = size_t{pq.ksub} * pq.dsub;
  if (Transposed(pq.dsub)) {
    const float* ct = pq.transposed.data() + sub * stride;
    switch (pq.dsub) {
      case 2:
        return NearestTransposed<W, kLaterOnTie, 2>(ct, x, pq.ksub);
      case 4:
        return NearestTransposed<W, kLaterOnTie, 4>(ct, x, pq.ksub);
      default:
        return NearestTransposed<W, kLaterOnTie, 8>(ct, x, pq.ksub);
    }
  }
  const float* cents = pq.centroids.data() + sub * stride;
  for (uint32_t r = 0; r < pq.ksub; ++r) {
    dist[r] = L2Sqr(x, cents + size_t{r} * pq.dsub, pq.dsub);
  }
  uint32_t nearest = 0;
  float min = HUGE_VALF;
  for (uint32_t r = 0; r < pq.ksub; ++r) {
    if (dist[r] < min) {
      min = dist[r];
      nearest = r;
    }
  }
  return nearest;
}

void PutCode(const PqCodebook& pq, uint8_t* code, uint32_t sub,
             uint32_t value) noexcept {
  if (pq.nbits == 8) {
    code[sub] = static_cast<uint8_t>(value);
  } else if ((sub & 1) == 0) {
    code[sub / 2] = static_cast<uint8_t>(value);
  } else {
    code[sub / 2] = static_cast<uint8_t>(code[sub / 2] | (value << 4));
  }
}

template<size_t W, bool kLaterOnTie>
IRS_FORCE_INLINE void SmallCodes(const PqCodebook& pq, const float* x,
                                 uint8_t* codes, size_t n) {
  ScratchVector<float> dist(pq.ksub);
  for (size_t i = 0; i < n; ++i) {
    const float* xi = x + i * pq.d;
    uint8_t* code = codes + i * pq.code_size;
    for (uint32_t sub = 0; sub < pq.m; ++sub) {
      PutCode(pq, code, sub,
              NearestRow<W, kLaterOnTie>(pq, sub, xi + size_t{sub} * pq.dsub,
                                         dist.data()));
    }
  }
}

#if defined(__x86_64__)
IRS_TARGET_AVX512 void SmallCodes512(const PqCodebook& pq, const float* x,
                                     uint8_t* codes, size_t n) {
  SmallCodes<16, false>(pq, x, codes, n);
}
#endif

void PairwiseL2(int d, int nq, const float* xq, int nb, const float* xb,
                float* dis, int ldq, int ldb, int ldd) {
  float* b_norms = dis;
  for (int i = 0; i < nb; i++) {
    b_norms[i] = NormL2Sqr(xb + static_cast<size_t>(i) * ldb, d);
  }
  for (int i = 1; i < nq; i++) {
    const float q_norm = NormL2Sqr(xq + static_cast<size_t>(i) * ldq, d);
    for (int j = 0; j < nb; j++) {
      dis[static_cast<size_t>(i) * ldd + j] = q_norm + b_norms[j];
    }
  }
  const float q_norm = NormL2Sqr(xq, d);
  for (int j = 0; j < nb; j++) {
    dis[j] += q_norm;
  }
  const float one = 1.0f;
  const float minus_2 = -2.0f;
  sgemm_("Transposed", "Not transposed", &nb, &nq, &d, &minus_2, xb, &ldb, xq,
         &ldq, &one, dis, &ldd);
}

}  // namespace

PqCodebook::PqCodebook(uint32_t d, uint32_t m, uint32_t nbits)
  : d{d},
    m{m},
    nbits{nbits},
    dsub{d / m},
    ksub{1U << nbits},
    code_size{(nbits * m + 7) / 8} {
  SDB_ASSERT(d % m == 0);
  SDB_ASSERT(nbits == 4 || nbits == 8);
  centroids.resize(size_t{d} * ksub);
}

void TransposePqCentroids(PqCodebook& pq) {
  pq.transposed.clear();
  if (!Transposed(pq.dsub)) {
    return;
  }
  pq.transposed.resize(pq.centroids.size());
  const size_t stride = size_t{pq.ksub} * pq.dsub;
  for (uint32_t sub = 0; sub < pq.m; ++sub) {
    const float* src = pq.centroids.data() + sub * stride;
    float* dst = pq.transposed.data() + sub * stride;
    for (uint32_t r = 0; r < pq.ksub; ++r) {
      for (uint32_t k = 0; k < pq.dsub; ++k) {
        dst[size_t{k} * pq.ksub + r] = src[size_t{r} * pq.dsub + k];
      }
    }
  }
}

void TrainPq(PqCodebook& pq, const float* x, size_t n, uint32_t niter) {
  TrackedVector<float> slice(n * pq.dsub);
  const size_t stride = size_t{pq.ksub} * pq.dsub;
  const KMeansParams params{.niter = niter};
  for (uint32_t sub = 0; sub < pq.m; ++sub) {
    for (size_t j = 0; j < n; ++j) {
      std::memcpy(slice.data() + j * pq.dsub,
                  x + j * pq.d + size_t{sub} * pq.dsub,
                  pq.dsub * sizeof(float));
    }
    const auto trained = TrainLloyd(slice.data(), n, pq.dsub, pq.ksub, params);
    absl::c_copy(trained, pq.centroids.begin() + sub * stride);
  }
  TransposePqCentroids(pq);
}

void ComputePqCodes(const PqCodebook& pq, const float* x, uint8_t* codes,
                    size_t n) {
  if (n > kCodesBlock) {
    for (size_t i0 = 0; i0 < n; i0 += kCodesBlock) {
      const size_t i1 = std::min(i0 + kCodesBlock, n);
      ComputePqCodes(pq, x + pq.d * i0, codes + pq.code_size * i0, i1 - i0);
    }
    return;
  }
  if (pq.dsub < 16) {
#if defined(__x86_64__)
    if (HasAvx512()) {
      SmallCodes512(pq, x, codes, n);
      return;
    }
#endif
    SmallCodes<8, true>(pq, x, codes, n);
    return;
  }
  const size_t row = size_t{pq.ksub} * pq.m;
  ScratchVector<float> tables(n * row);
  for (uint32_t sub = 0; sub < pq.m; ++sub) {
    PairwiseL2(static_cast<int>(pq.dsub), static_cast<int>(n),
               x + size_t{pq.dsub} * sub, static_cast<int>(pq.ksub),
               pq.centroids.data() + size_t{sub} * pq.dsub * pq.ksub,
               tables.data() + size_t{pq.ksub} * sub, static_cast<int>(pq.d),
               static_cast<int>(pq.dsub), static_cast<int>(row));
  }
  for (size_t i = 0; i < n; ++i) {
    const float* tab = tables.data() + i * row;
    uint8_t* code = codes + i * pq.code_size;
    for (uint32_t sub = 0; sub < pq.m; ++sub) {
      float min = 1e20f;
      uint32_t nearest = 0;
      for (uint32_t j = 0; j < pq.ksub; ++j) {
        const float v = *tab++;
        if (v < min) {
          min = v;
          nearest = j;
        }
      }
      PutCode(pq, code, sub, nearest);
    }
  }
}

void DecodePq(const PqCodebook& pq, const uint8_t* code, float* x) {
  for (uint32_t sub = 0; sub < pq.m; ++sub) {
    const uint32_t c =
      pq.nbits == 8 ? code[sub] : (code[sub / 2] >> ((sub & 1) * 4)) & 15;
    std::memcpy(x + size_t{sub} * pq.dsub,
                pq.centroids.data() + (size_t{sub} * pq.ksub + c) * pq.dsub,
                sizeof(float) * pq.dsub);
  }
}

void PqInnerProducts(const PqCodebook& pq, const float* x, float* table) {
  const size_t stride = size_t{pq.ksub} * pq.dsub;
  for (uint32_t sub = 0; sub < pq.m; ++sub) {
    const float* xs = x + size_t{sub} * pq.dsub;
    float* out = table + size_t{sub} * pq.ksub;
    const float* cents = pq.centroids.data() + sub * stride;
    if (pq.dsub == 1) {
      for (uint32_t r = 0; r < pq.ksub; ++r) {
        out[r] = xs[0] * cents[r];
      }
      continue;
    }
    if (Transposed(pq.dsub)) {
      const float* ct = pq.transposed.data() + sub * stride;
      for (uint32_t r = 0; r < pq.ksub; ++r) {
        out[r] = xs[0] * ct[r];
      }
      for (uint32_t k = 1; k < pq.dsub; ++k) {
        const float* row = ct + size_t{k} * pq.ksub;
        for (uint32_t r = 0; r < pq.ksub; ++r) {
          out[r] = std::fma(xs[k], row[r], out[r]);
        }
      }
      continue;
    }
    if (pq.dsub == 12) {
      for (uint32_t r = 0; r < pq.ksub; ++r) {
        const float* y = cents + size_t{r} * 12;
        float lane[4];
        for (size_t l = 0; l < 4; ++l) {
          const float p0 = xs[l] * y[l];
          const float p1 = xs[4 + l] * y[4 + l];
          const float p2 = xs[8 + l] * y[8 + l];
          const float s = p0 + p1;
          lane[l] = s + p2;
        }
        const float s02 = lane[0] + lane[2];
        const float s13 = lane[1] + lane[3];
        out[r] = s02 + s13;
      }
      continue;
    }
    for (uint32_t r = 0; r < pq.ksub; ++r) {
      out[r] = InnerProduct(xs, cents + size_t{r} * pq.dsub, pq.dsub);
    }
  }
}

}  // namespace irs::quantizers
