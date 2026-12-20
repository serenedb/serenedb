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

#include "iresearch/formats/ivf/knn.hpp"

#include <algorithm>
#include <limits>
#include <utility>

#include "iresearch/index/vector_kernels.hpp"
#include "iresearch/utils/blas.hpp"
#include "iresearch/utils/cpu_features.hpp"
#include "iresearch/utils/default_init_allocator.hpp"
#include "iresearch/utils/simd.hpp"

#pragma clang diagnostic push
#pragma clang diagnostic ignored "-Wpsabi"

namespace irs {
namespace {

constexpr size_t kBlasThreshold = 128000;
constexpr size_t kQueryBlock = 4096;
constexpr size_t kBaseBlock = 1024;

constexpr float kFar = std::numeric_limits<float>::max();
constexpr float kLow = std::numeric_limits<float>::lowest();

template<size_t W>
using F32 = simd::Vec<float, W>;
template<size_t W>
using I32 = simd::Vec<int32_t, W>;
template<size_t W>
using U32 = simd::Vec<uint32_t, W>;

template<size_t W>
IRS_FORCE_INLINE F32<W> Splat(float value) noexcept {
  return [value]<size_t... I>(std::index_sequence<I...>) {
    return F32<W>{((void)I, value)...};
  }(std::make_index_sequence<W>{});
}

template<size_t W>
IRS_FORCE_INLINE void TakeLowest(F32<W> value, U32<W> id, float& best,
                                 uint32_t& best_id) noexcept {
  if constexpr (W > 1) {
    const auto v = simd::Halves(value);
    const auto i = simd::Halves(id);
    const auto take = (v[1] < v[0]) | ((v[1] == v[0]) & (i[1] < i[0])) |
                      ((v[0] != v[0]) & (v[1] == v[1]));
    TakeLowest<W / 2>(take ? v[1] : v[0], take ? i[1] : i[0], best, best_id);
  } else if (best > value[0]) {
    best = value[0];
    best_id = id[0];
  } else if (best == value[0] && best_id > id[0]) {
    best_id = id[0];
  }
}

template<size_t W>
IRS_FORCE_INLINE void TakeLanes(F32<W> lane_min, U32<W> lane_id, float x_norm,
                                float& best, uint32_t& best_id) noexcept {
  auto candidate = lane_min + x_norm;
  candidate = candidate < 0.f ? F32<W>{} : candidate;
  TakeLowest<W>(candidate, lane_id, best, best_id);
}

template<bool L2, float (*Kernel)(const float*, const float*, size_t) noexcept>
void NearestSeqWith(const float* x, size_t nx, const float* y, size_t ny,
                    size_t d, float* dis, int64_t* ids) {
  for (size_t i = 0; i < nx; ++i) {
    const float* xi = x + i * d;
    float best = L2 ? kFar : kLow;
    int64_t best_id = -1;
    for (size_t j = 0; j < ny; ++j) {
      const float v = Kernel(xi, y + j * d, d);
      if (L2 ? best > v : best < v) {
        best = v;
        best_id = static_cast<int64_t>(j);
      }
    }
    dis[i] = best;
    ids[i] = best_id;
  }
}

template<bool L2>
void NearestSeq(const float* x, size_t nx, const float* y, size_t ny, size_t d,
                float* dis, int64_t* ids) {
#if defined(__x86_64__)
  if (HasAvx512()) {
    NearestSeqWith<L2, L2 ? &vector_kernels::L2Sqr512
                          : &vector_kernels::InnerProduct512>(x, nx, y, ny, d,
                                                              dis, ids);
    return;
  }
#endif
  NearestSeqWith<L2,
                 L2 ? &vector_kernels::L2Sqr : &vector_kernels::InnerProduct>(
    x, nx, y, ny, d, dis, ids);
}

template<bool L2, size_t W>
IRS_FORCE_INLINE void BestOfBlock(const float* block, size_t i0, size_t i1,
                                  size_t j0, size_t j1, float* dis,
                                  int64_t* ids) noexcept {
  const size_t width = j1 - j0;
  const auto better = [](float best, float v)
                        IRS_FORCE_INLINE { return L2 ? best > v : best < v; };
  for (size_t qi = i0; qi < i1; ++qi) {
    const float* row = block + width * (qi - i0);
    float best = dis[qi];
    int64_t best_id = ids[qi];
    size_t j = j0;
    if constexpr (W > 1) {
      auto lane_best = Splat<W>(best);
      auto lane_id = I32<W>{} + static_cast<int32_t>(best_id);
      for (; j + W <= j1; j += W) {
        const auto v = simd::Load<F32<W>>(row + (j - j0));
        const auto id = simd::Iota<I32<W>>() + static_cast<int32_t>(j);
        const auto take = L2 ? v < lane_best : v > lane_best;
        lane_best = take ? v : lane_best;
        lane_id = take ? id : lane_id;
      }
      for (size_t k = 0; k < W; ++k) {
        if (better(best, lane_best[k])) {
          best = lane_best[k];
          best_id = lane_id[k];
        }
      }
    }
    for (; j < j1; ++j) {
      if (better(best, row[j - j0])) {
        best = row[j - j0];
        best_id = static_cast<int64_t>(j);
      }
    }
    dis[qi] = best;
    ids[qi] = best_id;
  }
}

void ProductsBlock(const float* x, const float* y, size_t d, size_t nx,
                   size_t ny, float* out) noexcept {
  const float one = 1.f;
  const float zero = 0.f;
  const auto m = static_cast<int>(ny);
  const auto n = static_cast<int>(nx);
  const auto k = static_cast<int>(d);
  sgemm_("Transpose", "Not transpose", &m, &n, &k, &one, y, &k, x, &k, &zero,
         out, &m);
}

template<bool L2, size_t W>
IRS_FORCE_INLINE void NearestBlas(const float* x, size_t nx, const float* y,
                                  size_t ny, size_t d, float* dis,
                                  int64_t* ids) {
  ScratchVector<float> block(std::min(nx, kQueryBlock) *
                             std::min(ny, kBaseBlock));
  ScratchVector<float> x_norms;
  ScratchVector<float> y_norms;
  if constexpr (L2) {
    x_norms.resize(nx);
    y_norms.resize(ny);
    NormsL2Sqr(x, nx, d, x_norms.data());
    NormsL2Sqr(y, ny, d, y_norms.data());
  }
  for (size_t i0 = 0; i0 < nx; i0 += kQueryBlock) {
    const size_t i1 = std::min(i0 + kQueryBlock, nx);
    std::fill(dis + i0, dis + i1, L2 ? kFar : kLow);
    std::fill(ids + i0, ids + i1, int64_t{-1});
    for (size_t j0 = 0; j0 < ny; j0 += kBaseBlock) {
      const size_t j1 = std::min(j0 + kBaseBlock, ny);
      ProductsBlock(x + i0 * d, y + j0 * d, d, i1 - i0, j1 - j0, block.data());
      if constexpr (L2) {
        for (size_t i = i0; i < i1; i++) {
          float* line = block.data() + (i - i0) * (j1 - j0);
          for (size_t j = j0; j < j1; j++) {
            const float ip = *line;
            float v = x_norms[i] + y_norms[j] - 2 * ip;
            if (v < 0) {
              v = 0;
            }
            *line = v;
            line++;
          }
        }
      }
      BestOfBlock<L2, W>(block.data(), i0, i1, j0, j1, dis, ids);
    }
  }
}

template<size_t W>
IRS_FORCE_INLINE void NearestL2Blocked(const float* x, size_t nx,
                                       const float* y, size_t ny, size_t d,
                                       float* dis, int64_t* ids) {
  ScratchVector<float> block(std::min(nx, kQueryBlock) *
                             std::min(ny, kBaseBlock));
  ScratchVector<float> x_norms(nx);
  ScratchVector<float> y_norms(ny);
  NormsL2Sqr(x, nx, d, x_norms.data());
  NormsL2Sqr(y, ny, d, y_norms.data());
  const auto minus2 = F32<W>{} - 2.f;
  for (size_t i0 = 0; i0 < nx; i0 += kQueryBlock) {
    const size_t i1 = std::min(i0 + kQueryBlock, nx);
    std::fill(dis + i0, dis + i1, kFar);
    std::fill(ids + i0, ids + i1, int64_t{-1});
    for (size_t j0 = 0; j0 < ny; j0 += kBaseBlock) {
      const size_t j1 = std::min(j0 + kBaseBlock, ny);
      ProductsBlock(x + i0 * d, y + j0 * d, d, i1 - i0, j1 - j0, block.data());
      const size_t count = j1 - j0;
      const float* norms = y_norms.data() + j0;
      for (size_t i = i0; i < i1; ++i) {
        const float* line = block.data() + (i - i0) * count;
        const float x_norm = x_norms[i];
        auto lane_min = Splat<W>(dis[i] - x_norm);
        auto lane_id = U32<W>{};
        auto id = simd::Iota<U32<W>>();
        size_t j = 0;
        for (; j < count / (2 * W) * (2 * W); j += 2 * W) {
          for (size_t half = 0; half < 2; ++half) {
            const auto v = __builtin_elementwise_fma(
              simd::Load<F32<W>>(line + j + half * W), minus2,
              simd::Load<F32<W>>(norms + j + half * W));
            const auto keep = lane_min <= v;
            lane_min = keep ? lane_min : v;
            lane_id = keep ? lane_id : id;
            id += static_cast<uint32_t>(W);
          }
        }
        float best = dis[i];
        auto best_id = static_cast<uint32_t>(ids[i]);
        TakeLanes<W>(lane_min, lane_id + static_cast<uint32_t>(j0), x_norm,
                     best, best_id);
        for (; j < count; ++j) {
          const float ip = line[j];
          float v = x_norm + norms[j] - 2 * ip;
          if (v < 0) {
            v = 0;
          }
          if (best > v) {
            best = v;
            best_id = static_cast<uint32_t>(j + j0);
          }
        }
        if (dis[i] > best) {
          dis[i] = best;
          ids[i] = best_id;
        }
      }
    }
  }
}

template<bool kPairHadd>
IRS_FORCE_INLINE float SmallNormL2Sqr(const float* x, size_t d) noexcept {
  if constexpr (kPairHadd) {
    if (d == 4) {
      const float p0 = x[0] * x[0];
      const float p1 = x[1] * x[1];
      const float p2 = x[2] * x[2];
      const float p3 = x[3] * x[3];
      return (p0 + p1) + (p2 + p3);
    }
  }
  float out = x[0] * x[0];
  for (size_t i = 1; i < d; i++) {
    out += x[i] * x[i];
  }
  return out;
}

IRS_FORCE_INLINE float SmallDot(const float* x, const float* y,
                                size_t d) noexcept {
  float out = x[0] * y[0];
  for (size_t i = 1; i < d; i++) {
    out += x[i] * y[i];
  }
  return out;
}

template<size_t W, size_t kDim, size_t kNx, size_t kRows, bool kPairHadd,
         bool kKeepLe>
IRS_FORCE_INLINE void FusedQueries(const float* x, size_t i, const float* y,
                                   const float* yt, const float* y_norms,
                                   size_t ny, float* dis,
                                   int64_t* ids) noexcept {
  constexpr size_t kStep = W * kRows;
  constexpr size_t kDimUnroll = kDim <= 8 ? kDim : 1;
  const size_t main = ny / kStep * kStep;
  float scaled[kNx][kDim];
  float x_norm[kNx];
  F32<W> lane_min[kNx];
  U32<W> lane_id[kNx];
#pragma clang loop unroll(full)
  for (size_t q = 0; q < kNx; ++q) {
    const float* xq = x + (i + q) * kDim;
    for (size_t dd = 0; dd < kDim; dd++) {
      scaled[q][dd] = -2 * xq[dd];
    }
    x_norm[q] = SmallNormL2Sqr<kPairHadd>(xq, kDim);
    lane_min[q] = Splat<W>(dis[i + q] - x_norm[q]);
    lane_id[q] = U32<W>{};
  }
  auto id = simd::Iota<U32<W>>();
  size_t j = 0;
  for (; j < main; j += kStep) {
    F32<W> dp[kNx][kRows];
#pragma clang loop unroll(full)
    for (size_t r = 0; r < kRows; r++) {
      const auto yv = simd::Load<F32<W>>(yt + j + r * W);
#pragma clang loop unroll(full)
      for (size_t q = 0; q < kNx; ++q) {
        dp[q][r] = Splat<W>(scaled[q][0]) * yv;
      }
    }
#pragma clang loop unroll_count(kDimUnroll)
    for (size_t dd = 1; dd < kDim; dd++) {
#pragma clang loop unroll(full)
      for (size_t r = 0; r < kRows; r++) {
        const auto yv = simd::Load<F32<W>>(yt + j + r * W + ny * dd);
#pragma clang loop unroll(full)
        for (size_t q = 0; q < kNx; ++q) {
          dp[q][r] =
            __builtin_elementwise_fma(Splat<W>(scaled[q][dd]), yv, dp[q][r]);
        }
      }
    }
#pragma clang loop unroll(full)
    for (size_t r = 0; r < kRows; r++) {
      const auto norms = simd::Load<F32<W>>(y_norms + j + r * W);
#pragma clang loop unroll(full)
      for (size_t q = 0; q < kNx; ++q) {
        dp[q][r] = dp[q][r] + norms;
      }
    }
#pragma clang loop unroll(full)
    for (size_t r = 0; r < kRows; r++) {
#pragma clang loop unroll(full)
      for (size_t q = 0; q < kNx; ++q) {
        const auto take = dp[q][r] < lane_min[q];
        if constexpr (kKeepLe) {
          const auto keep = lane_min[q] <= dp[q][r];
          lane_min[q] = take ? dp[q][r] : lane_min[q];
          lane_id[q] = keep ? lane_id[q] : id;
        } else {
          lane_min[q] = take ? dp[q][r] : lane_min[q];
          lane_id[q] = take ? id : lane_id[q];
        }
      }
      id += static_cast<uint32_t>(W);
    }
  }
  for (size_t q = 0; q < kNx; ++q) {
    const float* xq = x + (i + q) * kDim;
    float best = dis[i + q];
    auto best_id = static_cast<uint32_t>(ids[i + q]);
    TakeLanes<W>(lane_min[q], lane_id[q], x_norm[q], best, best_id);
    for (size_t jj = j; jj < ny; jj++) {
      const float dp = SmallDot(xq, y + jj * kDim, kDim);
      float v = x_norm[q] + y_norms[jj] - 2 * dp;
      if (v < 0) {
        v = 0;
      }
      if (best > v) {
        best = v;
        best_id = static_cast<uint32_t>(jj);
      }
    }
    if (dis[i + q] > best) {
      dis[i + q] = best;
      ids[i + q] = best_id;
    }
  }
}

template<size_t W, size_t kDim, size_t kNx, size_t kRows, bool kPairHadd,
         bool kKeepLe>
IRS_FORCE_INLINE void NearestL2Fused(const float* x, size_t nx, const float* y,
                                     size_t ny, float* dis, int64_t* ids) {
  ScratchVector<float> y_norms(ny);
  for (size_t i = 0; i < ny; i++) {
    y_norms[i] = SmallNormL2Sqr<kPairHadd>(y + i * kDim, kDim);
  }
  std::fill(dis, dis + nx, kFar);
  std::fill(ids, ids + nx, int64_t{-1});
  ScratchVector<float> yt(kDim * ny);
  for (size_t j = 0; j < kDim; j++) {
    for (size_t i = 0; i < ny; i++) {
      yt[j * ny + i] = y[j + i * kDim];
    }
  }
  const size_t grouped = nx / kNx * kNx;
  size_t i = 0;
  for (; i < grouped; i += kNx) {
    FusedQueries<W, kDim, kNx, kRows, kPairHadd, kKeepLe>(
      x, i, y, yt.data(), y_norms.data(), ny, dis, ids);
  }
  for (; i < nx; ++i) {
    FusedQueries<W, kDim, 1, kRows, kPairHadd, kKeepLe>(
      x, i, y, yt.data(), y_norms.data(), ny, dis, ids);
  }
}

template<size_t kDim>
void NearestL2FusedBase(const float* x, size_t nx, const float* y, size_t ny,
                        float* dis, int64_t* ids) {
#if defined(__x86_64__)
  constexpr size_t kNx = kDim <= 3 || kDim >= 13 ? 6 : 8;
  NearestL2Fused<8, kDim, kNx, 1, false, true>(x, nx, y, ny, dis, ids);
#else
  constexpr size_t kNx = kDim == 1 ? 4 : (kDim <= 4 ? 2 : 1);
  constexpr size_t kRows = kDim <= 3 ? 2 : 1;
  NearestL2Fused<8, kDim, kNx, kRows, false, false>(x, nx, y, ny, dis, ids);
#endif
}

#if defined(__x86_64__)
inline constexpr size_t kFusedMaxDim = 16;
#else
inline constexpr size_t kFusedMaxDim = 8;
#endif

template<size_t... I>
bool NearestL2FusedBaseOf(std::index_sequence<I...>, const float* x, size_t nx,
                          const float* y, size_t ny, size_t d, float* dis,
                          int64_t* ids) {
  return (
    (d == I + 1 && (NearestL2FusedBase<I + 1>(x, nx, y, ny, dis, ids), true)) ||
    ...);
}

#if defined(__x86_64__)
template<size_t kDim>
IRS_TARGET_AVX512 void NearestL2Fused512(const float* x, size_t nx,
                                         const float* y, size_t ny, float* dis,
                                         int64_t* ids) {
  NearestL2Fused<16, kDim, 8, 1, true, false>(x, nx, y, ny, dis, ids);
}

template<size_t... I>
bool NearestL2Fused512Of(std::index_sequence<I...>, const float* x, size_t nx,
                         const float* y, size_t ny, size_t d, float* dis,
                         int64_t* ids) {
  return (
    (d == I + 1 && (NearestL2Fused512<I + 1>(x, nx, y, ny, dis, ids), true)) ||
    ...);
}

IRS_TARGET_AVX512 void NearestL2Blocked512(const float* x, size_t nx,
                                           const float* y, size_t ny, size_t d,
                                           float* dis, int64_t* ids) {
  NearestL2Blocked<16>(x, nx, y, ny, d, dis, ids);
}

IRS_TARGET_AVX512 void NearestIPBlas512(const float* x, size_t nx,
                                        const float* y, size_t ny, size_t d,
                                        float* dis, int64_t* ids) {
  NearestBlas<false, 16>(x, nx, y, ny, d, dis, ids);
}
#endif

}  // namespace

void NearestL2(const float* x, size_t nx, const float* y, size_t ny, size_t d,
               float* dis, int64_t* ids) {
  if (ny == 0 || nx * d < kBlasThreshold) {
    NearestSeq<true>(x, nx, y, ny, d, dis, ids);
    return;
  }
#if defined(__x86_64__)
  if (HasAvx512()) {
    if (!NearestL2Fused512Of(std::make_index_sequence<32>{}, x, nx, y, ny, d,
                             dis, ids)) {
      NearestL2Blocked512(x, nx, y, ny, d, dis, ids);
    }
    return;
  }
#endif
  if (NearestL2FusedBaseOf(std::make_index_sequence<kFusedMaxDim>{}, x, nx, y,
                           ny, d, dis, ids)) {
    return;
  }
#if defined(__x86_64__)
  NearestL2Blocked<8>(x, nx, y, ny, d, dis, ids);
#else
  NearestBlas<true, 1>(x, nx, y, ny, d, dis, ids);
#endif
}

void NearestIP(const float* x, size_t nx, const float* y, size_t ny, size_t d,
               float* dis, int64_t* ids) {
  if (ny == 0 || nx * d < kBlasThreshold) {
    NearestSeq<false>(x, nx, y, ny, d, dis, ids);
    return;
  }
#if defined(__x86_64__)
  if (HasAvx512()) {
    NearestIPBlas512(x, nx, y, ny, d, dis, ids);
    return;
  }
  NearestBlas<false, 8>(x, nx, y, ny, d, dis, ids);
#else
  NearestBlas<false, 1>(x, nx, y, ny, d, dis, ids);
#endif
}

}  // namespace irs

#pragma clang diagnostic pop
