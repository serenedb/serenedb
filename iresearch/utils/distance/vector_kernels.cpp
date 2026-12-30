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

#include "iresearch/utils/distance/vector_kernels.hpp"

#if defined(__x86_64__)
#include <immintrin.h>
#endif

#include <array>
#include <bit>
#include <cmath>
#include <cstring>

#include "iresearch/utils/compiler.hpp"

namespace irs {
namespace {

#if defined(__x86_64__)
using F32x16 = simd::Vec<float, 16>;

constexpr size_t kLanes512 = 16;
constexpr size_t kChunks512 = 4;
constexpr size_t kBlock512 = kChunks512 * kLanes512;

IRS_TARGET_AVX512 IRS_FORCE_INLINE F32x16 Load512(const float* p) noexcept {
  F32x16 lanes;
  std::memcpy(&lanes, p, sizeof(lanes));
  return lanes;
}

IRS_TARGET_AVX512 IRS_FORCE_INLINE float Total512(F32x16 v) noexcept {
  const auto eight =
    __builtin_shufflevector(v, v, 0, 1, 2, 3, 4, 5, 6, 7) +
    __builtin_shufflevector(v, v, 8, 9, 10, 11, 12, 13, 14, 15);
  const auto four = __builtin_shufflevector(eight, eight, 0, 1, 2, 3) +
                    __builtin_shufflevector(eight, eight, 4, 5, 6, 7);
  const auto two = __builtin_shufflevector(four, four, 0, 1) +
                   __builtin_shufflevector(four, four, 2, 3);
  return two[0] + two[1];
}

IRS_TARGET_AVX512 IRS_FORCE_INLINE vector_kernels::CosineTerms CosineTotals512(
  F32x16 dot, F32x16 norm_x, F32x16 norm_y) noexcept {
  const F32x16 halves =
    __builtin_shufflevector(dot, norm_x, 0, 1, 2, 3, 4, 5, 6, 7, 16, 17, 18, 19,
                            20, 21, 22, 23) +
    __builtin_shufflevector(dot, norm_x, 8, 9, 10, 11, 12, 13, 14, 15, 24, 25,
                            26, 27, 28, 29, 30, 31);
  const F32x16 quarters =
    __builtin_shufflevector(halves, norm_y, 0, 1, 2, 3, 8, 9, 10, 11, 16, 17,
                            18, 19, 20, 21, 22, 23) +
    __builtin_shufflevector(halves, norm_y, 4, 5, 6, 7, 12, 13, 14, 15, 24, 25,
                            26, 27, 28, 29, 30, 31);
  const F32x16 pairs =
    quarters + __builtin_shufflevector(quarters, quarters, 2, 3, 0, 1, 6, 7, 4,
                                       5, 10, 11, 8, 9, 14, 15, 12, 13);
  const F32x16 sums =
    pairs + __builtin_shufflevector(pairs, pairs, 1, 0, 3, 2, 5, 4, 7, 6, 9, 8,
                                    11, 10, 13, 12, 15, 14);
  return {.dot = sums[0], .norm_x = sums[4], .norm_y = sums[8] + sums[12]};
}
#endif

#pragma float_control(precise, off, push)

IRS_FORCE_INLINE simd::F32x4 InnerProduct4Of(const float* x,
                                             const float* const* y,
                                             size_t d) noexcept {
  const float* y0 = y[0];
  const float* y1 = y[1];
  const float* y2 = y[2];
  const float* y3 = y[3];
  float d0 = 0.f;
  float d1 = 0.f;
  float d2 = 0.f;
  float d3 = 0.f;
#pragma clang loop vectorize(enable) interleave(enable)
  for (size_t i = 0; i < d; ++i) {
    d0 += x[i] * y0[i];
    d1 += x[i] * y1[i];
    d2 += x[i] * y2[i];
    d3 += x[i] * y3[i];
  }
  return {d0, d1, d2, d3};
}

IRS_FORCE_INLINE simd::F32x4 L2Sqr4Of(const float* x, const float* const* y,
                                      size_t d) noexcept {
  const float* y0 = y[0];
  const float* y1 = y[1];
  const float* y2 = y[2];
  const float* y3 = y[3];
  float d0 = 0.f;
  float d1 = 0.f;
  float d2 = 0.f;
  float d3 = 0.f;
#pragma clang loop vectorize(enable) interleave(enable)
  for (size_t i = 0; i < d; ++i) {
    const float q0 = x[i] - y0[i];
    const float q1 = x[i] - y1[i];
    const float q2 = x[i] - y2[i];
    const float q3 = x[i] - y3[i];
    d0 += q0 * q0;
    d1 += q1 * q1;
    d2 += q2 * q2;
    d3 += q3 * q3;
  }
  return {d0, d1, d2, d3};
}

#if defined(__x86_64__)
template<size_t kSums, typename Terms, typename... Inputs>
IRS_TARGET_AVX512 IRS_FORCE_INLINE std::array<F32x16, kSums> Sums512(
  size_t d, Terms&& terms, Inputs... inputs) noexcept {
  using Sums = std::array<F32x16, kSums>;
  const auto add = [](Sums& to, const Sums& from)
                     IRS_TARGET_AVX512 IRS_FORCE_INLINE {
                       for (size_t s = 0; s < kSums; ++s) {
                         to[s] += from[s];
                       }
                     };
  Sums total{};
  size_t i = 0;
  if (d >= kBlock512) {
    std::array<Sums, kChunks512> acc;
    for (size_t c = 0; c < kChunks512; ++c) {
      acc[c] = terms(Load512(inputs + c * kLanes512)...);
    }
    for (i = kBlock512; i + kBlock512 <= d; i += kBlock512) {
      for (size_t c = 0; c < kChunks512; ++c) {
        add(acc[c], terms(Load512(inputs + i + c * kLanes512)...));
      }
    }
    for (size_t s = 0; s < kSums; ++s) {
      total[s] = (acc[0][s] + acc[1][s]) + (acc[2][s] + acc[3][s]);
    }
  }
  if (i + 2 * kLanes512 <= d) {
    Sums second = terms(Load512(inputs + i + kLanes512)...);
    add(total, terms(Load512(inputs + i)...));
    i += 2 * kLanes512;
    if (i + kLanes512 <= d) {
      add(second, terms(Load512(inputs + i)...));
      i += kLanes512;
    }
    add(total, second);
  } else if (i + kLanes512 <= d) {
    add(total, terms(Load512(inputs + i)...));
    i += kLanes512;
  }
  if (i < d) {
    using Lanes = float __attribute__((ext_vector_type(kLanes512)));
    const auto mask =
      std::bit_cast<simd::Bools<kLanes512>>(static_cast<uint16_t>(
        _bzhi_u32(~uint32_t{0}, static_cast<uint32_t>(d - i))));
    add(total, terms(__builtin_masked_load(mask, inputs + i, Lanes{})...));
  }
  return total;
}

#endif

#pragma float_control(pop)

}  // namespace
namespace vector_kernels {

IRS_NO_INLINE float InnerProduct(const float* x, const float* y,
                                 size_t d) noexcept {
  return InnerProductOf(x, y, d);
}

IRS_NO_INLINE float L2Sqr(const float* x, const float* y, size_t d) noexcept {
  return L2SqrOf(x, y, d);
}

IRS_NO_INLINE simd::F32x4 InnerProduct4(const float* x, const float* const* y,
                                        size_t d) noexcept {
  return InnerProduct4Of(x, y, d);
}

IRS_NO_INLINE simd::F32x4 L2Sqr4(const float* x, const float* const* y,
                                 size_t d) noexcept {
  return L2Sqr4Of(x, y, d);
}

#if defined(__x86_64__)
#pragma float_control(precise, off, push)

IRS_NO_INLINE IRS_TARGET_AVX512 float InnerProduct512(const float* x,
                                                      const float* y,
                                                      size_t d) noexcept {
  const auto [dot] = Sums512<1>(
    d,
    [](F32x16 xs, F32x16 ys)
      IRS_TARGET_AVX512 IRS_FORCE_INLINE { return std::array{xs * ys}; },
    x, y);
  return Total512(dot);
}

IRS_NO_INLINE IRS_TARGET_AVX512 float L2Sqr512(const float* x, const float* y,
                                               size_t d) noexcept {
  const auto [l2] = Sums512<1>(
    d,
    [](F32x16 xs, F32x16 ys) IRS_TARGET_AVX512 IRS_FORCE_INLINE {
      const auto diff = xs - ys;
      return std::array{diff * diff};
    },
    x, y);
  return Total512(l2);
}

IRS_NO_INLINE IRS_TARGET_AVX512 float NormL2Sqr512(const float* x,
                                                   size_t d) noexcept {
  const auto [norm] = Sums512<1>(
    d,
    [](F32x16 xs)
      IRS_TARGET_AVX512 IRS_FORCE_INLINE { return std::array{xs * xs}; },
    x);
  return Total512(norm);
}

IRS_NO_INLINE IRS_TARGET_AVX512 float L1Distance512(const float* x,
                                                    const float* y,
                                                    size_t d) noexcept {
  const auto [l1] = Sums512<1>(
    d,
    [](F32x16 xs, F32x16 ys) IRS_TARGET_AVX512 IRS_FORCE_INLINE {
      return std::array{__builtin_elementwise_abs(xs - ys)};
    },
    x, y);
  return Total512(l1);
}

IRS_NO_INLINE IRS_TARGET_AVX512 float CosineSimilarity512(const float* x,
                                                          const float* y,
                                                          size_t d) noexcept {
  const auto [dot, norm_x, norm_y] = Sums512<3>(
    d,
    [](F32x16 xs, F32x16 ys) IRS_TARGET_AVX512 IRS_FORCE_INLINE {
      return std::array{xs * ys, xs * xs, ys * ys};
    },
    x, y);
  const auto totals = CosineTotals512(dot, norm_x, norm_y);
  return CosineFromSums(totals.dot, totals.norm_x, totals.norm_y);
}

#pragma float_control(pop)

IRS_NO_INLINE IRS_TARGET_AVX512 simd::F32x4 InnerProduct4512(
  const float* x, const float* const* y, size_t d) noexcept {
  return InnerProduct4Of(x, y, d);
}

IRS_NO_INLINE IRS_TARGET_AVX512 simd::F32x4 L2Sqr4512(const float* x,
                                                      const float* const* y,
                                                      size_t d) noexcept {
  return L2Sqr4Of(x, y, d);
}
#elif defined(__aarch64__)
IRS_NO_INLINE IRS_TARGET_SVE float InnerProductSve(const float* x,
                                                   const float* y,
                                                   size_t d) noexcept {
  return InnerProductOf(x, y, d);
}

IRS_NO_INLINE IRS_TARGET_SVE float L2SqrSve(const float* x, const float* y,
                                            size_t d) noexcept {
  return L2SqrOf(x, y, d);
}

IRS_NO_INLINE IRS_TARGET_SVE float NormL2SqrSve(const float* x,
                                                size_t d) noexcept {
  return NormL2SqrOf(x, d);
}

IRS_NO_INLINE IRS_TARGET_SVE float L1DistanceSve(const float* x, const float* y,
                                                 size_t d) noexcept {
  return L1DistanceOf(x, y, d);
}

IRS_NO_INLINE IRS_TARGET_SVE float CosineSimilaritySve(const float* x,
                                                       const float* y,
                                                       size_t d) noexcept {
  const auto [dot, norm_x, norm_y] = CosineSumsOf(x, y, d);
  return CosineFromSums(dot, norm_x, norm_y);
}

IRS_NO_INLINE IRS_TARGET_SVE simd::F32x4 InnerProduct4Sve(const float* x,
                                                          const float* const* y,
                                                          size_t d) noexcept {
  return InnerProduct4Of(x, y, d);
}

IRS_NO_INLINE IRS_TARGET_SVE simd::F32x4 L2Sqr4Sve(const float* x,
                                                   const float* const* y,
                                                   size_t d) noexcept {
  return L2Sqr4Of(x, y, d);
}
#endif

}  // namespace vector_kernels

void RenormL2(float* x, size_t n, size_t d) noexcept {
  for (size_t i = 0; i < n; ++i) {
    float* xi = x + i * d;
    const float nr = NormL2Sqr(xi, d);
    if (nr > 0) {
      const auto inv_nr = static_cast<float>(1.0 / std::sqrt(nr));
      for (size_t j = 0; j < d; ++j) {
        xi[j] *= inv_nr;
      }
    }
  }
}

void NormsL2Sqr(const float* x, size_t n, size_t d, float* out) noexcept {
  for (size_t i = 0; i < n; ++i) {
    out[i] = NormL2Sqr(x + i * d, d);
  }
}

void SuffixNorms(const float* v, size_t d, size_t width, size_t first,
                 size_t stride, float* out) noexcept {
  float sum = 0.f;
  for (size_t level = (d + width - 1) / width; level-- > first;) {
    const size_t begin = level * width;
    sum += NormL2Sqr(v + begin, std::min(width, d - begin));
    out[(level - first) * stride] = std::sqrt(sum);
  }
}

void InnerProducts(const float* x, const float* rows, size_t d, size_t n,
                   float* out) noexcept {
  size_t i = 0;
  for (; i + 4 <= n; i += 4) {
    const float* y[4] = {rows + i * d, rows + (i + 1) * d, rows + (i + 2) * d,
                         rows + (i + 3) * d};
    simd::Store(out + i, InnerProduct4(x, y, d));
  }
  for (; i < n; ++i) {
    out[i] = InnerProduct(x, rows + i * d, d);
  }
}

}  // namespace irs
