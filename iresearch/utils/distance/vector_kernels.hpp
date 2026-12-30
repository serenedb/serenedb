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

#include <algorithm>
#include <cmath>
#include <cstddef>

#include "iresearch/utils/bits/simd.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/system/cpu_features.hpp"

namespace irs {

template<typename T>
IRS_FORCE_INLINE T CosineFromSums(T dot, T norm_x, T norm_y) noexcept {
  const auto denominator =
    std::sqrt(static_cast<double>(norm_x) * static_cast<double>(norm_y));
  if (denominator == 0) {
    return 0;
  }
  const auto similarity = static_cast<T>(dot / denominator);
  return std::max(static_cast<T>(-1.0),
                  std::min(similarity, static_cast<T>(1.0)));
}

namespace vector_kernels {

struct CosineTerms {
  float dot;
  float norm_x;
  float norm_y;
};

#pragma float_control(precise, off, push)

IRS_FORCE_INLINE inline float InnerProductOf(const float* x, const float* y,
                                             size_t d) noexcept {
  float res = 0.f;
#pragma clang loop vectorize(enable) interleave(enable)
  for (size_t i = 0; i != d; ++i) {
    res += x[i] * y[i];
  }
  return res;
}

IRS_FORCE_INLINE inline float L2SqrOf(const float* x, const float* y,
                                      size_t d) noexcept {
  float res = 0.f;
#pragma clang loop vectorize(enable) interleave(enable)
  for (size_t i = 0; i < d; i++) {
    const float tmp = x[i] - y[i];
    res += tmp * tmp;
  }
  return res;
}

IRS_FORCE_INLINE inline float NormL2SqrOf(const float* x, size_t d) noexcept {
  float res = 0.f;
#pragma clang loop vectorize(enable) interleave(enable)
  for (size_t i = 0; i != d; ++i) {
    res += x[i] * x[i];
  }
  return res;
}

IRS_FORCE_INLINE inline float L1DistanceOf(const float* x, const float* y,
                                           size_t d) noexcept {
  float res = 0.f;
#pragma clang loop vectorize(enable) interleave(enable)
  for (size_t i = 0; i < d; i++) {
    const float tmp = x[i] - y[i];
    res += std::fabs(tmp);
  }
  return res;
}

IRS_FORCE_INLINE inline CosineTerms CosineSumsOf(const float* x, const float* y,
                                                 size_t d) noexcept {
  float dot = 0.f;
  float norm_x = 0.f;
  float norm_y = 0.f;
#pragma clang loop vectorize(enable) interleave(enable)
  for (size_t i = 0; i < d; ++i) {
    dot += x[i] * y[i];
    norm_x += x[i] * x[i];
    norm_y += y[i] * y[i];
  }
  return {.dot = dot, .norm_x = norm_x, .norm_y = norm_y};
}

#pragma float_control(pop)

float InnerProduct(const float* x, const float* y, size_t d) noexcept;
float L2Sqr(const float* x, const float* y, size_t d) noexcept;
simd::F32x4 InnerProduct4(const float* x, const float* const* y,
                          size_t d) noexcept;
simd::F32x4 L2Sqr4(const float* x, const float* const* y, size_t d) noexcept;

#if defined(__x86_64__)
float InnerProduct512(const float* x, const float* y, size_t d) noexcept;
float L2Sqr512(const float* x, const float* y, size_t d) noexcept;
float NormL2Sqr512(const float* x, size_t d) noexcept;
float L1Distance512(const float* x, const float* y, size_t d) noexcept;
float CosineSimilarity512(const float* x, const float* y, size_t d) noexcept;
simd::F32x4 InnerProduct4512(const float* x, const float* const* y,
                             size_t d) noexcept;
simd::F32x4 L2Sqr4512(const float* x, const float* const* y, size_t d) noexcept;
#elif defined(__aarch64__)
float InnerProductSve(const float* x, const float* y, size_t d) noexcept;
float L2SqrSve(const float* x, const float* y, size_t d) noexcept;
float NormL2SqrSve(const float* x, size_t d) noexcept;
float L1DistanceSve(const float* x, const float* y, size_t d) noexcept;
float CosineSimilaritySve(const float* x, const float* y, size_t d) noexcept;
simd::F32x4 InnerProduct4Sve(const float* x, const float* const* y,
                             size_t d) noexcept;
simd::F32x4 L2Sqr4Sve(const float* x, const float* const* y, size_t d) noexcept;
#endif

}  // namespace vector_kernels

inline float InnerProduct(const float* x, const float* y, size_t d) noexcept {
#if defined(__x86_64__)
  if (HasAvx512()) {
    return vector_kernels::InnerProduct512(x, y, d);
  }
#elif defined(__aarch64__)
  if (HasSve()) {
    return vector_kernels::InnerProductSve(x, y, d);
  }
#endif
  return vector_kernels::InnerProductOf(x, y, d);
}

inline float L2Sqr(const float* x, const float* y, size_t d) noexcept {
#if defined(__x86_64__)
  if (HasAvx512()) {
    return vector_kernels::L2Sqr512(x, y, d);
  }
#elif defined(__aarch64__)
  if (HasSve()) {
    return vector_kernels::L2SqrSve(x, y, d);
  }
#endif
  return vector_kernels::L2SqrOf(x, y, d);
}

inline float NormL2Sqr(const float* x, size_t d) noexcept {
#if defined(__x86_64__)
  if (HasAvx512()) {
    return vector_kernels::NormL2Sqr512(x, d);
  }
#elif defined(__aarch64__)
  if (HasSve()) {
    return vector_kernels::NormL2SqrSve(x, d);
  }
#endif
  return vector_kernels::NormL2SqrOf(x, d);
}

inline float L1Distance(const float* x, const float* y, size_t d) noexcept {
#if defined(__x86_64__)
  if (HasAvx512()) {
    return vector_kernels::L1Distance512(x, y, d);
  }
#elif defined(__aarch64__)
  if (HasSve()) {
    return vector_kernels::L1DistanceSve(x, y, d);
  }
#endif
  return vector_kernels::L1DistanceOf(x, y, d);
}

inline float CosineSimilarity(const float* x, const float* y,
                              size_t d) noexcept {
#if defined(__x86_64__)
  if (HasAvx512()) {
    return vector_kernels::CosineSimilarity512(x, y, d);
  }
#elif defined(__aarch64__)
  if (HasSve()) {
    return vector_kernels::CosineSimilaritySve(x, y, d);
  }
#endif
  const auto [dot, norm_x, norm_y] = vector_kernels::CosineSumsOf(x, y, d);
  return CosineFromSums(dot, norm_x, norm_y);
}

inline simd::F32x4 InnerProduct4(const float* x, const float* const* y,
                                 size_t d) noexcept {
#if defined(__x86_64__)
  if (HasAvx512()) {
    return vector_kernels::InnerProduct4512(x, y, d);
  }
#elif defined(__aarch64__)
  if (HasSve()) {
    return vector_kernels::InnerProduct4Sve(x, y, d);
  }
#endif
  return vector_kernels::InnerProduct4(x, y, d);
}

inline simd::F32x4 L2Sqr4(const float* x, const float* const* y,
                          size_t d) noexcept {
#if defined(__x86_64__)
  if (HasAvx512()) {
    return vector_kernels::L2Sqr4512(x, y, d);
  }
#elif defined(__aarch64__)
  if (HasSve()) {
    return vector_kernels::L2Sqr4Sve(x, y, d);
  }
#endif
  return vector_kernels::L2Sqr4(x, y, d);
}

void RenormL2(float* x, size_t n, size_t d) noexcept;

void NormsL2Sqr(const float* x, size_t n, size_t d, float* out) noexcept;
void SuffixNorms(const float* v, size_t d, size_t width, size_t first,
                 size_t stride, float* out) noexcept;

void InnerProducts(const float* x, const float* rows, size_t d, size_t n,
                   float* out) noexcept;

}  // namespace irs
