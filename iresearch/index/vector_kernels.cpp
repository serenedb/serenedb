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

#include "iresearch/index/vector_kernels.hpp"

#include <cmath>

#include "iresearch/utils/shared.hpp"

namespace irs {
namespace {

#pragma float_control(precise, off, push)

IRS_FORCE_INLINE float InnerProductOf(const float* x, const float* y,
                                      size_t d) noexcept {
  float res = 0.f;
#pragma clang loop vectorize(enable) interleave(enable)
  for (size_t i = 0; i != d; ++i) {
    res += x[i] * y[i];
  }
  return res;
}

IRS_FORCE_INLINE float L2SqrOf(const float* x, const float* y,
                               size_t d) noexcept {
  float res = 0.f;
#pragma clang loop vectorize(enable) interleave(enable)
  for (size_t i = 0; i < d; i++) {
    const float tmp = x[i] - y[i];
    res += tmp * tmp;
  }
  return res;
}

IRS_FORCE_INLINE float NormL2SqrOf(const float* x, size_t d) noexcept {
  float res = 0.f;
#pragma clang loop vectorize(enable) interleave(enable)
  for (size_t i = 0; i != d; ++i) {
    res += x[i] * x[i];
  }
  return res;
}

IRS_FORCE_INLINE float L1DistanceOf(const float* x, const float* y,
                                    size_t d) noexcept {
  float res = 0.f;
#pragma clang loop vectorize(enable) interleave(enable)
  for (size_t i = 0; i < d; i++) {
    const float tmp = x[i] - y[i];
    res += std::fabs(tmp);
  }
  return res;
}

IRS_FORCE_INLINE CosineTerms CosineSumsOf(const float* x, const float* y,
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

IRS_NO_INLINE float NormL2Sqr(const float* x, size_t d) noexcept {
  return NormL2SqrOf(x, d);
}

IRS_NO_INLINE float L1Distance(const float* x, const float* y,
                               size_t d) noexcept {
  return L1DistanceOf(x, y, d);
}

IRS_NO_INLINE CosineTerms CosineSums(const float* x, const float* y,
                                     size_t d) noexcept {
  return CosineSumsOf(x, y, d);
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
IRS_NO_INLINE IRS_TARGET_AVX512 float InnerProduct512(const float* x,
                                                      const float* y,
                                                      size_t d) noexcept {
  return InnerProductOf(x, y, d);
}

IRS_NO_INLINE IRS_TARGET_AVX512 float L2Sqr512(const float* x, const float* y,
                                               size_t d) noexcept {
  return L2SqrOf(x, y, d);
}

IRS_NO_INLINE IRS_TARGET_AVX512 float NormL2Sqr512(const float* x,
                                                   size_t d) noexcept {
  return NormL2SqrOf(x, d);
}

IRS_NO_INLINE IRS_TARGET_AVX512 float L1Distance512(const float* x,
                                                    const float* y,
                                                    size_t d) noexcept {
  return L1DistanceOf(x, y, d);
}

IRS_NO_INLINE IRS_TARGET_AVX512 CosineTerms CosineSums512(const float* x,
                                                          const float* y,
                                                          size_t d) noexcept {
  return CosineSumsOf(x, y, d);
}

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

IRS_NO_INLINE IRS_TARGET_SVE CosineTerms CosineSumsSve(const float* x,
                                                       const float* y,
                                                       size_t d) noexcept {
  return CosineSumsOf(x, y, d);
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
