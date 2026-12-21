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

#include <cstddef>

#include "iresearch/utils/cpu_features.hpp"

namespace irs {
namespace vector_kernels {

float InnerProduct(const float* x, const float* y, size_t d) noexcept;
float L2Sqr(const float* x, const float* y, size_t d) noexcept;
float NormL2Sqr(const float* x, size_t d) noexcept;
float L1Distance(const float* x, const float* y, size_t d) noexcept;
void CosineSums(const float* x, const float* y, size_t d, float* out) noexcept;
void InnerProduct4(const float* x, const float* const* y, size_t d,
                   float* out) noexcept;
void L2Sqr4(const float* x, const float* const* y, size_t d,
            float* out) noexcept;

#if defined(__x86_64__)
float InnerProduct512(const float* x, const float* y, size_t d) noexcept;
float L2Sqr512(const float* x, const float* y, size_t d) noexcept;
float NormL2Sqr512(const float* x, size_t d) noexcept;
float L1Distance512(const float* x, const float* y, size_t d) noexcept;
void CosineSums512(const float* x, const float* y, size_t d,
                   float* out) noexcept;
void InnerProduct4512(const float* x, const float* const* y, size_t d,
                      float* out) noexcept;
void L2Sqr4512(const float* x, const float* const* y, size_t d,
               float* out) noexcept;
#elif defined(__aarch64__)
float InnerProductSve(const float* x, const float* y, size_t d) noexcept;
float L2SqrSve(const float* x, const float* y, size_t d) noexcept;
float NormL2SqrSve(const float* x, size_t d) noexcept;
float L1DistanceSve(const float* x, const float* y, size_t d) noexcept;
void CosineSumsSve(const float* x, const float* y, size_t d,
                   float* out) noexcept;
void InnerProduct4Sve(const float* x, const float* const* y, size_t d,
                      float* out) noexcept;
void L2Sqr4Sve(const float* x, const float* const* y, size_t d,
               float* out) noexcept;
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
  return vector_kernels::InnerProduct(x, y, d);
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
  return vector_kernels::L2Sqr(x, y, d);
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
  return vector_kernels::NormL2Sqr(x, d);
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
  return vector_kernels::L1Distance(x, y, d);
}

inline void CosineSums(const float* x, const float* y, size_t d,
                       float* out) noexcept {
#if defined(__x86_64__)
  if (HasAvx512()) {
    vector_kernels::CosineSums512(x, y, d, out);
    return;
  }
#elif defined(__aarch64__)
  if (HasSve()) {
    vector_kernels::CosineSumsSve(x, y, d, out);
    return;
  }
#endif
  vector_kernels::CosineSums(x, y, d, out);
}

inline void InnerProduct4(const float* x, const float* const* y, size_t d,
                          float* out) noexcept {
#if defined(__x86_64__)
  if (HasAvx512()) {
    vector_kernels::InnerProduct4512(x, y, d, out);
    return;
  }
#elif defined(__aarch64__)
  if (HasSve()) {
    vector_kernels::InnerProduct4Sve(x, y, d, out);
    return;
  }
#endif
  vector_kernels::InnerProduct4(x, y, d, out);
}

inline void L2Sqr4(const float* x, const float* const* y, size_t d,
                   float* out) noexcept {
#if defined(__x86_64__)
  if (HasAvx512()) {
    vector_kernels::L2Sqr4512(x, y, d, out);
    return;
  }
#elif defined(__aarch64__)
  if (HasSve()) {
    vector_kernels::L2Sqr4Sve(x, y, d, out);
    return;
  }
#endif
  vector_kernels::L2Sqr4(x, y, d, out);
}

void RenormL2(float* x, size_t n, size_t d) noexcept;

void NormsL2Sqr(const float* x, size_t n, size_t d, float* out) noexcept;

void InnerProducts(const float* x, const float* rows, size_t d, size_t n,
                   float* out) noexcept;

}  // namespace irs
