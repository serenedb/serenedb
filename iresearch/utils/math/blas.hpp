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

extern "C" {

int sgemm_(const char* transa, const char* transb, const int* m, const int* n,
           const int* k, const float* alpha, const float* a, const int* lda,
           const float* b, const int* ldb, const float* beta, float* c,
           const int* ldc);

int sgemv_(const char* trans, const int* m, const int* n, const float* alpha,
           const float* a, const int* lda, const float* x, const int* incx,
           const float* beta, float* y, const int* incy);

int ssyrk_(const char* uplo, const char* trans, const int* n, const int* k,
           const float* alpha, const float* a, const int* lda,
           const float* beta, float* c, const int* ldc);

int ssyevd_(const char* jobz, const char* uplo, const int* n, float* a,
            const int* lda, float* w, float* work, const int* lwork, int* iwork,
            const int* liwork, int* info);
}

namespace irs {

inline void Gemm(const char* transa, const char* transb, size_t m, size_t n,
                 size_t k, float alpha, const float* a, size_t lda,
                 const float* b, size_t ldb, float beta, float* c,
                 size_t ldc) noexcept {
  const int dims[]{
    static_cast<int>(m),   static_cast<int>(n),   static_cast<int>(k),
    static_cast<int>(lda), static_cast<int>(ldb), static_cast<int>(ldc),
  };
  sgemm_(transa, transb, &dims[0], &dims[1], &dims[2], &alpha, a, &dims[3], b,
         &dims[4], &beta, c, &dims[5]);
}

}  // namespace irs
