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

#include "iresearch/formats/ivf/cuda/rotation.hpp"

namespace irs::cuda {

Rotation::Rotation(Context& context, uint32_t d, const float* matrix)
  : _context{context},
    _d{d},
    _matrix{AllocateDevice<float>(size_t{d} * d, "allocating the rotation")} {
  CheckCuda(
    cudaMemcpyAsync(_matrix.get(), matrix, size_t{d} * d * sizeof(float),
                    cudaMemcpyHostToDevice, context.Stream()),
    "uploading the rotation");
  context.Synchronize("uploading the rotation");
}

void Rotation::Apply(const float* rows, uint32_t count, float* out) {
  constexpr float kOne = 1.f;
  constexpr float kZero = 0.f;
  const auto d = static_cast<int>(_d);
  CheckBlas(cublasSgemm(_context.Blas(), CUBLAS_OP_T, CUBLAS_OP_N, d,
                        static_cast<int>(count), d, &kOne, _matrix.get(), d,
                        rows, d, &kZero, out, d),
            "rotating vectors");
}

}  // namespace irs::cuda
