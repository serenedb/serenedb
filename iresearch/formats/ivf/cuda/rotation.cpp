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

#include <absl/cleanup/cleanup.h>

#include "iresearch/formats/ivf/cuda/payload_loader.hpp"
#include "iresearch/utils/debug/assert.hpp"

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

////////////////////////////////////////////////////////////////////////////////

HostRotation::HostRotation(Context& context, uint32_t d, const float* matrix)
  : _context{context},
    _d{d},
    _rotation{context, d, matrix},
    _output{AllocateDevice<float>(size_t{kPayloadBatch} * d,
                                  "allocating rotated vectors")},
    _rotated(size_t{kPayloadBatch} * d) {}

const float* HostRotation::Apply(const float* rows, uint32_t count) {
  SDB_ASSERT(count <= kPayloadBatch);
  absl::Cleanup wait = [&] noexcept {
    cudaStreamSynchronize(_context.Stream());
  };
  _rotation.Apply(rows, count, _output.get());
  CheckCuda(cudaMemcpyAsync(_rotated.data(), _output.get(),
                            size_t{count} * _d * sizeof(float),
                            cudaMemcpyDeviceToHost, _context.Stream()),
            "downloading rotated vectors");
  std::move(wait).Cancel();
  _context.Synchronize("rotating vectors");
  return _rotated.data();
}

}  // namespace irs::cuda
