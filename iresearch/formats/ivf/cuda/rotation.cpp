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

#include <algorithm>

#include "iresearch/utils/debug/fault_points.hpp"
#include "iresearch/vector/size.hpp"

namespace irs::cuda {
namespace {

constexpr uint32_t kCapacity = STANDARD_VECTOR_SIZE;

}  // namespace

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

HostRotation::HostRotation(uint32_t d, const float* matrix)
  : _d{d},
    _context{CUBLAS_PEDANTIC_MATH},
    _rotation{_context, d, matrix},
    _input{AllocateDevice<float>(size_t{kCapacity} * d,
                                 "allocating vectors to rotate")},
    _output{AllocateDevice<float>(size_t{kCapacity} * d,
                                  "allocating rotated vectors")} {}

const float* HostRotation::Apply(size_t n, const float* rows) {
  SDB_IF_FAILURE("irs::cuda::HostRotation::Apply") {
    throw CudaException{"rotating vectors: intentional debug error"};
  }
  _rotated.resize(n * _d);
  for (size_t off = 0; off < n;) {
    const auto count =
      static_cast<uint32_t>(std::min<size_t>(kCapacity, n - off));
    Rotate(count, rows + off * _d, _rotated.data() + off * _d);
    off += count;
  }
  return _rotated.data();
}

void HostRotation::Rotate(uint32_t count, const float* rows, float* out) {
  const auto bytes = Bytes(count);
  absl::Cleanup wait = [&] noexcept {
    cudaStreamSynchronize(_context.Stream());
  };
  CheckCuda(cudaMemcpyAsync(_input.get(), rows, bytes, cudaMemcpyHostToDevice,
                            _context.Stream()),
            "uploading vectors to rotate");
  _rotation.Apply(_input.get(), count, _output.get());
  CheckCuda(cudaMemcpyAsync(out, _output.get(), bytes, cudaMemcpyDeviceToHost,
                            _context.Stream()),
            "downloading rotated vectors");
  std::move(wait).Cancel();
  _context.Synchronize("rotating vectors");
}

}  // namespace irs::cuda
