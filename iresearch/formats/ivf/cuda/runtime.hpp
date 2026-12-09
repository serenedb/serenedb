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

#include <cublas_v2.h>
#include <cuda_runtime_api.h>
#include <faiss/gpu/GpuResources.h>

#include <cstddef>
#include <memory>
#include <span>
#include <string_view>

namespace irs::cuda {

inline constexpr int kDevice = 0;

void CheckCuda(cudaError_t status, std::string_view operation);

void CheckBlas(cublasStatus_t status, std::string_view operation);

std::shared_ptr<faiss::gpu::GpuResources> MakeResources(size_t temporary,
                                                        size_t pinned);

struct CudaFree {
  void operator()(float* data) const noexcept;
};

using DeviceRows = std::unique_ptr<float, CudaFree>;

DeviceRows TryAllocate(size_t bytes, std::string_view operation);

struct CudaFreeHost {
  void operator()(void* data) const noexcept;
};

template<typename T>
using Pinned = std::unique_ptr<T, CudaFreeHost>;

template<typename T>
Pinned<T> AllocatePinned(size_t count, std::string_view operation) {
  void* host = nullptr;
  CheckCuda(cudaHostAlloc(&host, count * sizeof(T), cudaHostAllocDefault),
            operation);
  return Pinned<T>{static_cast<T*>(host)};
}

class Context {
 public:
  Context();

  cudaStream_t Stream() const noexcept { return _stream; }

  cublasHandle_t Blas() const noexcept { return _blas; }

  faiss::gpu::GpuMemoryReservation Allocate(size_t bytes);

  template<typename T>
  faiss::gpu::GpuMemoryReservation Upload(std::span<const T> values,
                                          std::string_view operation) {
    if (values.empty()) {
      return {};
    }
    auto memory = Allocate(values.size_bytes());
    CheckCuda(cudaMemcpyAsync(memory.get(), values.data(), values.size_bytes(),
                              cudaMemcpyHostToDevice, _stream),
              operation);
    return memory;
  }

  void Synchronize(std::string_view operation);

 private:
  std::shared_ptr<faiss::gpu::GpuResources> _resources;
  cudaStream_t _stream = nullptr;
  cublasHandle_t _blas = nullptr;
};

}  // namespace irs::cuda
