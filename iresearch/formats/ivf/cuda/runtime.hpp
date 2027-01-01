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

#include <cstddef>
#include <memory>
#include <span>
#include <string_view>

#include "iresearch/formats/ivf/build_backend.hpp"

namespace irs::cuda {

inline constexpr int kDevice = 0;

class CudaException final : public IvfBackendException {
 public:
  using IvfBackendException::IvfBackendException;
};

void CheckCuda(cudaError_t status, std::string_view operation);

void CheckBlas(cublasStatus_t status, std::string_view operation);

////////////////////////////////////////////////////////////////////////////////

struct DeviceFree {
  void operator()(void* data) const noexcept { cudaFree(data); }
};

template<typename T>
using DeviceBuffer = std::unique_ptr<T[], DeviceFree>;

void* DeviceAllocate(size_t bytes, std::string_view operation);

void* TryDeviceAllocate(size_t bytes, std::string_view operation);

size_t FreeDeviceBytes();

template<typename T>
DeviceBuffer<T> AllocateDevice(size_t count, std::string_view operation) {
  return DeviceBuffer<T>{
    static_cast<T*>(DeviceAllocate(count * sizeof(T), operation))};
}

template<typename T>
DeviceBuffer<T> TryAllocateDevice(size_t count, std::string_view operation) {
  return DeviceBuffer<T>{
    static_cast<T*>(TryDeviceAllocate(count * sizeof(T), operation))};
}

struct PinnedFree {
  void operator()(void* data) const noexcept { cudaFreeHost(data); }
};

template<typename T>
using PinnedBuffer = std::unique_ptr<T[], PinnedFree>;

template<typename T>
PinnedBuffer<T> AllocatePinned(size_t count, std::string_view operation) {
  void* data = nullptr;
  CheckCuda(cudaHostAlloc(&data, count * sizeof(T), cudaHostAllocDefault),
            operation);
  return PinnedBuffer<T>{static_cast<T*>(data)};
}

struct Unregister {
  void operator()(void* data) const noexcept { cudaHostUnregister(data); }
};

using RegisteredBuffer = std::unique_ptr<float[], Unregister>;

RegisteredBuffer TryRegister(std::span<float> buffer);

template<typename T>
class GrowingBuffer {
 public:
  T* Reserve(size_t count, std::string_view operation) {
    if (count > _capacity) {
      _data.reset();
      _capacity = 0;
      _data = AllocateDevice<T>(count, operation);
      _capacity = count;
    }
    return _data.get();
  }

  T* get() const noexcept { return _data.get(); }

 private:
  DeviceBuffer<T> _data;
  size_t _capacity = 0;
};

////////////////////////////////////////////////////////////////////////////////

class Context {
 public:
  explicit Context(cublasMath_t math);

  cudaStream_t Stream() const noexcept { return _stream.get(); }

  cublasHandle_t Blas() const noexcept { return _blas.get(); }

  void Synchronize(std::string_view operation);

 private:
  struct StreamDestroy {
    void operator()(cudaStream_t stream) const noexcept {
      cudaStreamDestroy(stream);
    }
  };

  struct BlasDestroy {
    void operator()(cublasHandle_t blas) const noexcept { cublasDestroy(blas); }
  };

  std::unique_ptr<CUstream_st, StreamDestroy> _stream;
  std::unique_ptr<cublasContext, BlasDestroy> _blas;
};

}  // namespace irs::cuda
