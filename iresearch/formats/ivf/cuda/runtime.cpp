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

#include "iresearch/formats/ivf/cuda/runtime.hpp"

#include <absl/strings/str_cat.h>

#include "iresearch/utils/debug/fault_points.hpp"

namespace irs::cuda {

void CheckCuda(cudaError_t status, std::string_view operation) {
  if (status != cudaSuccess) {
    cudaGetLastError();
    throw CudaException{
      absl::StrCat(operation, ": ", cudaGetErrorString(status)),
      status == cudaErrorMemoryAllocation};
  }
}

void CheckBlas(cublasStatus_t status, std::string_view operation) {
  if (status != CUBLAS_STATUS_SUCCESS) {
    cudaGetLastError();
    throw CudaException{
      absl::StrCat(operation, ": ", cublasGetStatusString(status)),
      status == CUBLAS_STATUS_ALLOC_FAILED};
  }
}

////////////////////////////////////////////////////////////////////////////////

void* DeviceAllocate(size_t bytes, std::string_view operation) {
  SDB_IF_FAILURE("irs::cuda::DeviceAllocate") {
    CheckCuda(cudaErrorMemoryAllocation, operation);
  }
  void* data = nullptr;
  CheckCuda(cudaMalloc(&data, bytes), operation);
  return data;
}

void* TryDeviceAllocate(size_t bytes, std::string_view operation) {
  void* data = nullptr;
  const auto status = cudaMalloc(&data, bytes);
  if (status == cudaErrorMemoryAllocation) {
    cudaGetLastError();
    return nullptr;
  }
  CheckCuda(status, operation);
  return data;
}

size_t FreeDeviceBytes() {
  size_t free = 0;
  size_t total = 0;
  CheckCuda(cudaMemGetInfo(&free, &total), "reading free device memory");
  return free;
}

RegisteredBuffer TryRegister(std::span<float> buffer) {
  if (cudaHostRegister(buffer.data(), buffer.size_bytes(),
                       cudaHostRegisterDefault) != cudaSuccess) {
    cudaGetLastError();
    return {};
  }
  return RegisteredBuffer{buffer.data()};
}

////////////////////////////////////////////////////////////////////////////////

Context::Context(cublasMath_t math) {
  CheckCuda(cudaSetDevice(kDevice), "selecting the device");
  cudaStream_t stream = nullptr;
  CheckCuda(cudaStreamCreateWithFlags(&stream, cudaStreamNonBlocking),
            "creating a stream");
  _stream.reset(stream);
  cublasHandle_t blas = nullptr;
  CheckBlas(cublasCreate(&blas), "creating the cuBLAS handle");
  _blas.reset(blas);
  CheckBlas(cublasSetStream(blas, stream), "setting the cuBLAS stream");
  CheckBlas(cublasSetMathMode(blas, math), "setting the cuBLAS math mode");
}

void Context::Synchronize(std::string_view operation) {
  CheckCuda(cudaStreamSynchronize(Stream()), operation);
}

}  // namespace irs::cuda
