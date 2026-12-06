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

#include <faiss/gpu/StandardGpuResources.h>
#include <faiss/gpu/utils/DeviceUtils.h>

#include "iresearch/utils/pg/sql_exception_macro.hpp"

namespace irs::cuda {

void CheckCuda(cudaError_t status, std::string_view operation) {
  if (status != cudaSuccess) {
    THROW_SQL_ERROR(ERR_MSG("CUDA IVF build failed while ", operation, ": ",
                            cudaGetErrorString(status)));
  }
}

void CheckBlas(cublasStatus_t status, std::string_view operation) {
  if (status != CUBLAS_STATUS_SUCCESS) {
    THROW_SQL_ERROR(ERR_MSG("CUDA IVF build failed while ", operation, ": ",
                            cublasGetStatusString(status)));
  }
}

std::shared_ptr<faiss::gpu::GpuResources> MakeResources(size_t temporary,
                                                        size_t pinned) {
  faiss::gpu::StandardGpuResources resources;
  resources.setTempMemory(temporary);
  resources.setPinnedMemory(pinned);
  return resources.getResources();
}

void CudaFree::operator()(float* data) const noexcept {
  faiss::gpu::DeviceScope scope{kDevice};
  cudaFree(data);
}

DeviceRows TryAllocate(size_t bytes, std::string_view operation) {
  void* data = nullptr;
  const auto status = cudaMalloc(&data, bytes);
  if (status == cudaErrorMemoryAllocation) {
    cudaGetLastError();
    return {};
  }
  CheckCuda(status, operation);
  return DeviceRows{static_cast<float*>(data)};
}

void CudaFreeHost::operator()(void* data) const noexcept {
  faiss::gpu::DeviceScope scope{kDevice};
  cudaFreeHost(data);
}

Context::Context() : _resources{MakeResources(0, 0)} {
  faiss::gpu::DeviceScope scope{kDevice};
  _stream = _resources->getDefaultStream(kDevice);
  _blas = _resources->getBlasHandle(kDevice);
  CheckBlas(cublasSetStream(_blas, _stream), "setting the cuBLAS stream");
  CheckBlas(cublasSetMathMode(_blas, CUBLAS_PEDANTIC_MATH),
            "setting the cuBLAS math mode");
}

faiss::gpu::GpuMemoryReservation Context::Allocate(size_t bytes) {
  return _resources->allocMemoryHandle({faiss::gpu::AllocType::Other, kDevice,
                                        faiss::gpu::MemorySpace::Device,
                                        _stream, bytes});
}

void Context::Synchronize(std::string_view operation) {
  CheckCuda(cudaStreamSynchronize(_stream), operation);
}

}  // namespace irs::cuda
