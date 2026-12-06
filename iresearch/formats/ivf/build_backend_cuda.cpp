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

#include "iresearch/formats/ivf/build_backend_cuda.hpp"

#include <cuda_runtime_api.h>
#include <faiss/gpu/utils/DeviceUtils.h>

#include "iresearch/formats/ivf/cuda/runtime.hpp"
#include "iresearch/formats/ivf/cuda/vector_cache.hpp"
#include "iresearch/utils/assert.hpp"

namespace irs {

bool CudaIvfBuildBackend::Available() {
  static const bool kAvailable = [] {
    int count = 0;
    if (cudaGetDeviceCount(&count) != cudaSuccess) {
      cudaGetLastError();
      return false;
    }
    return count > 0;
  }();
  return kAvailable;
}

cuda::FlatSearch& CudaIvfBuildBackend::Search() {
  if (!_search) {
    _search = std::make_unique<cuda::FlatSearch>(_d);
  }
  return *_search;
}

void CudaIvfBuildBackend::TrainKMeans(faiss::Clustering& clustering, size_t n,
                                      const float* rows) {
  SDB_ASSERT(clustering.spherical);
  SDB_ASSERT(clustering.d == _d);
  Search().Train(clustering, n, rows);
}

void CudaIvfBuildBackend::FindNearestCentroids(VectorMetric metric,
                                               std::span<const float> centroids,
                                               size_t d,
                                               std::span<const float> rows,
                                               std::vector<uint32_t>& out) {
  SDB_ASSERT(metric == VectorMetric::InnerProduct);
  SDB_ASSERT(d == _d);
  const auto n = rows.size() / d;
  const auto k = centroids.size() / d;
  out.assign(n, 0);
  if (k <= 1) {
    return;
  }
  Search().Assign(k, centroids.data(), n, rows.data(), out);
}

void CudaIvfBuildBackend::EncodePayload(QuantizerWriter& qw,
                                        duckdb::WriteStream& out,
                                        const float* rows, size_t n) {
  const float* matrix = qw.Rotation();
  if (!matrix) {
    qw.Encode(out, rows, n);
    return;
  }
  if (!_rotation) {
    faiss::gpu::DeviceScope scope{cuda::kDevice};
    _rotation = std::make_unique<cuda::HostRotation>(_d, matrix);
  }
  qw.EncodeRotated(out, _rotation->Apply(n, rows), n);
}

std::unique_ptr<IvfVectorCache> CudaIvfBuildBackend::MakeVectorCache(
  size_t rows) {
  faiss::gpu::DeviceScope scope{cuda::kDevice};
  auto data =
    cuda::TryAllocate(rows * _d * sizeof(float), "allocating the vector cache");
  if (!data) {
    return nullptr;
  }
  return std::make_unique<cuda::VectorCache>(_d, rows, std::move(data));
}

void CudaIvfBuildBackend::RegisterTransferBuffer(std::span<float> buffer) {
  SDB_ASSERT(!_pinned);
  faiss::gpu::DeviceScope scope{cuda::kDevice};
  if (cudaHostRegister(buffer.data(), buffer.size_bytes(),
                       cudaHostRegisterDefault) != cudaSuccess) {
    cudaGetLastError();
    return;
  }
  _pinned = buffer.data();
}

void CudaIvfBuildBackend::UnregisterTransferBuffer(
  std::span<float> buffer) noexcept {
  if (_pinned != buffer.data()) {
    return;
  }
  faiss::gpu::DeviceScope scope{cuda::kDevice};
  cudaHostUnregister(buffer.data());
  _pinned = nullptr;
}

}  // namespace irs
