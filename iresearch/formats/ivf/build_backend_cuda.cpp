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
#include "iresearch/utils/debug/assert.hpp"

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

std::vector<float> CudaIvfBuildBackend::TrainKMeans(
  const float* rows, size_t n, size_t d, size_t k, const KMeansParams& params) {
  SDB_ASSERT(params.spherical);
  SDB_ASSERT(d == _d);
  faiss::ClusteringParameters cp;
  cp.niter = static_cast<int>(params.niter);
  cp.nredo = static_cast<int>(params.nredo);
  cp.seed = params.seed;
  cp.spherical = params.spherical;
  cp.min_points_per_centroid = 1;
  cp.max_points_per_centroid = static_cast<int>(params.max_points_per_centroid);
  cp.check_input_data_for_NaNs = false;
  faiss::Clustering clustering{static_cast<int>(d), static_cast<int>(k), cp};
  Search().Train(clustering, n, rows);
  return std::move(clustering.centroids);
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

}  // namespace irs
