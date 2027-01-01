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

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <span>
#include <vector>

#include "iresearch/formats/ivf/build_backend_cpu.hpp"
#include "iresearch/formats/ivf/clustering.hpp"
#include "iresearch/formats/ivf/cuda/flat_search.hpp"
#include "iresearch/formats/ivf/cuda/rotation.hpp"
#include "iresearch/formats/ivf/kmeans.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/debug/fault_points.hpp"
#include "iresearch/utils/log/log.hpp"

namespace irs {
namespace {

class CudaTrainerStrategy final : public IvfTrainer {
 public:
  explicit CudaTrainerStrategy(const IvfTrain& stage)
    : _d{stage.d}, _search{stage.d} {}

  IvfClusters Train(std::span<const float> rows, uint32_t k, uint32_t niter,
                    uint32_t seed) final {
    const size_t n = rows.size() / _d;
    k = static_cast<uint32_t>(std::min<size_t>(k, n));
    SDB_ASSERT(k != 0);
    auto params = MakeKMeansParams(niter, /*nredo=*/1, seed, n, k);
    params.spherical = true;
    params.inner_product = true;
    _search.LoadSample(rows.data(), n);
    IvfClusters clusters{
      .centroids = TrainLloyd(rows.data(), n, _d, k, params, &_search),
    };
    SDB_IF_FAILURE("irs::CudaTrainerStrategy::Train") {
      throw cuda::CudaException{"training: intentional debug error"};
    }
    _search.LoadCentroids(clusters.centroids.data(),
                          clusters.centroids.size() / _d);
    _search.AssignSample(clusters.assigned);
    _search.UnloadSample();
    return clusters;
  }

 private:
  uint32_t _d;
  cuda::FlatSearch _search;
};

class CudaAssignerStrategy final : public IvfAssigner {
 public:
  explicit CudaAssignerStrategy(const IvfAssign& stage)
    : _d{stage.d}, _search{stage.d} {
    _search.LoadCentroids(stage.centroids.data(), stage.centroids.size() / _d);
  }

  void Assign(std::span<const float> rows, std::vector<uint32_t>& out) final {
    SDB_IF_FAILURE("irs::CudaAssignerStrategy::Assign") {
      throw cuda::CudaException{"assigning vectors: intentional debug error"};
    }
    _search.AssignRows(rows.data(), rows.size() / _d, out);
  }

 private:
  uint32_t _d;
  cuda::FlatSearch _search;
};

class CudaRotationEncoderStrategy final : public IvfEncoder {
 public:
  explicit CudaRotationEncoderStrategy(const IvfEncode& stage)
    : _qw{*stage.qw}, _rotation{stage.d, _qw.Rotation()} {}

  void Encode(duckdb::WriteStream& out, const float* rows, size_t n) final {
    SDB_IF_FAILURE("irs::CudaRotationEncoderStrategy::Encode") {
      throw cuda::CudaException{"rotating vectors: intentional debug error"};
    }
    _qw.EncodeRotated(out, _rotation.Apply(n, rows), n);
  }

 private:
  QuantizerWriter& _qw;
  cuda::HostRotation _rotation;
};

}  // namespace

////////////////////////////////////////////////////////////////////////////////

bool CudaIvfBuildBackend::Available() {
  static const bool kAvailable = [] {
    int count = 0;
    const auto status = cudaGetDeviceCount(&count);
    if (status != cudaSuccess) {
      cudaGetLastError();
      SDB_INFO(IRESEARCH,
               "IVF builds run on the CPU: ", cudaGetErrorString(status));
      return false;
    }
    return count > 0;
  }();
  return kAvailable;
}

std::unique_ptr<IvfTrainer> CudaIvfBuildBackend::Make(const IvfTrain& stage) {
  SDB_ASSERT(stage.metric == VectorMetric::InnerProduct);
  return std::make_unique<CudaTrainerStrategy>(stage);
}

std::unique_ptr<IvfAssigner> CudaIvfBuildBackend::Make(const IvfAssign& stage) {
  SDB_ASSERT(stage.metric == VectorMetric::InnerProduct);
  if (stage.centroids.size() <= stage.d) {
    return CpuIvfBuildBackend{}.Make(stage);
  }
  return std::make_unique<CudaAssignerStrategy>(stage);
}

std::unique_ptr<IvfEncoder> CudaIvfBuildBackend::Make(const IvfEncode& stage) {
  if (!stage.qw->Rotation()) {
    return CpuIvfBuildBackend{}.Make(stage);
  }
  return std::make_unique<CudaRotationEncoderStrategy>(stage);
}

}  // namespace irs
