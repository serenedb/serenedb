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

#include <absl/algorithm/container.h>
#include <absl/cleanup/cleanup.h>
#include <cuda_runtime_api.h>

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <span>
#include <utility>
#include <vector>

#include "iresearch/formats/ivf/build_backend_cpu.hpp"
#include "iresearch/formats/ivf/centroids.hpp"
#include "iresearch/formats/ivf/clustering.hpp"
#include "iresearch/formats/ivf/cuda/flat_search.hpp"
#include "iresearch/formats/ivf/cuda/panorama_packer.hpp"
#include "iresearch/formats/ivf/cuda/payload_loader.hpp"
#include "iresearch/formats/ivf/cuda/tree_search.hpp"
#include "iresearch/formats/ivf/cuda/vector_cache.hpp"
#include "iresearch/formats/ivf/kmeans.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/debug/fault_points.hpp"
#include "iresearch/utils/log/log.hpp"

namespace irs {
namespace {

class CudaTrainerStrategy final : public IvfTrainer {
 public:
  explicit CudaTrainerStrategy(const IvfTrain& stage)
    : _d{stage.d}, _context{CUBLAS_DEFAULT_MATH}, _search{_context, stage.d} {}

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
  cuda::Context _context;
  cuda::FlatSearch _search;
};

class CudaAssignerStrategy final : public IvfAssigner {
 public:
  CudaAssignerStrategy(const IvfAssign& stage, cuda::VectorCache& cache)
    : _d{stage.d},
      _cache{cache},
      _search{stage.tree->Nodes(), stage.d},
      _buffer{cuda::TryRegister(stage.buffer)} {
    _cache = cuda::VectorCache{stage.max_rows, _d};
  }

  AssignedCentroids Assign(
    std::span<float> rows,
    std::span<std::span<const float>> centroids_out) final {
    SDB_ASSERT(centroids_out.empty());
    absl::Cleanup drop_cache = [&] noexcept { _cache = {}; };
    SDB_IF_FAILURE("irs::CudaAssignerStrategy::Assign") {
      throw cuda::CudaException{"assigning vectors: intentional debug error"};
    }
    const size_t n = rows.size() / _d;
    _search.Assign(rows.data(), n, _cache.Append(n), _clusters);
    std::move(drop_cache).Cancel();
    AssignedCentroids assigned{
      .ids = {_clusters.begin(), _clusters.end()},
      .perm = std::vector<size_t>(n),
    };
    absl::c_iota(assigned.perm, size_t{0});
    return assigned;
  }

 private:
  uint32_t _d;
  cuda::VectorCache& _cache;
  cuda::TreeSearch _search;
  cuda::RegisteredBuffer _buffer;
  std::vector<uint32_t> _clusters;
};

class CudaGatherEncoderStrategy final : public IvfEncoder {
 public:
  CudaGatherEncoderStrategy(const IvfEncode& stage, cuda::VectorCache cache)
    : _d{stage.d},
      _qw{*stage.qw},
      _context{CUBLAS_DEFAULT_MATH},
      _loader{_context, stage, std::move(cache)},
      _rows(size_t{cuda::kPayloadBatch} * _d) {}

  void Encode(duckdb::WriteStream& out, size_t first, size_t n) final {
    cuda::CheckCuda(
      cudaMemcpyAsync(
        _rows.data(), _loader.Load(first, static_cast<uint32_t>(n)),
        n * _d * sizeof(float), cudaMemcpyDeviceToHost, _context.Stream()),
      "downloading cached vectors");
    _context.Synchronize("gathering cached vectors");
    _qw.Encode(out, _rows.data(), n);
  }

  void Finish(duckdb::WriteStream& out) final { _qw.Finish(out); }

 private:
  uint32_t _d;
  QuantizerWriter& _qw;
  cuda::Context _context;
  cuda::PayloadLoader _loader;
  std::vector<float> _rows;
};

class CudaPanoramaEncoderStrategy final : public IvfEncoder {
 public:
  CudaPanoramaEncoderStrategy(const IvfEncode& stage, cuda::VectorCache cache)
    : _qw{*stage.qw},
      _context{CUBLAS_PEDANTIC_MATH},
      _loader{_context, stage, std::move(cache)},
      _packer{_context, stage.d, _qw.Panorama(), _qw.Rotation()} {
    SDB_ASSERT(_qw.PendingLanes() == 0);
  }

  void Encode(duckdb::WriteStream& out, size_t first, size_t n) final {
    SDB_IF_FAILURE("irs::CudaPanoramaEncoderStrategy::Encode") {
      if (_packer.Pending() != 0) {
        throw cuda::CudaException{"packing vectors: intentional debug error"};
      }
    }
    const auto count = static_cast<uint32_t>(n);
    const auto payload = _packer.Pack(_loader.Load(first, count), count);
    _qw.WritePacked(out, payload, _packer.Pending());
  }

  void Finish(duckdb::WriteStream& out) final {
    _qw.WritePacked(out, _packer.Finish(), _packer.Pending());
  }

 private:
  QuantizerWriter& _qw;
  cuda::Context _context;
  cuda::PayloadLoader _loader;
  cuda::PanoramaPacker _packer;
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
  if (stage.tree->NumClusters() <= 1) {
    return CpuIvfBuildBackend{}.Make(stage);
  }
  return std::make_unique<CudaAssignerStrategy>(stage, _cache);
}

std::unique_ptr<IvfEncoder> CudaIvfBuildBackend::Make(const IvfEncode& stage) {
  auto cache = std::exchange(_cache, {});
  if (cache.Size() != stage.assign_order.size()) {
    cache = {};
  }
  if (stage.qw->Rotation()) {
    return std::make_unique<CudaPanoramaEncoderStrategy>(stage,
                                                         std::move(cache));
  }
  if (cache.Size() != 0) {
    return std::make_unique<CudaGatherEncoderStrategy>(stage, std::move(cache));
  }
  return CpuIvfBuildBackend{}.Make(stage);
}

}  // namespace irs
