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

#include "iresearch/formats/ivf/device_cuda.hpp"

#include <absl/cleanup/cleanup.h>
#include <cublas_v2.h>
#include <cuda_runtime_api.h>
#include <faiss/Clustering.h>
#include <faiss/gpu/GpuIndexFlat.h>
#include <faiss/gpu/GpuResources.h>
#include <faiss/gpu/StandardGpuResources.h>
#include <faiss/gpu/utils/DeviceUtils.h>

#include <algorithm>
#include <duckdb/common/vector_size.hpp>
#include <memory>
#include <string_view>
#include <vector>

#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"

namespace irs {
namespace {

constexpr int kDevice = 0;
constexpr size_t kMiB = size_t{1} << 20;
constexpr size_t kSearchTempMemory = 64 * kMiB;
constexpr size_t kSearchPinnedMemory = 16 * kMiB;
constexpr size_t kSampleFreeMemoryShare = 2;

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

struct CudaFree {
  void operator()(float* data) const noexcept {
    faiss::gpu::DeviceScope scope{kDevice};
    cudaFree(data);
  }
};

using DeviceRows = std::unique_ptr<float, CudaFree>;

DeviceRows AllocateLargeSample(size_t bytes) {
  size_t free = 0;
  size_t total = 0;
  CheckCuda(cudaMemGetInfo(&free, &total), "reading free device memory");
  if (bytes > free / kSampleFreeMemoryShare) {
    return {};
  }
  void* data = nullptr;
  const auto status = cudaMalloc(&data, bytes);
  if (status == cudaErrorMemoryAllocation) {
    cudaGetLastError();
    return {};
  }
  CheckCuda(status, "allocating the training sample");
  return DeviceRows{static_cast<float*>(data)};
}

}  // namespace

class CudaIvfDevice::Search final : public faiss::gpu::GpuIndexFlatIP {
 public:
  explicit Search(uint32_t d)
    : Search{d, MakeResources(kSearchTempMemory, kSearchPinnedMemory)} {}

  void Train(faiss::Clustering& clustering, size_t n, const float* rows) {
    reset();
    _training = rows;
    _training_rows = static_cast<faiss::idx_t>(n);
    absl::Cleanup end = [&] noexcept {
      _small_sample.release();
      _large_sample.reset();
      _sample = nullptr;
      _paged = false;
      _training = nullptr;
      _training_rows = 0;
    };
    clustering.train(static_cast<faiss::idx_t>(n), rows, *this);
  }

  void Assign(size_t k, const float* centroids, size_t n, const float* rows,
              std::vector<uint32_t>& out) {
    reset();
    add(static_cast<faiss::idx_t>(k), centroids);
    _labels.resize(n);
    _distances.resize(n);
    search(static_cast<faiss::idx_t>(n), rows, 1, _distances.data(),
           _labels.data(), nullptr);
    for (size_t i = 0; i < n; ++i) {
      out[i] = _labels[i] < 0 ? 0 : static_cast<uint32_t>(_labels[i]);
    }
  }

  void search(faiss::idx_t n, const float* x, faiss::idx_t k, float* distances,
              faiss::idx_t* labels,
              const faiss::SearchParameters* params) const final {
    GpuIndexFlatIP::search(n, Vectors(n, x), k, distances, labels, params);
  }

 private:
  Search(uint32_t d, std::shared_ptr<faiss::gpu::GpuResources> resources)
    : GpuIndexFlatIP{resources, static_cast<int>(d)},
      _resources{std::move(resources)} {}

  const float* Vectors(faiss::idx_t n, const float* x) const {
    if (x != _training || n != _training_rows || n <= 0) {
      return x;
    }
    if (_sample) {
      return _sample;
    }
    if (_paged) {
      return x;
    }
    const auto bytes = static_cast<size_t>(n) * d * sizeof(float);
    const auto device = getDevice();
    faiss::gpu::DeviceScope scope{device};
    const auto stream = _resources->getDefaultStream(device);
    if (bytes >= getMinPagingSize()) {
      _large_sample = AllocateLargeSample(bytes);
      _sample = _large_sample.get();
      if (!_sample) {
        _paged = true;
        return x;
      }
    } else {
      _small_sample = _resources->allocMemoryHandle(
        {faiss::gpu::AllocType::Other, device,
         faiss::gpu::MemorySpace::Temporary, stream, bytes});
      _sample = static_cast<float*>(_small_sample.get());
    }
    CheckCuda(
      cudaMemcpyAsync(_sample, x, bytes, cudaMemcpyHostToDevice, stream),
      "uploading the training sample");
    return _sample;
  }

  std::shared_ptr<faiss::gpu::GpuResources> _resources;
  std::vector<faiss::idx_t> _labels;
  std::vector<float> _distances;
  const float* _training = nullptr;
  faiss::idx_t _training_rows = 0;
  mutable float* _sample = nullptr;
  mutable bool _paged = false;
  mutable faiss::gpu::GpuMemoryReservation _small_sample;
  mutable DeviceRows _large_sample;
};

class CudaIvfDevice::Rotation {
 public:
  Rotation(uint32_t d, const float* matrix)
    : _d{static_cast<int32_t>(d)}, _resources{MakeResources(0, 0)} {
    faiss::gpu::DeviceScope scope{kDevice};
    _stream = _resources->getDefaultStream(kDevice);
    _handle = _resources->getBlasHandle(kDevice);
    CheckBlas(cublasSetStream(_handle, _stream), "setting the rotation stream");
    CheckBlas(cublasSetMathMode(_handle, CUBLAS_PEDANTIC_MATH),
              "setting the rotation math mode");
    _matrix = Allocate(_d);
    _input = Allocate(kCapacity);
    _output = Allocate(kCapacity);
    CheckCuda(cudaMemcpyAsync(_matrix.get(), matrix, Bytes(_d),
                              cudaMemcpyHostToDevice, _stream),
              "uploading the rotation");
    CheckCuda(cudaStreamSynchronize(_stream), "uploading the rotation");
  }

  const float* Apply(size_t n, const float* rows) {
    faiss::gpu::DeviceScope scope{kDevice};
    _rotated.resize(n * static_cast<size_t>(_d));
    for (size_t off = 0; off < n;) {
      const auto count =
        static_cast<int32_t>(std::min<size_t>(kCapacity, n - off));
      Rotate(count, rows + off * _d, _rotated.data() + off * _d);
      off += static_cast<size_t>(count);
    }
    return _rotated.data();
  }

 private:
  static constexpr int32_t kCapacity = STANDARD_VECTOR_SIZE;

  void Rotate(int32_t count, const float* rows, float* out) {
    constexpr float kOne = 1.f;
    constexpr float kZero = 0.f;
    const auto bytes = Bytes(count);
    absl::Cleanup wait = [&] noexcept { cudaStreamSynchronize(_stream); };
    CheckCuda(cudaMemcpyAsync(_input.get(), rows, bytes, cudaMemcpyHostToDevice,
                              _stream),
              "uploading vectors to rotate");
    CheckBlas(cublasSgemm(_handle, CUBLAS_OP_T, CUBLAS_OP_N, _d, count, _d,
                          &kOne, static_cast<const float*>(_matrix.get()), _d,
                          static_cast<const float*>(_input.get()), _d, &kZero,
                          static_cast<float*>(_output.get()), _d),
              "rotating vectors");
    CheckCuda(cudaMemcpyAsync(out, _output.get(), bytes, cudaMemcpyDeviceToHost,
                              _stream),
              "downloading rotated vectors");
    std::move(wait).Cancel();
    CheckCuda(cudaStreamSynchronize(_stream), "rotating vectors");
  }

  size_t Bytes(int32_t rows) const noexcept {
    return static_cast<size_t>(rows) * static_cast<size_t>(_d) * sizeof(float);
  }

  faiss::gpu::GpuMemoryReservation Allocate(int32_t rows) {
    return _resources->allocMemoryHandle({faiss::gpu::AllocType::Other, kDevice,
                                          faiss::gpu::MemorySpace::Device,
                                          _stream, Bytes(rows)});
  }

  int32_t _d;
  std::shared_ptr<faiss::gpu::GpuResources> _resources;
  cudaStream_t _stream = nullptr;
  cublasHandle_t _handle = nullptr;
  faiss::gpu::GpuMemoryReservation _matrix;
  faiss::gpu::GpuMemoryReservation _input;
  faiss::gpu::GpuMemoryReservation _output;
  std::vector<float> _rotated;
};

CudaIvfDevice::CudaIvfDevice(uint32_t d) : _d{d} {}

CudaIvfDevice::~CudaIvfDevice() = default;

bool CudaIvfDevice::Available() {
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

CudaIvfDevice::Search& CudaIvfDevice::GetSearch() {
  if (!_search) {
    _search = std::make_unique<Search>(_d);
  }
  return *_search;
}

std::vector<float> CudaIvfDevice::TrainKMeans(const float* rows, size_t n,
                                              size_t d, size_t k,
                                              const KMeansParams& params) {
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
  GetSearch().Train(clustering, n, rows);
  return std::move(clustering.centroids);
}

void CudaIvfDevice::AssignNearest(VectorMetric metric,
                                  std::span<const float> centroids, size_t d,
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
  GetSearch().Assign(k, centroids.data(), n, rows.data(), out);
}

void CudaIvfDevice::Encode(QuantizerWriter& qw, duckdb::WriteStream& out,
                           const float* rows, size_t n) {
  const float* matrix = qw.Rotation();
  if (!matrix) {
    qw.Encode(out, rows, n);
    return;
  }
  if (!_rotation) {
    _rotation = std::make_unique<Rotation>(_d, matrix);
  }
  qw.EncodeRotated(out, _rotation->Apply(n, rows), n);
}

}  // namespace irs
