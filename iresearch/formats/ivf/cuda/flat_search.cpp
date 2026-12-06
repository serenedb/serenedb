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

#include "iresearch/formats/ivf/cuda/flat_search.hpp"

#include <absl/cleanup/cleanup.h>

#include <algorithm>
#include <utility>

#include "iresearch/formats/ivf/cuda/kernels/select_best.hpp"
#include "iresearch/utils/debug/fault_points.hpp"

namespace irs::cuda {
namespace {

constexpr size_t kMaxTileCols = 4096;
constexpr size_t kScoreFloats = size_t{16} << 20;
constexpr size_t kStagingFloats = size_t{16} << 20;
constexpr size_t kSampleFreeMemoryShare = 2;

}  // namespace

FlatSearch::FlatSearch(uint32_t d) : _d{d}, _context{CUBLAS_DEFAULT_MATH} {}

void FlatSearch::LoadSample(const float* rows, size_t n) {
  UnloadSample();
  _rows = rows;
  _n = n;
  const size_t bytes = n * _d * sizeof(float);
  size_t free = 0;
  size_t total = 0;
  CheckCuda(cudaMemGetInfo(&free, &total), "reading free device memory");
  if (bytes > free / kSampleFreeMemoryShare) {
    return;
  }
  _sample = TryAllocateDevice<float>(n * _d, "allocating the training sample");
  if (!_sample) {
    return;
  }
  CheckCuda(cudaMemcpyAsync(_sample.get(), rows, bytes, cudaMemcpyHostToDevice,
                            _context.Stream()),
            "uploading the training sample");
}

void FlatSearch::UnloadSample() noexcept {
  _sample.reset();
  _rows = nullptr;
  _n = 0;
}

void FlatSearch::LoadCentroids(const float* centroids, size_t k) {
  const size_t count = k * _d;
  CheckCuda(cudaMemcpyAsync(_centroids.Reserve(count, "allocating centroids"),
                            centroids, count * sizeof(float),
                            cudaMemcpyHostToDevice, _context.Stream()),
            "uploading centroids");
  _k = k;
}

void FlatSearch::Assign(const float* centroids, size_t k, float* dis,
                        int64_t* ids) {
  absl::Cleanup wait = [&] noexcept {
    cudaStreamSynchronize(_context.Stream());
  };
  LoadCentroids(centroids, k);
  Search(_rows, _sample.get(), _n);
  _ids.resize(_n);
  const auto stream = _context.Stream();
  CheckCuda(cudaMemcpyAsync(dis, _best.get(), _n * sizeof(float),
                            cudaMemcpyDeviceToHost, stream),
            "downloading distances");
  SDB_IF_FAILURE("irs::cuda::FlatSearch::Assign") {
    throw CudaException{
      "assigning the training sample: intentional debug error"};
  }
  CheckCuda(cudaMemcpyAsync(_ids.data(), _best_id.get(), _n * sizeof(uint32_t),
                            cudaMemcpyDeviceToHost, stream),
            "downloading assignments");
  std::move(wait).Cancel();
  _context.Synchronize("assigning the training sample");
  std::copy_n(_ids.data(), _n, ids);
}

void FlatSearch::AssignSample(std::vector<uint32_t>& out) {
  SearchAndDownload(_rows, _sample.get(), _n, out);
}

void FlatSearch::AssignRows(const float* rows, size_t n, float* cached,
                            std::vector<uint32_t>& out) {
  if (cached) {
    CheckCuda(cudaMemcpyAsync(cached, rows, n * _d * sizeof(float),
                              cudaMemcpyHostToDevice, _context.Stream()),
              "caching vectors");
  }
  SearchAndDownload(rows, cached, n, out);
}

////////////////////////////////////////////////////////////////////////////////

void FlatSearch::SearchAndDownload(const float* host_rows,
                                   const float* device_rows, size_t n,
                                   std::vector<uint32_t>& out) {
  absl::Cleanup wait = [&] noexcept {
    cudaStreamSynchronize(_context.Stream());
  };
  Search(host_rows, device_rows, n);
  out.resize(n);
  CheckCuda(cudaMemcpyAsync(out.data(), _best_id.get(), n * sizeof(uint32_t),
                            cudaMemcpyDeviceToHost, _context.Stream()),
            "downloading assignments");
  SDB_IF_FAILURE("irs::cuda::FlatSearch::AssignRows") {
    throw CudaException{"assigning vectors: intentional debug error"};
  }
  std::move(wait).Cancel();
  _context.Synchronize("assigning vectors");
}

void FlatSearch::Search(const float* host_rows, const float* device_rows,
                        size_t n) {
  constexpr float kOne = 1.f;
  constexpr float kZero = 0.f;
  const size_t cols = std::min(_k, kMaxTileCols);
  const size_t rows = std::max<size_t>(
    1, std::min({n, kScoreFloats / cols, kStagingFloats / _d}));
  const auto d = static_cast<int>(_d);
  const auto stream = _context.Stream();
  float* scores = _scores.Reserve(rows * cols, "allocating scores");
  float* staging =
    device_rows ? nullptr : _staging.Reserve(rows * _d, "allocating vectors");
  float* best = _best.Reserve(n, "allocating best scores");
  uint32_t* best_id = _best_id.Reserve(n, "allocating assignments");
  const float* centroids = _centroids.get();
  for (size_t r0 = 0; r0 < n; r0 += rows) {
    const size_t tile_rows = std::min(rows, n - r0);
    const float* tile = staging;
    if (device_rows) {
      tile = device_rows + r0 * _d;
    } else {
      CheckCuda(cudaMemcpyAsync(staging, host_rows + r0 * _d,
                                tile_rows * _d * sizeof(float),
                                cudaMemcpyHostToDevice, stream),
                "uploading vectors");
    }
    for (size_t c0 = 0; c0 < _k; c0 += cols) {
      const size_t tile_cols = std::min(cols, _k - c0);
      CheckBlas(
        cublasSgemm(_context.Blas(), CUBLAS_OP_T, CUBLAS_OP_N,
                    static_cast<int>(tile_cols), static_cast<int>(tile_rows), d,
                    &kOne, centroids + c0 * _d, d, tile, d, &kZero, scores,
                    static_cast<int>(tile_cols)),
        "scoring centroids");
      SelectBest(scores, static_cast<uint32_t>(tile_rows),
                 static_cast<uint32_t>(tile_cols), static_cast<uint32_t>(c0),
                 best + r0, best_id + r0, stream);
      CheckCuda(cudaGetLastError(), "selecting the nearest centroids");
    }
  }
}

}  // namespace irs::cuda
