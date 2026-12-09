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
#include <faiss/gpu/utils/DeviceUtils.h>

#include "iresearch/formats/ivf/ivf_reader.hpp"

namespace irs::cuda {
namespace {

constexpr size_t kMiB = size_t{1} << 20;
constexpr size_t kSearchTempMemory = 64 * kMiB;
constexpr size_t kSearchPinnedMemory = 16 * kMiB;
constexpr size_t kSampleFreeMemoryShare = 2;

faiss::MetricType FaissMetric(VectorMetric metric) {
  if (VectorMetricIsAngular(metric)) {
    return faiss::METRIC_INNER_PRODUCT;
  }
  return metric == VectorMetric::L1 ? faiss::METRIC_L1 : faiss::METRIC_L2;
}

DeviceRows AllocateLargeSample(size_t bytes) {
  size_t free = 0;
  size_t total = 0;
  CheckCuda(cudaMemGetInfo(&free, &total), "reading free device memory");
  if (bytes > free / kSampleFreeMemoryShare) {
    return {};
  }
  return TryAllocate(bytes, "allocating the training sample");
}

}  // namespace

FlatSearch::FlatSearch(uint32_t d)
  : FlatSearch{d, MakeResources(kSearchTempMemory, kSearchPinnedMemory)} {}

FlatSearch::FlatSearch(uint32_t d,
                       std::shared_ptr<faiss::gpu::GpuResources> resources)
  : GpuIndexFlat{resources, static_cast<int>(d), faiss::METRIC_L2},
    _resources{std::move(resources)} {}

void FlatSearch::Train(faiss::Clustering& clustering, size_t n,
                       const float* rows) {
  reset();
  metric_type =
    clustering.spherical ? faiss::METRIC_INNER_PRODUCT : faiss::METRIC_L2;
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

void FlatSearch::Assign(VectorMetric metric, size_t k, const float* centroids,
                        size_t n, const float* rows,
                        std::vector<uint32_t>& out) {
  reset();
  metric_type = FaissMetric(metric);
  add(static_cast<faiss::idx_t>(k), centroids);
  _labels.resize(n);
  _distances.resize(n);
  search(static_cast<faiss::idx_t>(n), rows, 1, _distances.data(),
         _labels.data(), nullptr);
  for (size_t i = 0; i < n; ++i) {
    out[i] = _labels[i] < 0 ? 0 : static_cast<uint32_t>(_labels[i]);
  }
}

void FlatSearch::search(faiss::idx_t n, const float* x, faiss::idx_t k,
                        float* distances, faiss::idx_t* labels,
                        const faiss::SearchParameters* params) const {
  GpuIndexFlat::search(n, Vectors(n, x), k, distances, labels, params);
}

const float* FlatSearch::Vectors(faiss::idx_t n, const float* x) const {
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
      {faiss::gpu::AllocType::Other, device, faiss::gpu::MemorySpace::Temporary,
       stream, bytes});
    _sample = static_cast<float*>(_small_sample.get());
  }
  CheckCuda(cudaMemcpyAsync(_sample, x, bytes, cudaMemcpyHostToDevice, stream),
            "uploading the training sample");
  return _sample;
}

}  // namespace irs::cuda
