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

#include "iresearch/formats/ivf/clustering.hpp"

#include <absl/algorithm/container.h>
#include <faiss/Clustering.h>
#include <faiss/SuperKMeans.h>
#include <faiss/utils/distances.h>
#include <faiss/utils/random.h>
#include <faiss/utils/utils.h>

#include <algorithm>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <limits>

#include "iresearch/formats/ivf/ivf_reader.hpp"
#include "iresearch/types.hpp"
#include "iresearch/utils/dispatch.hpp"

extern "C" {

int ssyrk_(const char* uplo, const char* trans, const int* n, const int* k,
           const float* alpha, const float* a, const int* lda,
           const float* beta, float* c, const int* ldc);

int ssyevd_(const char* jobz, const char* uplo, const int* n, float* a,
            const int* lda, float* w, float* work, const int* lwork, int* iwork,
            const int* liwork, int* info);

int sgemm_(const char* transa, const char* transb, const int* m, const int* n,
           const int* k, const float* alpha, const float* a, const int* lda,
           const float* b, const int* ldb, const float* beta, float* c,
           const int* ldc);

int sgemv_(const char* trans, const int* m, const int* n, const float* alpha,
           const float* a, const int* lda, const float* x, const int* incx,
           const float* beta, float* y, const int* incy);
}

namespace irs {
namespace {

constexpr uint32_t kSuperKMeansMinD = 32;
constexpr uint32_t kSuperKMeansMinK = 512;
constexpr uint32_t kSuperKMeansSphericalMinK = 4096;

void ConfigureClusteringParams(faiss::ClusteringParameters& cp, uint32_t niter,
                               uint32_t nredo, uint32_t seed, size_t n,
                               uint32_t k) {
  cp.niter = static_cast<int>(niter);
  cp.nredo = static_cast<int>(nredo);
  cp.seed = static_cast<int>(seed);
  cp.min_points_per_centroid = 1;
  cp.max_points_per_centroid = std::max<int>(cp.max_points_per_centroid,
                                             static_cast<int>((n + k - 1) / k));
  cp.check_input_data_for_NaNs = false;
}

void RunSuperKMeans(TrackedAllocator<> alloc, const float* data, size_t n,
                    uint32_t k, uint32_t d, uint32_t seed, uint32_t niter,
                    uint32_t nredo, const float* rotation, float* out) {
  faiss::SuperKMeansParameters cp;
  ConfigureClusteringParams(cp, niter, nredo, seed, n, k);
  cp.rotation = rotation;
  cp.allocator = ClusteringMemory(alloc);
  faiss::SuperKMeans kmeans(static_cast<int>(d), static_cast<int>(k), cp);
  kmeans.centroids_out = out;
  kmeans.train(static_cast<faiss::idx_t>(n), data);
}

void RunLloyd(TrackedAllocator<> alloc, const float* data, size_t n, uint32_t k,
              uint32_t d, uint32_t seed, uint32_t niter, uint32_t nredo,
              bool spherical, float* out) {
  faiss::ClusteringParameters cp;
  ConfigureClusteringParams(cp, niter, nredo, seed, n, k);
  cp.spherical = spherical;
  cp.allocator = ClusteringMemory(alloc);
  faiss::Clustering clus(static_cast<int>(d), static_cast<int>(k), cp);
  clus.centroids_out = out;
  TrackedFlatIndex index{
    alloc, d, spherical ? faiss::METRIC_INNER_PRODUCT : faiss::METRIC_L2};
  clus.train(static_cast<faiss::idx_t>(n), data, index);
}

bool SuperKMeansGate(uint32_t d, uint32_t k, uint32_t min_k) {
  return d >= kSuperKMeansMinD && k >= min_k;
}

}  // namespace

faiss::MemoryAllocator ClusteringMemory(TrackedAllocator<> alloc) noexcept {
  return {
    .allocate = [](void* opaque, size_t size) -> void* {
      return TrackedAllocator<std::byte>{BudgetRef::FromOpaque(opaque)}
        .allocate(size);
    },
    .deallocate =
      [](void* opaque, void* p, size_t size) {
        TrackedAllocator<std::byte>{BudgetRef::FromOpaque(opaque)}.deallocate(
          static_cast<std::byte*>(p), size);
      },
    .opaque = alloc.Budget().Opaque(),
  };
}

TrackedFlatIndex::TrackedFlatIndex(TrackedAllocator<> alloc, size_t d,
                                   faiss::MetricType metric)
  : faiss::Index{static_cast<faiss::idx_t>(d), metric}, _vectors{alloc} {
  SDB_ASSERT(metric == faiss::METRIC_L2 ||
             metric == faiss::METRIC_INNER_PRODUCT);
}

void TrackedFlatIndex::add(faiss::idx_t n, const float* x) {
  _vectors.insert(_vectors.end(), x, x + n * d);
  ntotal += n;
}

void TrackedFlatIndex::search(faiss::idx_t n, const float* x, faiss::idx_t k,
                              float* distances, faiss::idx_t* labels,
                              const faiss::SearchParameters* params) const {
  const faiss::IDSelector* sel = params ? params->sel : nullptr;
  const faiss::MemoryAllocator* memory = params ? params->allocator : nullptr;
  if (metric_type == faiss::METRIC_INNER_PRODUCT) {
    faiss::knn_inner_product(x, _vectors.data(), d, n, ntotal, k, distances,
                             labels, sel, memory);
  } else {
    faiss::knn_L2sqr(x, _vectors.data(), d, n, ntotal, k, distances, labels,
                     nullptr, sel, memory);
  }
}

void TrackedFlatIndex::reset() {
  _vectors.clear();
  ntotal = 0;
}

bool UsesSuperKMeans(VectorMetric metric, size_t n, uint32_t k, uint32_t d,
                     ClusteringAlgo algo) {
  if (n == 0 || k == 0) {
    return false;
  }
  if (algo != ClusteringAlgo::Auto) {
    return algo == ClusteringAlgo::FlatSuperKMeans;
  }
  k = static_cast<uint32_t>(std::min<size_t>(k, n));
  if (VectorMetricIsAngular(metric)) {
    return metric == VectorMetric::Cosine &&
           SuperKMeansGate(d, k, kSuperKMeansSphericalMinK);
  }
  return SuperKMeansGate(d, k, kSuperKMeansMinK);
}

TrackedVector<float> MakeRotation(TrackedAllocator<> alloc, uint32_t d,
                                  uint32_t seed) {
  TrackedVector<float> rotation(size_t{d} * d, alloc);
  faiss::float_randn(rotation.data(), rotation.size(), static_cast<int>(seed));
  const auto memory = ClusteringMemory(alloc);
  faiss::matrix_qr(static_cast<int>(d), static_cast<int>(d), rotation.data(),
                   &memory);
  return rotation;
}

TrackedVector<float> TrainPcaRotation(TrackedAllocator<> alloc,
                                      TrackedAllocator<> out, const float* data,
                                      size_t n, uint32_t d) {
  SDB_ASSERT(d);
  SDB_ASSERT(n != 0);
  const auto dim = static_cast<int>(d);
  TrackedVector<double> mean(d, alloc);
  for (size_t i = 0; i < n; ++i) {
    for (uint32_t j = 0; j < d; ++j) {
      mean[j] += data[i * d + j];
    }
  }
  const double inv_n = 1.0 / static_cast<double>(n);
  for (auto& m : mean) {
    m *= inv_n;
  }
  TrackedVector<float> cov(size_t{d} * d, alloc);
  const int rows = static_cast<int>(n);
  const auto alpha = static_cast<float>(inv_n);
  const float beta = 0.f;
  ssyrk_("U", "N", &dim, &rows, &alpha, data, &dim, &beta, cov.data(), &dim);
  for (uint32_t c = 0; c < d; ++c) {
    for (uint32_t r = 0; r <= c; ++r) {
      cov[size_t{c} * d + r] -= static_cast<float>(mean[r] * mean[c]);
    }
  }
  TrackedVector<float> eigenvalues(d, alloc);
  int info = 0;
  int lwork = 1 + 6 * dim + 2 * dim * dim;
  int liwork = 3 + 5 * dim;
  TrackedVector<float> work(static_cast<size_t>(lwork), alloc);
  TrackedVector<int> iwork(static_cast<size_t>(liwork), alloc);
  ssyevd_("V", "U", &dim, cov.data(), &dim, eigenvalues.data(), work.data(),
          &lwork, iwork.data(), &liwork, &info);
  SDB_ENSURE(info == 0, "ssyevd failed: ", info);
  TrackedVector<float> rotation(size_t{d} * d, out);
  for (uint32_t i = 0; i < d; ++i) {
    std::copy_n(cov.data() + size_t{d - 1 - i} * d, d,
                rotation.data() + size_t{i} * d);
  }
  return rotation;
}

void RotateVector(const float* rotation, const float* in, float* out,
                  uint32_t d) {
  for (uint32_t i = 0; i < d; ++i) {
    out[i] = duckdb::InnerProductOp::Operation(rotation + size_t{i} * d, in, d);
  }
}

void ApplyRotation(std::span<const float> rotation, uint32_t d, const float* in,
                   size_t n, float* out) {
  SDB_ASSERT(rotation.size() == size_t{d} * d);
  SDB_ASSERT(n != 0);
  const int dim = static_cast<int>(d);
  const int rows = static_cast<int>(n);
  const float one = 1.f;
  const float zero = 0.f;
  if (n == 1) {
    const int inc = 1;
    sgemv_("Transposed", &dim, &dim, &one, rotation.data(), &dim, in, &inc,
           &zero, out, &inc);
    return;
  }
  sgemm_("Transposed", "Not transposed", &dim, &rows, &dim, &one,
         rotation.data(), &dim, in, &dim, &zero, out, &dim);
}

void NormalizeRows(float* data, size_t n, uint32_t d) {
  for (size_t i = 0; i < n; ++i) {
    float* row = data + i * d;
    duckdb::L2NormalizeOp::Operation(row, row, d);
  }
}

namespace {

auto TrainablePredicate(size_t d) {
  const float bound = std::sqrt(std::numeric_limits<float>::max() /
                                (4.f * static_cast<float>(d)));
  return [bound, d](const float* row) {
    return absl::c_all_of(std::span{row, d},
                          [&](float x) { return std::abs(x) <= bound; });
  };
}

}  // namespace

std::span<const float> TrainableRows(std::span<const float> rows, size_t d,
                                     TrackedVector<float>& kept) {
  const auto trainable = TrainablePredicate(d);
  const size_t n = rows.size() / d;
  size_t i = 0;
  while (i != n && trainable(rows.data() + i * d)) {
    ++i;
  }
  if (i == n) {
    return rows;
  }
  kept.assign(rows.begin(), rows.begin() + static_cast<ptrdiff_t>(i * d));
  for (++i; i != n; ++i) {
    if (const float* row = rows.data() + i * d; trainable(row)) {
      kept.insert(kept.end(), row, row + d);
    }
  }
  if (kept.empty()) {
    kept.assign(d, 0.f);
  }
  return kept;
}

void KeepTrainableRows(TrackedVector<float>& rows, size_t d) {
  const auto trainable = TrainablePredicate(d);
  const size_t n = rows.size() / d;
  size_t kept = 0;
  for (size_t i = 0; i != n; ++i) {
    const float* row = rows.data() + i * d;
    if (!trainable(row)) {
      continue;
    }
    if (kept != i) {
      std::copy_n(row, d, rows.data() + kept * d);
    }
    ++kept;
  }
  rows.resize(kept * d);
  if (kept == 0 && n != 0) {
    rows.assign(d, 0.f);
  }
}

size_t TrainCentroidsInto(TrackedAllocator<> alloc, VectorMetric metric,
                          const float* data, size_t n, uint32_t k, uint32_t d,
                          uint32_t seed, uint32_t niter, uint32_t nredo,
                          ClusteringAlgo algo, const float* rotation,
                          std::span<float> out) {
  if (n == 0 || k == 0) {
    return 0;
  }
  const bool use_skm = UsesSuperKMeans(metric, n, k, d, algo);
  k = static_cast<uint32_t>(std::min<size_t>(k, n));
  SDB_ASSERT(out.size() >= size_t{k} * d);
  const bool angular = VectorMetricIsAngular(metric);
  if (!use_skm) {
    RunLloyd(alloc, data, n, k, d, seed, niter, nredo,
             /*spherical=*/angular, out.data());
    return k;
  }
  RunSuperKMeans(alloc, data, n, k, d, seed, niter, nredo, rotation,
                 out.data());
  if (angular) {
    NormalizeRows(out.data(), k, d);
  }
  return k;
}

TrainedCentroids TrainCentroids(TrackedAllocator<> alloc, VectorMetric metric,
                                const float* data, size_t n, uint32_t k,
                                uint32_t d, uint32_t seed, uint32_t niter,
                                uint32_t nredo, ClusteringAlgo algo,
                                const float* rotation) {
  TrainedCentroids centroids{
    faiss::detail::MemoryStlAllocator<float>{ClusteringMemory(alloc)}};
  if (n == 0 || k == 0) {
    return centroids;
  }
  centroids.resize(std::min<size_t>(k, n) * d);
  TrainCentroidsInto(alloc, metric, data, n, k, d, seed, niter, nredo, algo,
                     rotation, centroids);
  return centroids;
}

namespace {

template<VectorMetric Metric>
uint32_t NearestCentroidT(const float* v, const float* centroids, uint32_t k,
                          uint32_t d) noexcept {
  uint32_t best = 0;
  float best_score = -std::numeric_limits<float>::max();
  for (uint32_t s = 0; s < k; ++s) {
    const float score =
      ComputeDistance<Metric>(v, centroids + static_cast<size_t>(s) * d, d);
    if (score > best_score) {
      best_score = score;
      best = s;
    }
  }
  return best;
}

template<VectorMetric Metric>
void AssignNearestT(const float* data, size_t n, const float* centroids,
                    uint32_t k, uint32_t d, TrackedVector<uint32_t>& out) {
  const size_t base = out.size();
  out.resize(base + n);
  if (n == 0) {
    return;
  }
  if (Metric == VectorMetric::L1 || k == 0) {
    for (size_t i = 0; i < n; ++i) {
      out[base + i] = NearestCentroidT<Metric>(data + i * d, centroids, k, d);
    }
  } else {
    TrackedVector<int64_t> indexes(n, out.get_allocator());
    TrackedVector<float> distances(n, out.get_allocator());
    const auto memory =
      ClusteringMemory(TrackedAllocator<>{out.get_allocator()});
    if constexpr (Metric == VectorMetric::InnerProduct ||
                  Metric == VectorMetric::Cosine) {
      faiss::knn_inner_product(data, centroids, d, n, k, 1, distances.data(),
                               indexes.data(), nullptr, &memory);
    } else {
      faiss::knn_L2sqr(data, centroids, d, n, k, 1, distances.data(),
                       indexes.data(), nullptr, nullptr, &memory);
    }
    for (size_t i = 0; i < n; ++i) {
      out[base + i] = indexes[i] < 0 ? 0 : static_cast<uint32_t>(indexes[i]);
    }
  }
}

void AssignNearest(VectorMetric metric, const float* data, size_t n,
                   const float* centroids, uint32_t k, uint32_t d,
                   TrackedVector<uint32_t>& out) {
  Resolve(metric, [&]<VectorMetric Metric>() {
    AssignNearestT<Metric>(data, n, centroids, k, d, out);
  });
}

}  // namespace

void AssignNearestGrouped(TrackedAllocator<> alloc, VectorMetric metric,
                          std::span<const float> centroids, size_t d,
                          std::span<float> data, std::span<size_t> ids,
                          std::span<size_t> perm,
                          std::span<std::span<const float>> gathered) {
  const size_t n = data.size() / d;
  const size_t k = centroids.size() / d;
  SDB_ASSERT(ids.size() * d == data.size());
  SDB_ASSERT(perm.empty() || perm.size() == n);
  SDB_ASSERT(gathered.empty() || gathered.size() == n);
  if (n == 0 || k == 0) {
    std::fill(ids.begin(), ids.end(), 0);
    return;
  }
  TrackedVector<uint32_t> assign{alloc};
  AssignNearest(metric, data.data(), n, centroids.data(),
                static_cast<uint32_t>(k), static_cast<uint32_t>(d), assign);

  TrackedVector<size_t> cursor(k, 0, alloc);
  for (const uint32_t a : assign) {
    ++cursor[a];
  }
  std::exclusive_scan(cursor.begin(), cursor.end(), cursor.begin(), size_t{0});

  TrackedVector<size_t> pos(n, alloc);
  for (size_t i = 0; i < n; ++i) {
    pos[i] = cursor[assign[i]]++;
  }

  TrackedVector<size_t> old_perm{alloc};
  if (!perm.empty()) {
    old_perm.assign(perm.begin(), perm.end());
  }
  for (size_t i = 0; i < n; ++i) {
    const uint32_t bucket = assign[i];
    const size_t p = pos[i];
    ids[p] = bucket;
    if (!perm.empty()) {
      perm[p] = old_perm[i];
    }
    if (!gathered.empty()) {
      gathered[p] = centroids.subspan(static_cast<size_t>(bucket) * d, d);
    }
  }

  const size_t row_bytes = d * sizeof(float);
  TrackedVector<uint8_t> moved(n, 0, alloc);
  TrackedVector<float> hold(d, alloc);
  TrackedVector<float> spill(d, alloc);
  for (size_t i = 0; i < n; ++i) {
    if (moved[i] != 0) {
      continue;
    }
    if (pos[i] == i) {
      moved[i] = 1;
      continue;
    }
    std::memcpy(hold.data(), data.data() + i * d, row_bytes);
    size_t j = i;
    do {
      const size_t t = pos[j];
      std::memcpy(spill.data(), data.data() + t * d, row_bytes);
      std::memcpy(data.data() + t * d, hold.data(), row_bytes);
      hold.swap(spill);
      moved[t] = 1;
      j = t;
    } while (j != i);
  }
}

}  // namespace irs
