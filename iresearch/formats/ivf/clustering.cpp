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

#include <algorithm>
#include <cmath>
#include <cstdint>
#include <cstring>
#include <limits>

#include "iresearch/formats/ivf/kmeans.hpp"
#include "iresearch/formats/ivf/knn.hpp"
#include "iresearch/formats/ivf/random.hpp"
#include "iresearch/formats/ivf/reader.hpp"
#include "iresearch/utils/basic_types.hpp"
#include "iresearch/utils/distance/vector_kernels.hpp"
#include "iresearch/utils/math/blas.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "iresearch/utils/meta/dispatch.hpp"

namespace irs {
namespace {

constexpr uint32_t kSuperKMeansMinD = 32;
constexpr uint32_t kSuperKMeansMinK = 512;
constexpr uint32_t kSuperKMeansSphericalMinK = 4096;
constexpr uint32_t kMaxPointsPerCentroid = 256;
constexpr int kQrBlock = 32;

KMeansParams MakeKMeansParams(uint32_t niter, uint32_t nredo, uint32_t seed,
                              size_t n, uint32_t k) {
  return {
    .niter = niter,
    .nredo = nredo,
    .seed = static_cast<int32_t>(seed),
    .max_points_per_centroid = std::max<uint32_t>(
      kMaxPointsPerCentroid, static_cast<uint32_t>((n + k - 1) / k)),
  };
}

bool SuperKMeansGate(uint32_t d, uint32_t k, uint32_t min_k) {
  return d >= kSuperKMeansMinD && k >= min_k;
}

float& MatAt(float* a, int lda, int i, int j) noexcept {
  return a[i + static_cast<size_t>(j) * lda];
}

void Gemm(const char* ta, const char* tb, int m, int n, int k, float alpha,
          const float* a, int lda, const float* b, int ldb, float beta,
          float* c, int ldc) {
  sgemm_(ta, tb, &m, &n, &k, &alpha, a, &lda, b, &ldb, &beta, c, &ldc);
}

}  // namespace

void MatrixQr(int m, int n, float* a) {
  SDB_ASSERT(m >= n);
  const int lda = m;
  TrackedVector<float> tau(n, 0.0f);
  TrackedVector<float> vp;
  TrackedVector<float> g(static_cast<size_t>(kQrBlock) * kQrBlock);
  TrackedVector<float> t(static_cast<size_t>(kQrBlock) * kQrBlock);
  TrackedVector<float> w;
  TrackedVector<float> tw;
  const auto build_vt = [&](int kb, int ib) {
    const int rows = m - kb;
    vp.assign(static_cast<size_t>(rows) * ib, 0.0f);
    for (int c = 0; c < ib; ++c) {
      vp[c + static_cast<size_t>(c) * rows] = 1.0f;
      for (int r = c + 1; r < rows; ++r) {
        vp[r + static_cast<size_t>(c) * rows] = MatAt(a, lda, kb + r, kb + c);
      }
    }
    Gemm("T", "N", ib, ib, rows, 1.0f, vp.data(), rows, vp.data(), rows, 0.0f,
         g.data(), ib);
    std::fill_n(t.begin(), static_cast<size_t>(ib) * ib, 0.0f);
    for (int c = 0; c < ib; ++c) {
      const float tc = tau[kb + c];
      t[c + static_cast<size_t>(c) * ib] = tc;
      if (c > 0 && tc != 0.0f) {
        for (int r = 0; r < c; ++r) {
          float acc = 0.0f;
          for (int s = r; s < c; ++s) {
            acc += t[r + static_cast<size_t>(s) * ib] *
                   (-tc * g[s + static_cast<size_t>(c) * ib]);
          }
          t[r + static_cast<size_t>(c) * ib] = acc;
        }
      }
    }
  };
  for (int kb = 0; kb < n; kb += kQrBlock) {
    const int ib = std::min(kQrBlock, n - kb);
    for (int k = kb; k < kb + ib; ++k) {
      const float alpha = MatAt(a, lda, k, k);
      float xnorm2 = 0.0f;
      for (int i = k + 1; i < m; ++i) {
        const float v = MatAt(a, lda, i, k);
        xnorm2 += v * v;
      }
      if (xnorm2 == 0.0f) {
        continue;
      }
      const float norm_x = std::sqrt(alpha * alpha + xnorm2);
      const float beta = (alpha >= 0.0f) ? -norm_x : norm_x;
      tau[k] = (beta - alpha) / beta;
      const float inv = 1.0f / (alpha - beta);
      for (int i = k + 1; i < m; ++i) {
        MatAt(a, lda, i, k) *= inv;
      }
      MatAt(a, lda, k, k) = beta;
      for (int j = k + 1; j < kb + ib; ++j) {
        float dot = MatAt(a, lda, k, j);
        for (int i = k + 1; i < m; ++i) {
          dot += MatAt(a, lda, i, k) * MatAt(a, lda, i, j);
        }
        const float f = tau[k] * dot;
        MatAt(a, lda, k, j) -= f;
        for (int i = k + 1; i < m; ++i) {
          MatAt(a, lda, i, j) -= f * MatAt(a, lda, i, k);
        }
      }
    }
    const int ncol = n - (kb + ib);
    if (ncol > 0) {
      const int rows = m - kb;
      build_vt(kb, ib);
      float* c = a + kb + static_cast<size_t>(kb + ib) * lda;
      w.assign(static_cast<size_t>(ib) * ncol, 0.0f);
      tw.assign(static_cast<size_t>(ib) * ncol, 0.0f);
      Gemm("T", "N", ib, ncol, rows, 1.0f, vp.data(), rows, c, lda, 0.0f,
           w.data(), ib);
      Gemm("T", "N", ib, ncol, ib, 1.0f, t.data(), ib, w.data(), ib, 0.0f,
           tw.data(), ib);
      Gemm("N", "N", rows, ncol, ib, -1.0f, vp.data(), rows, tw.data(), ib,
           1.0f, c, lda);
    }
  }
  TrackedVector<float> q(static_cast<size_t>(m) * n, 0.0f);
  for (int j = 0; j < n; ++j) {
    q[j + static_cast<size_t>(j) * m] = 1.0f;
  }
  const int last_kb = ((n - 1) / kQrBlock) * kQrBlock;
  for (int kb = last_kb; kb >= 0; kb -= kQrBlock) {
    const int ib = std::min(kQrBlock, n - kb);
    const int rows = m - kb;
    build_vt(kb, ib);
    float* qsub = q.data() + kb;
    w.assign(static_cast<size_t>(ib) * n, 0.0f);
    tw.assign(static_cast<size_t>(ib) * n, 0.0f);
    Gemm("T", "N", ib, n, rows, 1.0f, vp.data(), rows, qsub, m, 0.0f, w.data(),
         ib);
    Gemm("N", "N", ib, n, ib, 1.0f, t.data(), ib, w.data(), ib, 0.0f, tw.data(),
         ib);
    Gemm("N", "N", rows, n, ib, -1.0f, vp.data(), rows, tw.data(), ib, 1.0f,
         qsub, m);
  }
  absl::c_copy(q, a);
}

void ApplyRotation(const float* rotation, size_t d, size_t n, const float* in,
                   float* out) {
  const float one = 1.f;
  const float zero = 0.f;
  const auto di = static_cast<int>(d);
  const auto ni = static_cast<int>(n);
  if (n == 1) {
    const int inc = 1;
    sgemv_("Transposed", &di, &di, &one, rotation, &di, in, &inc, &zero, out,
           &inc);
    return;
  }
  sgemm_("Transposed", "Not transposed", &di, &ni, &di, &one, rotation, &di, in,
         &di, &zero, out, &di);
}

void ApplyRotationTransposed(const float* rotation, size_t d, size_t n,
                             const float* in, float* out) {
  const float one = 1.f;
  const float zero = 0.f;
  const auto di = static_cast<int>(d);
  const auto ni = static_cast<int>(n);
  sgemm_("Not", "Not", &di, &ni, &di, &one, rotation, &di, in, &di, &zero, out,
         &di);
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

TrackedVector<float> MakeRotation(uint32_t d, uint32_t seed) {
  TrackedVector<float> rotation(size_t{d} * d);
  RandomNormal(rotation, static_cast<int32_t>(seed));
  MatrixQr(static_cast<int>(d), static_cast<int>(d), rotation.data());
  return rotation;
}

TrackedVector<float> TrainPcaRotation(const float* data, size_t n, uint32_t d) {
  SDB_ASSERT(d);
  SDB_ASSERT(n != 0);
  const auto dim = static_cast<int>(d);
  TrackedVector<double> mean(d);
  for (size_t i = 0; i < n; ++i) {
    for (uint32_t j = 0; j < d; ++j) {
      mean[j] += data[i * d + j];
    }
  }
  const double inv_n = 1.0 / static_cast<double>(n);
  for (auto& m : mean) {
    m *= inv_n;
  }
  TrackedVector<float> cov(size_t{d} * d);
  const int rows = static_cast<int>(n);
  const auto alpha = static_cast<float>(inv_n);
  const float beta = 0.f;
  ssyrk_("U", "N", &dim, &rows, &alpha, data, &dim, &beta, cov.data(), &dim);
  for (uint32_t c = 0; c < d; ++c) {
    for (uint32_t r = 0; r <= c; ++r) {
      cov[size_t{c} * d + r] -= static_cast<float>(mean[r] * mean[c]);
    }
  }
  TrackedVector<float> eigenvalues(d);
  int info = 0;
  int lwork = 1 + 6 * dim + 2 * dim * dim;
  int liwork = 3 + 5 * dim;
  TrackedVector<float> work(static_cast<size_t>(lwork));
  TrackedVector<int> iwork(static_cast<size_t>(liwork));
  ssyevd_("V", "U", &dim, cov.data(), &dim, eigenvalues.data(), work.data(),
          &lwork, iwork.data(), &liwork, &info);
  SDB_ENSURE(info == 0, "ssyevd failed: ", info);
  TrackedVector<float> rotation(size_t{d} * d);
  for (uint32_t i = 0; i < d; ++i) {
    std::copy_n(cov.data() + size_t{d - 1 - i} * d, d,
                rotation.data() + size_t{i} * d);
  }
  return rotation;
}

void RotateVector(const float* rotation, const float* in, float* out,
                  uint32_t d) {
  for (uint32_t i = 0; i < d; ++i) {
    out[i] = InnerProduct(rotation + size_t{i} * d, in, d);
  }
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

TrackedVector<float> TrainCentroids(VectorMetric metric, const float* data,
                                    size_t n, uint32_t k, uint32_t d,
                                    uint32_t seed, uint32_t niter,
                                    uint32_t nredo, ClusteringAlgo algo,
                                    const float* rotation) {
  if (n == 0 || k == 0) {
    return {};
  }
  const bool use_skm = UsesSuperKMeans(metric, n, k, d, algo);
  k = static_cast<uint32_t>(std::min<size_t>(k, n));
  const bool angular = VectorMetricIsAngular(metric);
  auto params = MakeKMeansParams(niter, nredo, seed, n, k);
  if (!use_skm) {
    params.spherical = angular;
    params.inner_product = angular;
    return TrainLloyd(data, n, d, k, params);
  }
  auto centroids = TrainSuperKMeans(data, n, d, k, params, rotation);
  if (angular) {
    NormalizeRows(centroids.data(), centroids.size() / d, d);
  }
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
    TrackedVector<int64_t> indexes(n);
    TrackedVector<float> distances(n);
    if constexpr (Metric == VectorMetric::InnerProduct ||
                  Metric == VectorMetric::Cosine) {
      NearestIP(data, n, centroids, k, d, distances.data(), indexes.data());
    } else {
      NearestL2(data, n, centroids, k, d, distances.data(), indexes.data());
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

void AssignNearestGrouped(VectorMetric metric, std::span<const float> centroids,
                          size_t d, std::span<float> data,
                          std::span<size_t> ids, std::span<size_t> perm,
                          std::span<std::span<const float>> gathered) {
  const size_t n = data.size() / d;
  const size_t k = centroids.size() / d;
  SDB_ASSERT(ids.size() * d == data.size());
  SDB_ASSERT(perm.empty() || perm.size() == n);
  SDB_ASSERT(gathered.empty() || gathered.size() == n);
  if (n == 0 || k == 0) {
    absl::c_fill(ids, 0);
    return;
  }
  TrackedVector<uint32_t> assign;
  AssignNearest(metric, data.data(), n, centroids.data(),
                static_cast<uint32_t>(k), static_cast<uint32_t>(d), assign);

  TrackedVector<size_t> cursor(k, 0);
  for (const uint32_t a : assign) {
    ++cursor[a];
  }
  std::exclusive_scan(cursor.begin(), cursor.end(), cursor.begin(), size_t{0});

  TrackedVector<size_t> pos(n);
  for (size_t i = 0; i < n; ++i) {
    pos[i] = cursor[assign[i]]++;
  }

  TrackedVector<size_t> old_perm;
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
  TrackedVector<uint8_t> moved(n, 0);
  TrackedVector<float> hold(d);
  TrackedVector<float> spill(d);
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
