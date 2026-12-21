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
#include <absl/random/distributions.h>
#include <faiss/Clustering.h>
#include <faiss/IndexFlat.h>
#include <faiss/SuperKMeans.h>
#include <faiss/VectorTransform.h>
#include <faiss/impl/AdSampling.h>
#include <faiss/utils/distances.h>

#include <algorithm>
#include <cmath>
#include <cstdint>
#include <cstring>
#include <limits>
#include <numbers>
#include <pcg_random.hpp>

#include "iresearch/formats/column/internal/gather_arms.hpp"
#include "iresearch/formats/ivf/ivf_reader.hpp"
#include "iresearch/formats/ivf/quantizers/common.hpp"
#include "iresearch/types.hpp"
#include "iresearch/utils/default_init_allocator.hpp"
#include "iresearch/utils/dispatch.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"
#include "iresearch/utils/shuffle.hpp"

extern "C" {

int ssyrk_(const char* uplo, const char* trans, const int* n, const int* k,
           const float* alpha, const float* a, const int* lda,
           const float* beta, float* c, const int* ldc);

int ssyevd_(const char* jobz, const char* uplo, const int* n, float* a,
            const int* lda, float* w, float* work, const int* lwork, int* iwork,
            const int* liwork, int* info);
}

namespace irs {
namespace {

constexpr uint32_t kSuperKMeansMinD = 32;
constexpr uint32_t kSuperEMeansMinK = 512;
constexpr uint32_t kEMeansEpochs = 3;
constexpr uint32_t kLloydIters = 15;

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

std::vector<float> RunSuperKMeans(const float* data, size_t n, uint32_t k,
                                  uint32_t d, uint32_t seed, uint32_t niter,
                                  uint32_t nredo,
                                  const float* rotation = nullptr) {
  faiss::SuperKMeansParameters cp;
  ConfigureClusteringParams(cp, niter, nredo, seed, n, k);
  cp.rotation = rotation;
  faiss::SuperKMeans kmeans(static_cast<int>(d), static_cast<int>(k), cp);
  kmeans.train(static_cast<faiss::idx_t>(n), data);
  return std::move(kmeans.centroids);
}

std::vector<float> RunLloyd(const float* data, size_t n, uint32_t k, uint32_t d,
                            uint32_t seed, uint32_t niter, uint32_t nredo,
                            bool spherical = false) {
  faiss::ClusteringParameters cp;
  ConfigureClusteringParams(cp, niter, nredo, seed, n, k);
  cp.spherical = spherical;
  faiss::Clustering clus(static_cast<int>(d), static_cast<int>(k), cp);
  if (spherical) {
    faiss::IndexFlatIP index(static_cast<int>(d));
    clus.train(static_cast<faiss::idx_t>(n), data, index);
  } else {
    faiss::IndexFlatL2 index(static_cast<int>(d));
    clus.train(static_cast<faiss::idx_t>(n), data, index);
  }
  return std::move(clus.centroids);
}

constexpr uint32_t kEMeansQualityMaxD = 16;
constexpr double kEMeansStepFloor = 0.1;
constexpr size_t kEMeansReviveEvery = 5;
constexpr float kEMeansInitUsage = 1.f / 65536.f;
constexpr float kEMeansSplitEps = 1e-4f;
constexpr float kEMeansUnusedThreshold = 0.1f;
constexpr uint64_t kEMeansEpochSeed = 1000003;
constexpr size_t kEMeansChunk = 8192;

size_t RoundPowerOfTwo(double value) {
  if (value <= 1) {
    return 1;
  }
  const double low = std::exp2(std::floor(std::log2(value)));
  const double high = 2 * low;
  return static_cast<size_t>(value / low < high / value ? low : high);
}

struct EMeansSchedule {
  size_t batch;
  double alpha0;
};

EMeansSchedule MakeEMeansSchedule(size_t n, uint32_t k, uint32_t d,
                                  uint32_t epochs) {
  const bool quality = d <= kEMeansQualityMaxD;
  const double t = epochs;
  const double raw = (quality ? 0.00439175 : 0.035134) * std::pow(k, 0.134749) *
                     std::pow(static_cast<double>(n), 0.876473) *
                     std::pow(t, 0.813344);
  size_t batch = RoundPowerOfTwo(raw);
  batch = std::min(
    batch, quality ? n / 2 : RoundPowerOfTwo(static_cast<double>(n) / 2));
  batch = std::clamp<size_t>(batch, 1, n);
  const double alpha0 = 0.8244 * std::pow(k, -0.4617) *
                        std::pow(static_cast<double>(batch), 0.9003) *
                        std::pow(static_cast<double>(n), -0.4498) *
                        std::pow(t, -0.1057);
  return {.batch = batch, .alpha0 = std::clamp(alpha0, 1e-4, 1.0)};
}

void SplitCentroid(float* donor, float* child, uint32_t d) {
  bool same = true;
  for (uint32_t t = 0; t < d; ++t) {
    const float offset = (t % 2 == 0 ? 1.f : -1.f) * kEMeansSplitEps;
    const float c = donor[t];
    donor[t] = c * (1.f - offset);
    child[t] = c * (1.f + offset);
    same = same && donor[t] == child[t];
  }
  if (same) {
    const float next =
      std::nextafter(child[0], std::numeric_limits<float>::infinity());
    child[0] =
      std::isfinite(next)
        ? next
        : std::nextafter(child[0], -std::numeric_limits<float>::infinity());
  }
}

void ReviveUnused(std::span<float> centroids, std::span<float> usage,
                  uint32_t d, pcg32& rng) {
  const auto k = usage.size();
  float total = 0;
  for (const float u : usage) {
    total += u;
  }
  const float threshold =
    total * kEMeansUnusedThreshold / static_cast<float>(k);
  std::vector<size_t> targets;
  size_t donors = 0;
  for (size_t j = 0; j < k; ++j) {
    if (usage[j] < threshold) {
      targets.push_back(j);
    } else if (usage[j] > 0) {
      ++donors;
    }
  }
  const size_t nsplit = std::min(targets.size(), donors);
  if (nsplit == 0) {
    return;
  }
  struct Donor {
    double key;
    size_t id;
  };
  std::vector<Donor> keyed;
  keyed.reserve(donors);
  for (size_t j = 0; j < k; ++j) {
    const double u = std::max(absl::Uniform<double>(rng, 0.0, 1.0),
                              std::numeric_limits<double>::min());
    if (usage[j] >= threshold && usage[j] > 0) {
      keyed.push_back(
        {.key = std::log(usage[j]) - std::log(-std::log(u)), .id = j});
    }
  }
  absl::c_partial_sort(
    keyed, keyed.begin() + nsplit,
    [](const Donor& l, const Donor& r) { return l.key > r.key; });
  for (size_t i = 0; i < nsplit; ++i) {
    const size_t source = keyed[i].id;
    const size_t target = targets[i];
    SplitCentroid(centroids.data() + source * d, centroids.data() + target * d,
                  d);
    usage[source] /= 2.f;
    usage[target] = usage[source];
  }
}

int AdaptPrunedDims(int d_prime, uint32_t d,
                    const faiss::SuperKMeansParameters& cp, int64_t pairs,
                    int64_t pruned) {
  if (pairs == 0) {
    return d_prime;
  }
  const float rate = static_cast<float>(pruned) / static_cast<float>(pairs);
  if (rate > cp.pruning_target_high) {
    d_prime =
      static_cast<int>(std::lround(d_prime * (1.0f - cp.d_prime_adjust)));
  } else if (rate < cp.pruning_target_low) {
    d_prime =
      static_cast<int>(std::lround(d_prime * (1.0f + cp.d_prime_adjust)));
  }
  return std::min(static_cast<int>(d / 2), std::max(cp.d_prime_min, d_prime));
}

std::vector<float> RunEMeans(
  size_t n, uint32_t k, uint32_t d, uint32_t seed, uint32_t epochs,
  bool spherical, bool pruned, size_t window_rows,
  absl::FunctionRef<void(uint32_t, EMeansSink)> read_epoch) {
  SDB_ASSERT(k != 0 && k <= n);
  if (epochs == 0) {
    epochs = kEMeansEpochs;
  }
  const auto [batch, alpha0] = MakeEMeansSchedule(n, k, d, epochs);
  const size_t total_steps = (n + batch - 1) / batch * epochs;
  const uint32_t w = pruned ? quantizers::RotatedDim(d) : d;
  const size_t row_bytes = size_t{w} * sizeof(float);

  std::vector<float> signs;
  ScratchVector<float> rotated;
  faiss::SuperKMeansParameters skm;
  std::vector<float> ad_coeff;
  int d_prime = 0;
  ScratchVector<int32_t> previous;
  if (pruned) {
    GenerateSigns(w, seed, signs);
    rotated.resize(n * w);
    ad_coeff = faiss::detail::precompute_ad_thresholds(
      static_cast<int>(w), double{skm.ad_epsilon_factor} / w);
    d_prime = std::min(
      static_cast<int>(w / 2),
      std::max(skm.d_prime_min, static_cast<int>(w * skm.d_prime_fraction)));
    previous.resize(n);
  }

  ScratchVector<size_t> order;
  std::vector<float> centroids;

  std::vector<float> usage(k, kEMeansInitUsage);
  std::vector<float> sums(size_t{k} * w, 0.f);
  std::vector<uint32_t> counts(k, 0);
  std::vector<uint32_t> touched;
  touched.reserve(k);
  std::vector<double> pass_counts;
  std::vector<float> pass_sums;
  std::vector<float> unit;
  const size_t chunk_rows = std::min({batch, kEMeansChunk, window_rows});
  ScratchVector<float> chunk(chunk_rows * w);
  ScratchVector<int64_t> labels(chunk_rows);
  ScratchVector<float> scores(chunk_rows);
  ScratchVector<float> tau(pruned ? chunk_rows : 0);
  ScratchVector<int32_t> nearest(pruned ? chunk_rows : 0);
  faiss::SuperKMeansAssignScratch scratch;
  int64_t pairs = 0;
  int64_t cut = 0;
  pcg32 split_rng{seed};

  size_t step = 0;
  for (uint32_t epoch = 0; epoch < epochs; ++epoch) {
    const bool last = epoch + 1 == epochs;
    if (last) {
      pass_counts.assign(k, 0);
      pass_sums.assign(size_t{k} * w, 0.f);
    }
    const auto accumulate = [&](const float* data, size_t c, size_t m) {
      const float* readout = spherical ? unit.data() : centroids.data();
      for (size_t i = 0; i < m; ++i) {
        std::memcpy(chunk.data() + i * w, data + order[c + i] * w, row_bytes);
      }
      if (pruned && epoch != 0) {
        for (size_t i = 0; i < m; ++i) {
          nearest[i] = previous[order[c + i]];
          tau[i] = faiss::fvec_L2sqr(chunk.data() + i * w,
                                     readout + size_t{w} * nearest[i], w);
        }
        int64_t call_pairs = 0;
        int64_t call_cut = 0;
        faiss::super_kmeans_assign_iteration(
          chunk.data(), static_cast<int>(m), static_cast<int>(w), readout,
          static_cast<int>(k), tau.data(), nearest.data(), d_prime,
          ad_coeff.data(), skm, &call_pairs, &call_cut, &scratch);
        pairs += call_pairs;
        cut += call_cut;
        for (size_t i = 0; i < m; ++i) {
          labels[i] = nearest[i];
        }
      } else if (spherical) {
        faiss::knn_inner_product(chunk.data(), readout, w, m, k, 1,
                                 scores.data(), labels.data());
      } else {
        faiss::knn_L2sqr(chunk.data(), readout, w, m, k, 1, scores.data(),
                         labels.data());
      }
      if (pruned) {
        for (size_t i = 0; i < m; ++i) {
          previous[order[c + i]] =
            static_cast<int32_t>(std::max<int64_t>(labels[i], 0));
        }
      }
      for (size_t i = 0; i < m; ++i) {
        const auto j = static_cast<uint32_t>(std::max<int64_t>(labels[i], 0));
        if (counts[j]++ == 0) {
          touched.push_back(j);
        }
        float* s = sums.data() + size_t{j} * w;
        const float* x = chunk.data() + i * w;
        for (uint32_t t = 0; t < w; ++t) {
          s[t] += x[t];
        }
      }
    };
    const auto update = [&] {
      const double fraction =
        static_cast<double>(step) / static_cast<double>(total_steps);
      const double cosine = 0.5 * (1.0 + std::cos(std::numbers::pi * fraction));
      const auto alpha = static_cast<float>(
        alpha0 * (kEMeansStepFloor + (1.0 - kEMeansStepFloor) * cosine));
      const bool replace = alpha == 1.f;
      if (!replace) {
        for (auto& u : usage) {
          u *= 1.f - alpha;
        }
      }
      for (const uint32_t j : touched) {
        float* s = sums.data() + size_t{j} * w;
        float* c = centroids.data() + size_t{j} * w;
        const auto cnt = static_cast<float>(counts[j]);
        if (last) {
          pass_counts[j] += counts[j];
          float* p = pass_sums.data() + size_t{j} * w;
          for (uint32_t t = 0; t < w; ++t) {
            p[t] += s[t];
          }
        }
        const float mass = (replace ? 0.f : usage[j]) + alpha * cnt;
        const float weight = alpha * cnt / mass;
        for (uint32_t t = 0; t < w; ++t) {
          const float mean = s[t] / cnt;
          c[t] = weight == 1.f ? mean : c[t] + weight * (mean - c[t]);
          s[t] = 0.f;
        }
        usage[j] = mass;
        counts[j] = 0;
      }
      touched.clear();
      if (pruned && epoch != 0) {
        d_prime = AdaptPrunedDims(d_prime, w, skm, pairs, cut);
        pairs = 0;
        cut = 0;
      }
      if ((step + 1) % kEMeansReviveEvery == 0) {
        ReviveUnused(centroids, usage, w, split_rng);
      }
      ++step;
    };

    pcg32 epoch_rng{uint64_t{seed} * kEMeansEpochSeed + epoch};
    size_t pending = 0;
    read_epoch(epoch, [&](std::span<const float> rows) {
      const size_t count = rows.size() / d;
      if (count == 0) {
        return;
      }
      const float* data = rows.data();
      if (pruned) {
        SDB_ASSERT(count == n);
        if (epoch == 0) {
          for (size_t i = 0; i < count; ++i) {
            quantizers::RotateInto(signs.data(), data + i * d,
                                   rotated.data() + i * w, d, w);
          }
        }
        data = rotated.data();
      }
      if (order.size() != count) {
        order.resize(count);
        absl::c_iota(order, size_t{0});
      }
      if (centroids.empty()) {
        k = static_cast<uint32_t>(std::min<size_t>(k, count));
        usage.resize(k);
        centroids.reserve(size_t{k} * w);
        pcg32 rng{seed};
        Shuffle<size_t>(order, rng);
        for (uint32_t j = 0; j < k; ++j) {
          const float* row = data + order[j] * w;
          centroids.insert(centroids.end(), row, row + w);
        }
        if (spherical) {
          NormalizeRows(centroids.data(), k, w);
        }
      }
      Shuffle<size_t>(order, epoch_rng);
      for (size_t c = 0; c < count;) {
        if (spherical && pending == 0) {
          unit = centroids;
          NormalizeRows(unit.data(), k, w);
        }
        const size_t m = std::min({batch - pending, chunk_rows, count - c});
        accumulate(data, c, m);
        c += m;
        pending += m;
        if (pending == batch) {
          update();
          pending = 0;
        }
      }
    });
    if (pending != 0) {
      update();
    }
  }

  if (centroids.empty()) {
    return std::vector<float>(d, 0.f);
  }
  for (uint32_t j = 0; j < k; ++j) {
    if (pass_counts[j] == 0) {
      continue;
    }
    const float* p = pass_sums.data() + size_t{j} * w;
    float* c = centroids.data() + size_t{j} * w;
    const auto cnt = static_cast<float>(pass_counts[j]);
    for (uint32_t t = 0; t < w; ++t) {
      c[t] = p[t] / cnt;
    }
  }
  if (pruned) {
    std::vector<float> restored(size_t{k} * d);
    std::vector<float> scratch_row;
    for (uint32_t j = 0; j < k; ++j) {
      quantizers::RotateBack(signs.data(), centroids.data() + size_t{j} * w,
                             restored.data() + size_t{j} * d, d, w,
                             scratch_row);
    }
    centroids = std::move(restored);
  }
  if (spherical) {
    NormalizeRows(centroids.data(), k, d);
  }
  return centroids;
}

}  // namespace

std::vector<float> MakeRotation(uint32_t d, uint32_t seed) {
  faiss::RandomRotationMatrix rotation(static_cast<int>(d),
                                       static_cast<int>(d));
  rotation.init(static_cast<int>(seed));
  return std::move(rotation.A);
}

faiss::PCAMatrix TrainPcaRotation(const float* data, size_t n, uint32_t d) {
  SDB_ASSERT(d);
  SDB_ASSERT(n != 0);
  const auto dim = static_cast<int>(d);
  faiss::PCAMatrix pca{dim, dim, /*eigen_power=*/0.f,
                       /*random_rotation=*/false};
  pca.have_bias = false;
  std::vector<double> mean(d);
  for (size_t i = 0; i < n; ++i) {
    for (uint32_t j = 0; j < d; ++j) {
      mean[j] += data[i * d + j];
    }
  }
  const double inv_n = 1.0 / static_cast<double>(n);
  for (auto& m : mean) {
    m *= inv_n;
  }
  std::vector<float> cov(size_t{d} * d);
  const int rows = static_cast<int>(n);
  const auto alpha = static_cast<float>(inv_n);
  const float beta = 0.f;
  ssyrk_("U", "N", &dim, &rows, &alpha, data, &dim, &beta, cov.data(), &dim);
  for (uint32_t c = 0; c < d; ++c) {
    for (uint32_t r = 0; r <= c; ++r) {
      cov[size_t{c} * d + r] -= static_cast<float>(mean[r] * mean[c]);
    }
  }
  std::vector<float> eigenvalues(d);
  int info = 0;
  int lwork = 1 + 6 * dim + 2 * dim * dim;
  int liwork = 3 + 5 * dim;
  std::vector<float> work(static_cast<size_t>(lwork));
  std::vector<int> iwork(static_cast<size_t>(liwork));
  ssyevd_("V", "U", &dim, cov.data(), &dim, eigenvalues.data(), work.data(),
          &lwork, iwork.data(), &liwork, &info);
  SDB_ENSURE(info == 0, "ssyevd failed: ", info);
  pca.A.resize(size_t{d} * d);
  for (uint32_t i = 0; i < d; ++i) {
    std::copy_n(cov.data() + size_t{d - 1 - i} * d, d,
                pca.A.data() + size_t{i} * d);
  }
  pca.is_trained = true;
  pca.is_orthonormal = true;
  return pca;
}

void RotateVector(const float* rotation, const float* in, float* out,
                  uint32_t d) {
  for (uint32_t i = 0; i < d; ++i) {
    out[i] = duckdb::InnerProductOp::Operation(rotation + size_t{i} * d, in, d);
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
                                     std::vector<float>& kept) {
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

std::vector<float> TrainStreamingEMeans(VectorMetric metric, size_t rows,
                                        size_t rows_per_epoch, uint32_t k,
                                        uint32_t d, uint32_t seed,
                                        uint32_t epochs,
                                        std::span<float> window,
                                        EMeansReader read) {
  rows_per_epoch = std::min(rows, rows_per_epoch);
  if (rows_per_epoch == 0 || k == 0) {
    return {};
  }
  k = static_cast<uint32_t>(std::min<size_t>(k, rows_per_epoch));
  if (!d || window.size() < size_t{k} * d || window.size() % d != 0) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("The e-means window must hold whole vectors and at "
                            "least one per centroid"));
  }
  const auto trainable = TrainablePredicate(d);
  constexpr size_t kMaxRunRows = 64;
  const size_t run_rows =
    std::clamp<size_t>(rows_per_epoch / (size_t{k} * 4), 1, kMaxRunRows);
  std::vector<TrainingRange> ranges;
  ranges.reserve(rows_per_epoch == rows
                   ? 1
                   : 2 * ((rows_per_epoch + run_rows - 1) / run_rows));
  const auto read_epoch = [&](uint32_t epoch, EMeansSink consume) {
    ranges.clear();
    if (rows_per_epoch == rows) {
      ranges.emplace_back(0, rows);
    } else {
      pcg32 rng{seed};
      for (size_t i = 0; i < rows_per_epoch; i += run_rows) {
        const size_t len = std::min(run_rows, rows_per_epoch - i);
        const size_t first = i * rows / rows_per_epoch;
        const size_t width = (i + len) * rows / rows_per_epoch - first;
        const size_t offset =
          (absl::Uniform<size_t>(rng, 0, width) + epoch * len) % width;
        const size_t take = std::min(len, width - offset);
        if (take < len) {
          ranges.emplace_back(first, len - take);
        }
        ranges.emplace_back(first + offset, take);
      }
    }
    size_t used = 0;
    read(ranges, [&](std::span<const float> batch) {
      SDB_ASSERT(batch.size() % d == 0);
      while (!batch.empty()) {
        const size_t limit = std::min(batch.size(), window.size() - used);
        size_t keep = 0;
        while (keep < limit && trainable(batch.data() + keep)) {
          keep += d;
        }
        if (keep == window.size()) {
          consume(batch.first(keep));
        } else if (keep) {
          std::copy_n(batch.data(), keep, window.data() + used);
          used += keep;
          if (used == window.size()) {
            consume(window);
            used = 0;
          }
        }
        batch = batch.subspan(keep < limit ? keep + d : keep);
      }
    });
    if (used) {
      consume(window.first(used));
    }
  };
  return RunEMeans(rows_per_epoch, k, d, seed, epochs,
                   VectorMetricIsAngular(metric), false, window.size() / d,
                   read_epoch);
}

std::vector<float> TrainCentroids(VectorMetric metric, const float* data,
                                  size_t n, uint32_t k, uint32_t d,
                                  uint32_t seed, uint32_t niter, uint32_t nredo,
                                  ClusteringAlgo algo, const float* rotation) {
  if (n == 0 || k == 0) {
    return {};
  }
  std::vector<float> kept;
  const auto trainable = TrainableRows({data, n * d}, d, kept);
  data = trainable.data();
  n = trainable.size() / d;
  k = static_cast<uint32_t>(std::min<size_t>(k, n));
  const bool angular = VectorMetricIsAngular(metric);
  if (algo == ClusteringAlgo::Auto) {
    algo = d >= kSuperKMeansMinD && k >= kSuperEMeansMinK
             ? ClusteringAlgo::SuperEMeans
             : ClusteringAlgo::EMeans;
  }
  if (algo == ClusteringAlgo::EMeans || algo == ClusteringAlgo::SuperEMeans) {
    return RunEMeans(
      n, k, d, seed, niter, angular,
      algo == ClusteringAlgo::SuperEMeans && d >= kSuperKMeansMinD, n,
      [&](uint32_t, EMeansSink consume) { consume(trainable); });
  }
  if (niter == 0) {
    niter = kLloydIters;
  }
  if (algo != ClusteringAlgo::FlatSuperKMeans) {
    return RunLloyd(data, n, k, d, seed, niter, nredo, /*spherical=*/angular);
  }
  auto centroids = RunSuperKMeans(data, n, k, d, seed, niter, nredo, rotation);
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
                    uint32_t k, uint32_t d, std::vector<uint32_t>& out) {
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
    std::vector<int64_t> indexes(n);
    std::vector<float> distances(n);
    if constexpr (Metric == VectorMetric::InnerProduct ||
                  Metric == VectorMetric::Cosine) {
      faiss::knn_inner_product(data, centroids, d, n, k, 1, distances.data(),
                               indexes.data());
    } else {
      faiss::knn_L2sqr(data, centroids, d, n, k, 1, distances.data(),
                       indexes.data());
    }
    for (size_t i = 0; i < n; ++i) {
      out[base + i] = indexes[i] < 0 ? 0 : static_cast<uint32_t>(indexes[i]);
    }
  }
}

void AssignNearest(VectorMetric metric, const float* data, size_t n,
                   const float* centroids, uint32_t k, uint32_t d,
                   std::vector<uint32_t>& out) {
  Resolve(metric, [&]<VectorMetric Metric>() {
    AssignNearestT<Metric>(data, n, centroids, k, d, out);
  });
}

}  // namespace

void AssignNearestGrouped(VectorMetric metric, std::span<const float> centroids,
                          size_t d, std::span<float> data,
                          std::span<size_t> ids, std::span<size_t> perm) {
  const size_t n = data.size() / d;
  const size_t k = centroids.size() / d;
  SDB_ASSERT(ids.size() * d == data.size());
  SDB_ASSERT(perm.empty() || perm.size() == n);
  if (n == 0 || k == 0) {
    absl::c_fill(ids, 0);
    return;
  }
  std::vector<uint32_t> assign;
  AssignNearest(metric, data.data(), n, centroids.data(),
                static_cast<uint32_t>(k), static_cast<uint32_t>(d), assign);

  std::vector<size_t> cursor(k, 0);
  for (const uint32_t a : assign) {
    ++cursor[a];
  }
  std::exclusive_scan(cursor.begin(), cursor.end(), cursor.begin(), size_t{0});

  std::vector<size_t> pos(n);
  for (size_t i = 0; i < n; ++i) {
    pos[i] = cursor[assign[i]]++;
  }

  std::vector<size_t> old_perm;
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
  }

  const size_t row_bytes = d * sizeof(float);
  std::vector<uint8_t> moved(n, 0);
  std::vector<float> hold(d);
  std::vector<float> spill(d);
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

void GatherRowBatches(const ColumnReader& vector_column,
                      std::span<const doc_id_t> docs, ReadContext& ctx,
                      absl::FunctionRef<void(size_t, size_t, float*)> sink) {
  if (docs.empty()) {
    return;
  }
  ColumnReader::VectorScratch scratch{vector_column.Type()};
  auto scan = vector_column.InitScan(ctx);
  for (size_t first = 0; first < docs.size();) {
    const auto n = std::min<size_t>(STANDARD_VECTOR_SIZE, docs.size() - first);
    auto& out = scratch.Reset();
    column_internal::GatherRows(vector_column, scan, docs.subspan(first, n),
                                out,
                                /*out_offset=*/0, /*whole_output=*/true);
    sink(first, n,
         duckdb::FlatVector::GetDataMutable<float>(
           duckdb::ArrayVector::GetChildMutable(out)));
    first += n;
  }
}

}  // namespace irs
