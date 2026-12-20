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

#include "iresearch/formats/ivf/kmeans.hpp"

#include <algorithm>
#include <cmath>
#include <cstring>
#include <limits>

#include "iresearch/formats/ivf/clustering.hpp"
#include "iresearch/formats/ivf/knn.hpp"
#include "iresearch/formats/ivf/random.hpp"
#include "iresearch/index/vector_kernels.hpp"
#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/blas.hpp"
#include "iresearch/utils/cpu_features.hpp"
#include "iresearch/utils/default_init_allocator.hpp"
#include "iresearch/utils/simd.hpp"

namespace irs {
namespace {

constexpr float kSplitEps = 1.f / 1024.f;

std::vector<float> Subsample(const float* x, size_t n, size_t d, size_t keep,
                             int32_t seed) {
  std::vector<int32_t> perm(n);
  RandomPermutation(perm, seed);
  std::vector<float> out(keep * d);
  for (size_t i = 0; i < keep; ++i) {
    std::memcpy(out.data() + i * d, x + static_cast<size_t>(perm[i]) * d,
                d * sizeof(float));
  }
  return out;
}

void ComputeCentroids(size_t d, size_t k, size_t n, const float* x,
                      const int64_t* assign, float* hassign, float* centroids) {
  std::memset(centroids, 0, sizeof(float) * d * k);
  for (size_t i = 0; i < n; i++) {
    const int64_t ci = assign[i];
    SDB_ASSERT(ci >= 0 && static_cast<size_t>(ci) < k);
    hassign[ci] += 1.0f;
    const float* xi = x + i * d;
    float* c = centroids + ci * d;
    for (size_t j = 0; j < d; j++) {
      c[j] += xi[j];
    }
  }
  for (size_t ci = 0; ci < k; ci++) {
    if (hassign[ci] == 0) {
      continue;
    }
    const float norm = 1 / hassign[ci];
    float* c = centroids + ci * d;
    for (size_t j = 0; j < d; j++) {
      c[j] *= norm;
    }
  }
}

void SplitClusters(size_t d, size_t k, size_t n, float* hassign,
                   float* centroids) {
  SDB_ASSERT(n > k);
  VectorRandom rng{1234};
  for (size_t ci = 0; ci < k; ci++) {
    if (hassign[ci] != 0) {
      continue;
    }
    size_t cj = 0;
    const size_t max_tries = 10 * k;
    size_t tries = 0;
    bool found = false;
    for (; tries < max_tries; cj = (cj + 1) % k) {
      const auto p =
        static_cast<float>((hassign[cj] - 1.0) / static_cast<float>(n - k));
      const float r = rng.Float();
      if (r < p) {
        found = true;
        break;
      }
      tries++;
    }
    if (!found) {
      cj = 0;
      for (size_t j = 1; j < k; j++) {
        if (hassign[j] > hassign[cj]) {
          cj = j;
        }
      }
    }
    std::memcpy(centroids + ci * d, centroids + cj * d, sizeof(float) * d);
    for (size_t j = 0; j < d; j++) {
      if (j % 2 == 0) {
        centroids[ci * d + j] *= 1 + kSplitEps;
        centroids[cj * d + j] *= 1 - kSplitEps;
      } else {
        centroids[ci * d + j] *= 1 - kSplitEps;
        centroids[cj * d + j] *= 1 + kSplitEps;
      }
    }
    hassign[ci] = hassign[cj] / 2;
    hassign[cj] -= hassign[ci];
  }
}

double NormalQuantile(double p) {
  constexpr double a[] = {
    -3.969683028665376e+01, 2.209460984245205e+02,  -2.759285104469687e+02,
    1.383577518672690e+02,  -3.066479806614716e+01, 2.506628277459239e+00,
  };
  constexpr double b[] = {
    -5.447609879822406e+01, 1.615858368580409e+02,  -1.556989798598866e+02,
    6.680131188771972e+01,  -1.328068155288572e+01,
  };
  constexpr double c[] = {
    -7.784894002430293e-03, -3.223964580411365e-01, -2.400758277161838e+00,
    -2.549732539343734e+00, 4.374664141464968e+00,  2.938163982698783e+00,
  };
  constexpr double d[] = {
    7.784695709041462e-03,
    3.224671290700398e-01,
    2.445134137142996e+00,
    3.754408661907416e+00,
  };
  constexpr double kLow = 0.02425;
  constexpr double kHigh = 1.0 - kLow;
  if (p < kLow) {
    const double q = std::sqrt(-2.0 * std::log(p));
    return (((((c[0] * q + c[1]) * q + c[2]) * q + c[3]) * q + c[4]) * q +
            c[5]) /
           ((((d[0] * q + d[1]) * q + d[2]) * q + d[3]) * q + 1.0);
  }
  if (p <= kHigh) {
    const double q = p - 0.5;
    const double r = q * q;
    return (((((a[0] * r + a[1]) * r + a[2]) * r + a[3]) * r + a[4]) * r +
            a[5]) *
           q /
           (((((b[0] * r + b[1]) * r + b[2]) * r + b[3]) * r + b[4]) * r + 1.0);
  }
  const double q = std::sqrt(-2.0 * std::log(1.0 - p));
  return -(((((c[0] * q + c[1]) * q + c[2]) * q + c[3]) * q + c[4]) * q +
           c[5]) /
         ((((d[0] * q + d[1]) * q + d[2]) * q + d[3]) * q + 1.0);
}

double Chi2Quantile(int p, double alpha) {
  const double z = NormalQuantile(alpha);
  const double t = 1.0 - 2.0 / (9.0 * p) + z * std::sqrt(2.0 / (9.0 * p));
  return p * t * t * t;
}

std::vector<float> AdThresholds(int d, double epsilon) {
  std::vector<float> coeff(d + 1);
  for (int p = 1; p <= d; p++) {
    coeff[p] = static_cast<float>(Chi2Quantile(p, 1.0 - epsilon) / d);
  }
  return coeff;
}

void Pdxify(const float* y, int k, int d_trail, int block, float* out) {
  const int full = d_trail / block;
  const int tail = d_trail % block;
  size_t offset = 0;
  for (int b = 0; b < full; ++b) {
    const size_t src = static_cast<size_t>(b) * block;
    for (int j = 0; j < k; ++j) {
      std::memcpy(out + offset, y + static_cast<size_t>(j) * d_trail + src,
                  block * sizeof(float));
      offset += block;
    }
  }
  if (tail > 0) {
    const size_t src = static_cast<size_t>(full) * block;
    for (int j = 0; j < k; ++j) {
      std::memcpy(out + offset, y + static_cast<size_t>(j) * d_trail + src,
                  tail * sizeof(float));
      offset += tail;
    }
  }
}

void PartialNorms(const float* x, int n, int d, int p, float* norms) {
  for (int i = 0; i < n; ++i) {
    float s = 0.0f;
    const float* row = x + static_cast<size_t>(i) * d;
    for (int m = 0; m < p; ++m) {
      s += row[m] * row[m];
    }
    norms[i] = s;
  }
}

template<size_t W>
IRS_FORCE_INLINE float BlockL2(const float* x, const float* y, int n) noexcept {
  using F = simd::Vec<float, W>;
  F acc{};
  int m = 0;
  for (; m + static_cast<int>(W) <= n; m += static_cast<int>(W)) {
    const auto diff = simd::Load<F>(x + m) - simd::Load<F>(y + m);
    acc = __builtin_elementwise_fma(diff, diff, acc);
  }
  float result = 0.f;
  if constexpr (W == 16) {
    result = simd::ReduceAdd(acc);
  } else {
    result = simd::ReduceAddPairs(acc);
  }
  for (; m < n; ++m) {
    const float diff = x[m] - y[m];
    result += diff * diff;
  }
  return result;
}

struct BlockLayout {
  std::vector<int> dims;
  std::vector<int> ends;
};

BlockLayout MakeBlockLayout(int d, int d_prime, int block) {
  BlockLayout layout;
  const int d_trail = d - d_prime;
  const int full = d_trail / block;
  const int tail = d_trail % block;
  const int blocks = full + (tail > 0 ? 1 : 0);
  layout.dims.assign(blocks, block);
  layout.ends.resize(blocks);
  for (int b = 0; b < full; ++b) {
    layout.ends[b] = d_prime + (b + 1) * block;
  }
  if (tail > 0) {
    layout.dims[full] = tail;
    layout.ends[full] = d;
  }
  return layout;
}

constexpr int kPdxBlock = 64;
constexpr int kDPrimeMin = 16;
constexpr float kDPrimeFraction = 0.125f;
constexpr float kDPrimeAdjust = 0.20f;
constexpr float kPruningLow = 0.95f;
constexpr float kPruningHigh = 0.97f;
constexpr float kAdEpsilonFactor = 1.0f;
constexpr int kXBatch = 4096;
constexpr int kYBatch = 1024;

struct AssignScratch {
  std::vector<float> y_trail;
  std::vector<float> y_pdx;
  std::vector<float> x_norms;
  std::vector<float> y_norms;
  std::vector<float> partial_ip;
};

struct PairCounts {
  int64_t total = 0;
  int64_t pruned = 0;
};

template<typename BlockKernel>
IRS_FORCE_INLINE PairCounts AssignPruned(const float* x, int n, int d,
                                         const float* y, int k, float* tau,
                                         int32_t* assignments, int d_prime,
                                         const float* ad_coeff,
                                         AssignScratch& s,
                                         BlockKernel&& block_l2) {
  const int d_trail = d - d_prime;
  const auto layout = MakeBlockLayout(d, d_prime, kPdxBlock);
  const int n_blocks = static_cast<int>(layout.dims.size());
  s.y_trail.resize(static_cast<size_t>(k) * d_trail);
  s.y_pdx.resize(static_cast<size_t>(k) * d_trail);
  for (int j = 0; j < k; ++j) {
    std::memcpy(s.y_trail.data() + static_cast<size_t>(j) * d_trail,
                y + static_cast<size_t>(j) * d + d_prime,
                d_trail * sizeof(float));
  }
  Pdxify(s.y_trail.data(), k, d_trail, kPdxBlock, s.y_pdx.data());
  s.x_norms.resize(n);
  PartialNorms(x, n, d, d_prime, s.x_norms.data());
  s.y_norms.resize(k);
  PartialNorms(y, k, d, d_prime, s.y_norms.data());
  PairCounts counts;
  const int bx_max = std::min(kXBatch, n);
  const int by_max = std::min(kYBatch, k);
  s.partial_ip.resize(static_cast<size_t>(bx_max) * by_max);
  for (int xi = 0; xi < n; xi += kXBatch) {
    const int bx = std::min(kXBatch, n - xi);
    for (int yj = 0; yj < k; yj += kYBatch) {
      const int by = std::min(kYBatch, k - yj);
      {
        const float alpha = 1.0f;
        const float beta = 0.0f;
        sgemm_("Transpose", "Not transpose", &by, &bx, &d_prime, &alpha,
               y + static_cast<size_t>(yj) * d, &d,
               x + static_cast<size_t>(xi) * d, &d, &beta, s.partial_ip.data(),
               &by);
      }
      for (int i = 0; i < bx; ++i) {
        const float xnp = s.x_norms[xi + i];
        float tau_i = tau[xi + i];
        int32_t best_j = assignments[xi + i];
        const float* xrow = x + static_cast<size_t>(xi + i) * d;
        for (int j = 0; j < by; ++j) {
          ++counts.total;
          float pd = xnp + s.y_norms[yj + j] -
                     2.0f * s.partial_ip[static_cast<size_t>(i) * by + j];
          if (pd < 0.0f) {
            pd = 0.0f;
          }
          if (pd > ad_coeff[d_prime] * tau_i) {
            ++counts.pruned;
            continue;
          }
          double dist = pd;
          bool keep = true;
          size_t pdx_offset = 0;
          for (int b = 0; b < n_blocks; ++b) {
            const int in_block = layout.dims[b];
            const int end = layout.ends[b];
            const float* xblk = xrow + (end - in_block);
            const float* yblk = s.y_pdx.data() + pdx_offset +
                                static_cast<size_t>(yj + j) * in_block;
            dist += block_l2(xblk, yblk, in_block);
            pdx_offset += static_cast<size_t>(k) * in_block;
            if (dist > static_cast<double>(ad_coeff[end]) * tau_i) {
              keep = false;
              break;
            }
          }
          if (keep && dist < tau_i) {
            tau_i = static_cast<float>(dist);
            best_j = static_cast<int32_t>(yj + j);
          }
        }
        tau[xi + i] = tau_i;
        assignments[xi + i] = best_j;
      }
    }
  }
  return counts;
}

#if defined(__x86_64__)
IRS_TARGET_AVX512 PairCounts AssignPruned512(const float* x, int n, int d,
                                             const float* y, int k, float* tau,
                                             int32_t* assignments, int d_prime,
                                             const float* ad_coeff,
                                             AssignScratch& s) {
  return AssignPruned(x, n, d, y, k, tau, assignments, d_prime, ad_coeff, s,
                      [](const float* a, const float* b, int m)
                        IRS_FORCE_INLINE { return BlockL2<16>(a, b, m); });
}
#endif

PairCounts AssignPrunedDispatch(const float* x, int n, int d, const float* y,
                                int k, float* tau, int32_t* assignments,
                                int d_prime, const float* ad_coeff,
                                AssignScratch& s) {
#if defined(__x86_64__)
  if (HasAvx512()) {
    return AssignPruned512(x, n, d, y, k, tau, assignments, d_prime, ad_coeff,
                           s);
  }
  return AssignPruned(x, n, d, y, k, tau, assignments, d_prime, ad_coeff, s,
                      [](const float* a, const float* b, int m)
                        IRS_FORCE_INLINE { return BlockL2<8>(a, b, m); });
#else
  return AssignPruned(x, n, d, y, k, tau, assignments, d_prime, ad_coeff, s,
                      [](const float* a, const float* b, int m)
                        IRS_FORCE_INLINE {
                          float sum = 0.0f;
                          for (int i = 0; i < m; ++i) {
                            const float diff = a[i] - b[i];
                            sum += diff * diff;
                          }
                          return sum;
                        });
#endif
}

int AdaptDPrime(int d, int d_prime, PairCounts counts) {
  SDB_ASSERT(counts.total > 0);
  const float rate =
    static_cast<float>(counts.pruned) / static_cast<float>(counts.total);
  int next = d_prime;
  if (rate > kPruningHigh) {
    next = static_cast<int>(std::lround(d_prime * (1.0f - kDPrimeAdjust)));
  } else if (rate < kPruningLow) {
    next = static_cast<int>(std::lround(d_prime * (1.0f + kDPrimeAdjust)));
  }
  next = std::max(kDPrimeMin, next);
  return std::min(d / 2, next);
}

}  // namespace

std::vector<float> TrainLloyd(const float* x, size_t n, size_t d, size_t k,
                              const KMeansParams& params) {
  SDB_ASSERT(n >= k);
  std::vector<float> sampled;
  if (n > k * params.max_points_per_centroid) {
    const size_t keep = k * params.max_points_per_centroid;
    sampled = Subsample(x, n, d, keep, params.seed);
    x = sampled.data();
    n = keep;
  }
  if (n == k) {
    return {x, x + d * k};
  }
  std::vector<int64_t> assign(n);
  std::vector<float> dis(n);
  std::vector<float> hassign(k);
  const bool lower_is_better = !params.inner_product;
  float best_obj = lower_is_better ? HUGE_VALF : -HUGE_VALF;
  std::vector<float> best_centroids;
  std::vector<float> centroids(d * k);
  const auto seed = static_cast<uint64_t>(params.seed);
  std::vector<int32_t> perm(n);
  for (uint32_t redo = 0; redo < params.nredo; redo++) {
    RandomPermutation(
      perm,
      static_cast<int64_t>(seed + 1 + static_cast<int64_t>(redo) * 15486557L));
    for (size_t i = 0; i < k; i++) {
      std::memcpy(centroids.data() + i * d,
                  x + static_cast<size_t>(perm[i]) * d, d * sizeof(float));
    }
    if (params.spherical) {
      RenormL2(centroids.data(), k, d);
    }
    float obj = 0;
    float prev_obj = 0;
    for (uint32_t i = 0; i < params.niter; i++) {
      if (params.inner_product) {
        NearestIP(x, n, centroids.data(), k, d, dis.data(), assign.data());
      } else {
        NearestL2(x, n, centroids.data(), k, d, dis.data(), assign.data());
      }
      obj = 0;
      for (size_t j = 0; j < n; j++) {
        obj += dis[j];
      }
      std::fill(hassign.begin(), hassign.end(), 0.f);
      ComputeCentroids(d, k, n, x, assign.data(), hassign.data(),
                       centroids.data());
      SplitClusters(d, k, n, hassign.data(), centroids.data());
      if (params.spherical) {
        RenormL2(centroids.data(), k, d);
      }
      if (i > 0) {
        const double change = prev_obj == 0
                                ? std::numeric_limits<double>::max()
                                : std::abs(prev_obj - obj) / std::abs(prev_obj);
        if (change <= 0.0) {
          break;
        }
      }
      prev_obj = obj;
    }
    if (params.nredo > 1) {
      if (lower_is_better ? obj < best_obj : obj > best_obj) {
        best_centroids = centroids;
        best_obj = obj;
      }
    }
  }
  if (params.nredo > 1) {
    return best_centroids;
  }
  return centroids;
}

std::vector<float> TrainSuperKMeans(const float* x, size_t n_in, size_t d_in,
                                    size_t k_in, const KMeansParams& params,
                                    const float* rotation) {
  SDB_ASSERT(n_in >= k_in);
  const auto d = static_cast<int>(d_in);
  const auto k = static_cast<int>(k_in);
  std::vector<float> sampled;
  if (n_in > k_in * params.max_points_per_centroid) {
    const size_t keep = k_in * params.max_points_per_centroid;
    sampled = Subsample(x, n_in, d_in, keep, params.seed);
    x = sampled.data();
    n_in = keep;
  }
  const auto n = static_cast<int>(n_in);
  const std::vector<float> made =
    rotation ? std::vector<float>{}
             : MakeRotation(d_in, static_cast<uint32_t>(params.seed));
  const float* r = rotation ? rotation : made.data();
  std::vector<float> xt(n_in * d_in);
  ApplyRotation(r, d_in, n_in, x, xt.data());
  sampled = {};
  std::vector<float> yt(k_in * d_in);
  {
    std::vector<int32_t> perm(n_in);
    RandomPermutation(perm, static_cast<int64_t>(params.seed) + 1);
    for (int j = 0; j < k; ++j) {
      std::memcpy(yt.data() + static_cast<size_t>(j) * d,
                  xt.data() + static_cast<size_t>(perm[j]) * d,
                  sizeof(float) * d);
    }
    if (params.spherical) {
      RenormL2(yt.data(), k_in, d_in);
    }
  }
  int d_prime = std::max(
    kDPrimeMin, static_cast<int>(static_cast<float>(d) * kDPrimeFraction));
  d_prime = std::min(d_prime, d / 2);
  const auto ad_coeff =
    AdThresholds(d, static_cast<double>(kAdEpsilonFactor) / d);
  std::vector<int32_t> assignments(n_in, 0);
  std::vector<float> best(n_in, std::numeric_limits<float>::max());
  std::vector<float> hassign(k_in);
  std::vector<int64_t> labels(n_in);
  std::vector<float> distances(n_in);
  AssignScratch scratch;
  for (uint32_t iter = 0; iter < params.niter; ++iter) {
    PairCounts counts;
    if (iter == 0) {
      NearestL2(xt.data(), n_in, yt.data(), k_in, d_in, distances.data(),
                labels.data());
      for (int i = 0; i < n; ++i) {
        assignments[i] = static_cast<int32_t>(labels[i]);
        best[i] = distances[i];
      }
    } else {
      for (int i = 0; i < n; ++i) {
        const float* xrow = xt.data() + static_cast<size_t>(i) * d;
        const float* yrow = yt.data() + static_cast<size_t>(assignments[i]) * d;
        float tau = 0.0f;
        for (int m = 0; m < d; ++m) {
          const float diff = xrow[m] - yrow[m];
          tau += diff * diff;
        }
        best[i] = tau;
      }
      counts = AssignPrunedDispatch(xt.data(), n, d, yt.data(), k, best.data(),
                                    assignments.data(), d_prime,
                                    ad_coeff.data(), scratch);
    }
    std::fill(hassign.begin(), hassign.end(), 0.0f);
    for (int i = 0; i < n; ++i) {
      labels[i] = static_cast<int64_t>(assignments[i]);
    }
    ComputeCentroids(d_in, k_in, n_in, xt.data(), labels.data(), hassign.data(),
                     yt.data());
    if (n > k) {
      SplitClusters(d_in, k_in, n_in, hassign.data(), yt.data());
    }
    if (params.spherical) {
      RenormL2(yt.data(), k_in, d_in);
    }
    if (iter != 0) {
      d_prime = AdaptDPrime(d, d_prime, counts);
    }
  }
  std::vector<float> centroids(k_in * d_in);
  ApplyRotationTransposed(r, d_in, k_in, yt.data(), centroids.data());
  return centroids;
}

}  // namespace irs
