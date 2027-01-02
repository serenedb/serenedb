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

#include <cmath>
#include <limits>
#include <random>
#include <vector>

#include "iresearch/formats/ivf/clustering.hpp"
#include "iresearch/formats/ivf/kmeans.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace {

irs::TrackedVector<float> Clustered(size_t clusters, size_t n, size_t d,
                                    uint32_t seed) {
  std::mt19937 rng{seed};
  std::normal_distribution<float> nd{0.f, 1.f};
  irs::TrackedVector<float> centers(clusters * d);
  for (auto& x : centers) {
    x = 5.f * nd(rng);
  }
  irs::TrackedVector<float> points(n * d);
  for (size_t i = 0; i < n; ++i) {
    const size_t c = rng() % clusters;
    for (size_t j = 0; j < d; ++j) {
      points[i * d + j] = centers[c * d + j] + nd(rng);
    }
  }
  return points;
}

double Objective(const irs::TrackedVector<float>& x,
                 const irs::TrackedVector<float>& c, size_t d) {
  double total = 0;
  for (size_t i = 0; i < x.size() / d; ++i) {
    double best = std::numeric_limits<double>::max();
    for (size_t j = 0; j < c.size() / d; ++j) {
      double s = 0;
      for (size_t t = 0; t < d; ++t) {
        const double diff = double{x[i * d + t]} - c[j * d + t];
        s += diff * diff;
      }
      best = std::min(best, s);
    }
    total += best;
  }
  return total;
}

void ExpectFinite(const irs::TrackedVector<float>& c, size_t k, size_t d) {
  ASSERT_EQ(c.size(), k * d);
  for (const float v : c) {
    ASSERT_TRUE(std::isfinite(v));
  }
}

TEST(kmeans_test, lloyd_is_deterministic_and_iterations_lower_the_objective) {
  const size_t d = 16;
  const size_t k = 12;
  const auto x = Clustered(20, 3000, d, 1);
  irs::KMeansParams one;
  one.niter = 1;
  irs::KMeansParams many;
  many.niter = 12;
  const auto a = irs::TrainLloyd(x.data(), 3000, d, k, one);
  const auto b = irs::TrainLloyd(x.data(), 3000, d, k, many);
  ExpectFinite(b, k, d);
  EXPECT_LT(Objective(x, b, d), Objective(x, a, d));
  EXPECT_EQ(b, irs::TrainLloyd(x.data(), 3000, d, k, many));
  many.seed = 99;
  EXPECT_NE(b, irs::TrainLloyd(x.data(), 3000, d, k, many));
}

TEST(kmeans_test, lloyd_redo_returns_one_of_its_runs) {
  const size_t d = 8;
  const size_t k = 24;
  const auto x = Clustered(40, 2000, d, 2);
  irs::KMeansParams many;
  many.niter = 4;
  many.nredo = 4;
  const auto best = irs::TrainLloyd(x.data(), 2000, d, k, many);
  ExpectFinite(best, k, d);
  size_t matches = 0;
  std::vector<irs::TrackedVector<float>> runs;
  for (uint32_t redo = 0; redo < many.nredo; ++redo) {
    irs::KMeansParams one = many;
    one.nredo = 1;
    one.seed = many.seed + static_cast<int32_t>(redo) * 15486557;
    runs.push_back(irs::TrainLloyd(x.data(), 2000, d, k, one));
    matches += runs.back() == best;
  }
  EXPECT_GE(matches, 1U);
  EXPECT_NE(runs[0], runs[1]);
}

TEST(kmeans_test, lloyd_inner_product_redo_returns_one_of_its_runs) {
  const size_t d = 8;
  const size_t k = 24;
  auto x = Clustered(40, 2000, d, 12);
  irs::NormalizeRows(x.data(), 2000, d);
  irs::KMeansParams many;
  many.niter = 4;
  many.nredo = 3;
  many.inner_product = true;
  many.spherical = true;
  const auto best = irs::TrainLloyd(x.data(), 2000, d, k, many);
  ExpectFinite(best, k, d);
  size_t matches = 0;
  for (uint32_t redo = 0; redo < many.nredo; ++redo) {
    irs::KMeansParams one = many;
    one.nredo = 1;
    one.seed = many.seed + static_cast<int32_t>(redo) * 15486557;
    matches += irs::TrainLloyd(x.data(), 2000, d, k, one) == best;
  }
  EXPECT_GE(matches, 1U);
}

TEST(kmeans_test, lloyd_with_as_many_points_as_centroids_returns_them) {
  const size_t d = 5;
  const auto x = Clustered(3, 7, d, 3);
  EXPECT_EQ(irs::TrainLloyd(x.data(), 7, d, 7, {}), x);
}

TEST(kmeans_test, lloyd_subsamples_large_inputs) {
  const size_t d = 4;
  const size_t k = 6;
  const auto x = Clustered(6, 2400, d, 4);
  irs::KMeansParams params;
  params.max_points_per_centroid = 20;
  params.niter = 10;
  const auto c = irs::TrainLloyd(x.data(), 2400, d, k, params);
  ExpectFinite(c, k, d);
  params.niter = 0;
  const auto init = irs::TrainLloyd(x.data(), 2400, d, k, params);
  EXPECT_LT(Objective(x, c, d), Objective(x, init, d));
}

TEST(kmeans_test, lloyd_splits_empty_clusters) {
  const size_t d = 3;
  irs::TrackedVector<float> x;
  for (size_t i = 0; i < 300; ++i) {
    const float v = float(i % 3) * 10.f;
    x.insert(x.end(), {v, -v, v * 0.5f});
  }
  irs::KMeansParams params;
  params.niter = 10;
  const auto c = irs::TrainLloyd(x.data(), 300, d, 9, params);
  ExpectFinite(c, 9, d);
  EXPECT_LT(Objective(x, c, d) / 300.0, 1e-2);
}

TEST(kmeans_test, spherical_lloyd_returns_unit_centroids) {
  const size_t d = 32;
  const size_t k = 10;
  auto x = Clustered(10, 600, d, 5);
  irs::NormalizeRows(x.data(), 600, d);
  irs::KMeansParams params;
  params.spherical = true;
  params.inner_product = true;
  params.niter = 10;
  const auto c = irs::TrainLloyd(x.data(), 600, d, k, params);
  ExpectFinite(c, k, d);
  for (size_t j = 0; j < k; ++j) {
    double norm = 0;
    for (size_t t = 0; t < d; ++t) {
      norm += double{c[j * d + t]} * c[j * d + t];
    }
    EXPECT_NEAR(norm, 1.0, 1e-4);
  }
}

TEST(kmeans_test, superkmeans_matches_its_rotation_and_lowers_the_objective) {
  const size_t d = 64;
  const size_t k = 16;
  const auto x = Clustered(24, 2000, d, 6);
  irs::KMeansParams params;
  params.niter = 1;
  const auto a = irs::TrainSuperKMeans(x.data(), 2000, d, k, params, nullptr);
  params.niter = 10;
  const auto b = irs::TrainSuperKMeans(x.data(), 2000, d, k, params, nullptr);
  ExpectFinite(b, k, d);
  EXPECT_LT(Objective(x, b, d), Objective(x, a, d));
  const auto rotation = irs::MakeRotation(d, uint32_t(params.seed));
  EXPECT_EQ(
    b, irs::TrainSuperKMeans(x.data(), 2000, d, k, params, rotation.data()));
}

TEST(kmeans_test, superkmeans_subsamples_spherical_data) {
  const size_t d = 48;
  const size_t k = 8;
  auto x = Clustered(8, 2400, d, 7);
  irs::NormalizeRows(x.data(), 2400, d);
  irs::KMeansParams params;
  params.niter = 8;
  params.max_points_per_centroid = 64;
  params.spherical = true;
  const auto c = irs::TrainSuperKMeans(x.data(), 2400, d, k, params, nullptr);
  ExpectFinite(c, k, d);
  for (size_t j = 0; j < k; ++j) {
    double norm = 0;
    for (size_t t = 0; t < d; ++t) {
      norm += double{c[j * d + t]} * c[j * d + t];
    }
    EXPECT_NEAR(norm, 1.0, 1e-4);
  }
}

TEST(kmeans_test, superkmeans_with_as_many_points_as_centroids_keeps_them) {
  const size_t d = 36;
  const size_t k = 16;
  const auto x = Clustered(4, k, d, 13);
  const auto c = irs::TrainSuperKMeans(x.data(), k, d, k, {}, nullptr);
  ExpectFinite(c, k, d);
  for (size_t i = 0; i < k; ++i) {
    double nearest = std::numeric_limits<double>::max();
    for (size_t j = 0; j < k; ++j) {
      double s = 0;
      for (size_t t = 0; t < d; ++t) {
        const double diff = double{x[i * d + t]} - c[j * d + t];
        s += diff * diff;
      }
      nearest = std::min(nearest, s);
    }
    EXPECT_LT(nearest, 1e-6) << "point " << i;
  }
}

TEST(kmeans_test, superkmeans_lowers_the_objective_for_short_and_long_tails) {
  for (const size_t d : {36, 80, 128}) {
    const size_t k = 16;
    const auto x = Clustered(24, 2000, d, uint32_t(d));
    irs::KMeansParams params;
    params.niter = 1;
    const auto a = irs::TrainSuperKMeans(x.data(), 2000, d, k, params, nullptr);
    params.niter = 8;
    const auto b = irs::TrainSuperKMeans(x.data(), 2000, d, k, params, nullptr);
    ExpectFinite(b, k, d);
    EXPECT_LT(Objective(x, b, d), Objective(x, a, d)) << "d=" << d;
  }
}

}  // namespace
