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
#include <iresearch/formats/ivf/knn.hpp>
#include <limits>
#include <random>
#include <vector>

#include "tests_shared.hpp"

namespace {

std::vector<float> Clustered(size_t n, size_t d, uint32_t seed) {
  std::mt19937 rng{seed};
  std::normal_distribution<float> nd{0.f, 1.f};
  std::vector<float> centers(10 * d);
  for (auto& x : centers) {
    x = nd(rng) * 3.f;
  }
  std::vector<float> v(n * d);
  for (size_t i = 0; i < n; ++i) {
    const size_t c = rng() % 10;
    for (size_t j = 0; j < d; ++j) {
      v[i * d + j] = centers[c * d + j] + nd(rng);
    }
  }
  return v;
}

double Exact(const float* x, const float* y, size_t d, bool l2) {
  double s = 0;
  for (size_t i = 0; i < d; ++i) {
    s +=
      l2 ? (double{x[i]} - y[i]) * (double{x[i]} - y[i]) : double{x[i]} * y[i];
  }
  return s;
}

void CheckNearest(size_t nx, size_t ny, size_t d, bool l2, bool duplicates) {
  auto x = Clustered(nx, d, uint32_t(nx + d));
  auto y = Clustered(ny, d, uint32_t(3 * ny + d));
  if (duplicates) {
    for (size_t j = 1; j < ny; j += 3) {
      std::copy_n(y.data() + (j - 1) * d, d, y.data() + j * d);
    }
    for (size_t i = 0; i < nx; i += 5) {
      std::copy_n(y.data() + (i % ny) * d, d, x.data() + i * d);
    }
  }
  std::vector<float> dis(nx);
  std::vector<int64_t> ids(nx);
  if (l2) {
    irs::NearestL2(x.data(), nx, y.data(), ny, d, dis.data(), ids.data());
  } else {
    irs::NearestIP(x.data(), nx, y.data(), ny, d, dis.data(), ids.data());
  }
  double y_norm = 0;
  for (size_t j = 0; j < ny; ++j) {
    const float* yj = y.data() + j * d;
    y_norm = std::max(y_norm, Exact(yj, yj, d, false));
  }
  for (size_t i = 0; i < nx; ++i) {
    const float* xi = x.data() + i * d;
    double best = l2 ? std::numeric_limits<double>::max()
                     : std::numeric_limits<double>::lowest();
    for (size_t j = 0; j < ny; ++j) {
      const double v = Exact(xi, y.data() + j * d, d, l2);
      best = l2 ? std::min(best, v) : std::max(best, v);
    }
    const double scale = 1 + Exact(xi, xi, d, false) + y_norm;
    ASSERT_GE(ids[i], 0);
    ASSERT_LT(ids[i], int64_t(ny));
    const double got = Exact(xi, y.data() + ids[i] * d, d, l2);
    const double tol = 1e-5 * scale;
    ASSERT_NEAR(got, best, tol)
      << "nx=" << nx << " ny=" << ny << " d=" << d << " i=" << i;
    ASSERT_NEAR(dis[i], got, tol)
      << "nx=" << nx << " ny=" << ny << " d=" << d << " i=" << i;
  }
}

TEST(knn_test, nearest_matches_brute_force_on_every_path) {
  struct Case {
    size_t nx, ny, d;
    bool duplicates;
  };
  const Case cases[] = {
    {100, 16, 1, false},    {100, 16, 8, false},    {40000, 16, 2, false},
    {40000, 16, 3, false},  {40000, 16, 4, true},   {20000, 64, 8, false},
    {20000, 37, 16, true},  {12000, 64, 24, false}, {12000, 70, 32, false},
    {6000, 1500, 33, true}, {9000, 50, 40, false},  {3000, 300, 128, false},
  };
  for (const auto& c : cases) {
    ASSERT_NO_FATAL_FAILURE(CheckNearest(c.nx, c.ny, c.d, true, c.duplicates));
    ASSERT_NO_FATAL_FAILURE(CheckNearest(c.nx, c.ny, c.d, false, c.duplicates));
  }
}

TEST(knn_test, nearest_matches_brute_force_for_every_small_dimension) {
  for (size_t d = 1; d <= 33; ++d) {
    const size_t nx = (128000 / d / 24 + 1) * 24 + 7;
    ASSERT_NO_FATAL_FAILURE(CheckNearest(nx, 37, d, true, false));
    ASSERT_NO_FATAL_FAILURE(CheckNearest(nx, 37, d, false, false));
  }
}

TEST(knn_test, a_query_equal_to_a_base_vector_is_at_distance_zero) {
  constexpr size_t ny = 79;
  constexpr size_t nx = 32768;
  for (const size_t d : {4, 8, 12, 16}) {
    const auto y = Clustered(ny, d, uint32_t(d));
    std::vector<float> x(nx * d);
    for (size_t i = 0; i < nx; ++i) {
      std::copy_n(y.data() + (ny - 1 - i % 15) * d, d, x.data() + i * d);
    }
    std::vector<float> dis(nx);
    std::vector<int64_t> ids(nx);
    irs::NearestL2(x.data(), nx, y.data(), ny, d, dis.data(), ids.data());
    for (size_t i = 0; i < nx; ++i) {
      const float* xi = x.data() + i * d;
      ASSERT_EQ(ids[i], int64_t(ny - 1 - i % 15)) << "d=" << d << " i=" << i;
      ASSERT_GE(dis[i], 0.f) << "d=" << d << " i=" << i;
      ASSERT_LE(dis[i], 1e-5 * (1 + Exact(xi, xi, d, false)))
        << "d=" << d << " i=" << i;
    }
  }
}

TEST(knn_test, empty_base_reports_no_neighbour) {
  const auto x = Clustered(4, 8, 1);
  std::vector<float> dis(4);
  std::vector<int64_t> ids(4);
  irs::NearestL2(x.data(), 4, nullptr, 0, 8, dis.data(), ids.data());
  for (size_t i = 0; i < 4; ++i) {
    EXPECT_EQ(ids[i], -1);
    EXPECT_EQ(dis[i], std::numeric_limits<float>::max());
  }
  irs::NearestIP(x.data(), 4, nullptr, 0, 8, dis.data(), ids.data());
  for (size_t i = 0; i < 4; ++i) {
    EXPECT_EQ(ids[i], -1);
    EXPECT_EQ(dis[i], std::numeric_limits<float>::lowest());
  }
}

}  // namespace
