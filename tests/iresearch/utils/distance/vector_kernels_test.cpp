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

#include <algorithm>
#include <cmath>
#include "iresearch/utils/distance/array_kernels.hpp"
#include "iresearch/formats/vector_distance.hpp"
#include "iresearch/utils/distance/vector_kernels.hpp"
#include <random>
#include <vector>

#include "tests/iresearch/tests_shared.hpp"

namespace {

std::vector<float> Normal(size_t n, uint32_t seed) {
  std::mt19937 rng{seed};
  std::normal_distribution<float> nd{0.f, 1.f};
  std::vector<float> v(n);
  for (auto& x : v) {
    x = nd(rng);
  }
  return v;
}

std::vector<size_t> Dims() {
  std::vector<size_t> dims;
  for (size_t d = 0; d <= 260; ++d) {
    dims.push_back(d);
  }
  for (const size_t d : {383, 384, 512, 768, 1000, 1024, 1536}) {
    dims.push_back(d);
  }
  return dims;
}

TEST(vector_kernels_test, distances_match_a_double_reference) {
  const auto x = Normal(1600, 1);
  const auto y = Normal(1600, 2);
  for (const size_t d : Dims()) {
    for (const size_t off : {0, 1, 3}) {
      const float* a = x.data() + off;
      const float* b = y.data() + 2 * off;
      double ip = 0;
      double ip_abs = 0;
      double l2 = 0;
      double norm = 0;
      double norm_b = 0;
      double l1 = 0;
      for (size_t i = 0; i < d; ++i) {
        const double p = double{a[i]} * b[i];
        ip += p;
        ip_abs += std::abs(p);
        l2 += (double{a[i]} - b[i]) * (double{a[i]} - b[i]);
        norm += double{a[i]} * a[i];
        norm_b += double{b[i]} * b[i];
        l1 += std::abs(double{a[i]} - b[i]);
      }
      const double eps = 1e-5;
      EXPECT_NEAR(irs::InnerProduct(a, b, d), ip, eps * (1 + ip_abs)) << d;
      EXPECT_NEAR(irs::L2Sqr(a, b, d), l2, eps * (1 + l2)) << d;
      EXPECT_NEAR(irs::NormL2Sqr(a, d), norm, eps * (1 + norm)) << d;
      EXPECT_NEAR(irs::L1Distance(a, b, d), l1, eps * (1 + l1)) << d;
      const double denominator = std::sqrt(norm * norm_b);
      const double cosine =
        denominator == 0 ? 0 : std::clamp(ip / denominator, -1.0, 1.0);
      const auto sums = irs::vector_kernels::CosineSumsOf(a, b, d);
      for (const float similarity :
           {irs::CosineSimilarity(a, b, d),
            irs::CosineFromSums(sums.dot, sums.norm_x, sums.norm_y)}) {
        EXPECT_NEAR(similarity, cosine,
                    eps * (1 + (denominator == 0 ? 0 : ip_abs / denominator)))
          << d;
      }
      EXPECT_EQ(irs::ComputeDistance<irs::VectorMetric::L2Sqr>(a, b, d),
                -irs::L2Sqr(a, b, d));
      EXPECT_EQ(irs::ComputeDistance<irs::VectorMetric::L1>(a, b, d),
                -irs::L1Distance(a, b, d));
      EXPECT_EQ(irs::ComputeDistance<irs::VectorMetric::InnerProduct>(a, b, d),
                irs::InnerProduct(a, b, d));
    }
  }
}

TEST(vector_kernels_test, batches_of_four_match_the_single_kernels) {
  const auto x = Normal(1600, 3);
  const auto y = Normal(4 * 1600 + 16, 4);
  for (const size_t d : Dims()) {
    const float* q = x.data() + 1;
    const float* rows[4] = {y.data(), y.data() + d + 1, y.data() + 2 * d + 5,
                            y.data() + 3 * d + 2};
    const auto ip = irs::InnerProduct4(q, rows, d);
    const auto l2 = irs::L2Sqr4(q, rows, d);
    for (size_t k = 0; k < 4; ++k) {
      const float want_ip = irs::InnerProduct(q, rows[k], d);
      const float want_l2 = irs::L2Sqr(q, rows[k], d);
      double scale = 1;
      for (size_t i = 0; i < d; ++i) {
        scale += std::abs(double{q[i]} * rows[k][i]);
      }
      EXPECT_NEAR(ip[k], want_ip, 1e-5 * scale) << d;
      EXPECT_NEAR(l2[k], want_l2, 1e-5 * (1 + want_l2)) << d;
    }
  }
}

TEST(vector_kernels_test, norms_of_rows_match_the_row_kernel) {
  for (const size_t d : {1, 3, 16, 17, 64, 100, 128}) {
    const auto v = Normal(37 * d, uint32_t(d));
    std::vector<float> norms(37);
    irs::NormsL2Sqr(v.data(), 37, d, norms.data());
    for (size_t i = 0; i < 37; ++i) {
      EXPECT_EQ(norms[i], irs::NormL2Sqr(v.data() + i * d, d)) << d;
    }
  }
}

TEST(vector_kernels_test, renorm_scales_rows_to_unit_length) {
  for (const size_t d : {1, 3, 16, 17, 64, 100, 128}) {
    auto v = Normal(9 * d, uint32_t(d) + 1);
    std::fill_n(v.data() + 4 * d, d, 0.f);
    irs::RenormL2(v.data(), 9, d);
    for (size_t i = 0; i < 9; ++i) {
      const float norm = irs::NormL2Sqr(v.data() + i * d, d);
      if (i == 4) {
        EXPECT_EQ(norm, 0.f);
      } else {
        EXPECT_NEAR(norm, 1.f, 1e-5f) << d;
      }
    }
  }
}

TEST(vector_kernels_test, float_array_functions_use_the_kernels) {
  const auto x = Normal(600, 5);
  const auto y = Normal(600, 6);
  for (const size_t d : {0, 1, 7, 16, 33, 128, 517}) {
    const float* a = x.data();
    const float* b = y.data();
    EXPECT_EQ(duckdb::InnerProductOp::Operation(a, b, d),
              irs::InnerProduct(a, b, d));
    EXPECT_EQ(duckdb::DistanceSquaredOp::Operation(a, b, d),
              irs::L2Sqr(a, b, d));
    EXPECT_EQ(duckdb::L1DistanceOp::Operation(a, b, d),
              irs::L1Distance(a, b, d));
    EXPECT_EQ(duckdb::NormSquaredOp::Operation(a, d), irs::NormL2Sqr(a, d));
    std::vector<double> xd(a, a + d);
    std::vector<double> yd(b, b + d);
    double ip = 0;
    double l2 = 0;
    double l1 = 0;
    double norm = 0;
    double norm_y = 0;
    for (size_t i = 0; i < d; ++i) {
      ip += xd[i] * yd[i];
      l2 += (xd[i] - yd[i]) * (xd[i] - yd[i]);
      l1 += std::abs(xd[i] - yd[i]);
      norm += xd[i] * xd[i];
      norm_y += yd[i] * yd[i];
    }
    const double cosine = d == 0 ? 0 : ip / std::sqrt(norm * norm_y);
    EXPECT_NEAR(duckdb::CosineSimilarityOp::Operation(a, b, d), cosine, 1e-5)
      << d;
    EXPECT_NEAR(duckdb::CosineSimilarityOp::Operation(xd.data(), yd.data(), d),
                cosine, 1e-12)
      << d;
    EXPECT_NEAR(duckdb::InnerProductOp::Operation(xd.data(), yd.data(), d), ip,
                1e-9 * (1 + std::abs(ip)));
    EXPECT_NEAR(duckdb::DistanceSquaredOp::Operation(xd.data(), yd.data(), d),
                l2, 1e-9 * (1 + l2));
    EXPECT_NEAR(duckdb::L1DistanceOp::Operation(xd.data(), yd.data(), d), l1,
                1e-9 * (1 + l1));
    EXPECT_NEAR(duckdb::NormSquaredOp::Operation(xd.data(), d), norm,
                1e-9 * (1 + norm));
  }
}

}  // namespace
