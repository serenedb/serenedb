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
#include <iresearch/formats/ivf/random.hpp>
#include <numeric>
#include <vector>

#include "tests_shared.hpp"

namespace {

TEST(vector_random_test, permutation_holds_every_index_once) {
  for (const size_t n : {1, 2, 7, 100, 5000}) {
    std::vector<int32_t> perm(n);
    irs::RandomPermutation(perm, 42);
    std::vector<int32_t> sorted = perm;
    std::sort(sorted.begin(), sorted.end());
    std::vector<int32_t> want(n);
    std::iota(want.begin(), want.end(), 0);
    EXPECT_EQ(sorted, want);
    std::vector<int32_t> again(n);
    irs::RandomPermutation(again, 42);
    EXPECT_EQ(perm, again);
    if (n > 7) {
      irs::RandomPermutation(again, 43);
      EXPECT_NE(perm, again);
      EXPECT_NE(perm, want);
    }
  }
}

TEST(vector_random_test, normal_values_have_unit_variance) {
  for (const size_t n : {size_t{1000}, size_t{200000}}) {
    std::vector<float> v(n);
    irs::RandomNormal(v, 7);
    double mean = 0;
    double sq = 0;
    for (const float x : v) {
      ASSERT_TRUE(std::isfinite(x));
      mean += x;
      sq += double{x} * x;
    }
    mean /= double(n);
    const double var = sq / double(n) - mean * mean;
    EXPECT_NEAR(mean, 0.0, 5.0 / std::sqrt(double(n)));
    EXPECT_NEAR(var, 1.0, 10.0 / std::sqrt(double(n)));
    std::vector<float> again(n);
    irs::RandomNormal(again, 7);
    EXPECT_EQ(v, again);
    irs::RandomNormal(again, 8);
    EXPECT_NE(v, again);
  }
}

TEST(vector_random_test, signs_are_balanced_unit_values) {
  std::vector<float> v(10000);
  irs::RandomSigns(v, 5);
  size_t positive = 0;
  for (const float x : v) {
    ASSERT_TRUE(x == 1.f || x == -1.f);
    positive += x > 0;
  }
  EXPECT_NEAR(double(positive), 5000.0, 300.0);
  std::vector<float> again(10000);
  irs::RandomSigns(again, 5);
  EXPECT_EQ(v, again);
}

TEST(vector_random_test, generator_stays_in_range) {
  irs::VectorRandom rng{1234};
  double sum = 0;
  for (int i = 0; i < 10000; ++i) {
    EXPECT_GE(rng.Int(), 0);
    const int32_t bounded = rng.Int(17);
    EXPECT_GE(bounded, 0);
    EXPECT_LT(bounded, 17);
    const float f = rng.Float();
    EXPECT_GE(f, 0.f);
    EXPECT_LE(f, 1.f);
    const double g = rng.Double();
    EXPECT_GE(g, 0.0);
    EXPECT_LE(g, 1.0);
    sum += g;
  }
  EXPECT_NEAR(sum / 10000.0, 0.5, 0.02);
}

}  // namespace
