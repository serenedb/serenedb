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

#include <absl/algorithm/container.h>

#include <cmath>
#include <span>
#include <vector>

#include "iresearch/formats/ivf/random.hpp"
#include "iresearch/formats/ivf/reservoir.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace {

TEST(vector_random_test, permutation_holds_every_index_once) {
  for (const size_t n : {1, 2, 7, 100, 5000}) {
    std::vector<int32_t> perm(n);
    irs::RandomPermutation(perm, 42);
    std::vector<int32_t> sorted = perm;
    absl::c_sort(sorted);
    std::vector<int32_t> want(n);
    absl::c_iota(want, 0);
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

TEST(vector_random_test, reservoir_keeps_every_row_while_there_is_room) {
  irs::VectorReservoir reservoir{4, 2, 42};
  for (int i = 0; i < 3; ++i) {
    float* slot = reservoir.Next();
    ASSERT_NE(slot, nullptr);
    slot[0] = static_cast<float>(i);
    slot[1] = static_cast<float>(10 * i);
  }
  EXPECT_EQ(reservoir.Seen(), 3);
  const auto rows = reservoir.Take();
  EXPECT_EQ(std::vector<float>(rows.begin(), rows.end()),
            (std::vector<float>{0, 0, 1, 10, 2, 20}));
  EXPECT_EQ(reservoir.Seen(), 0);
  *reservoir.Next() = 7;
  EXPECT_EQ(reservoir.Take().front(), 7);
}

TEST(vector_random_test, reservoir_keeps_every_row_equally_often) {
  constexpr size_t kRows = 1000;
  constexpr size_t kKept = 100;
  constexpr int kSeeds = 200;
  std::vector<int> taken(kRows);
  for (int seed = 0; seed < kSeeds; ++seed) {
    irs::VectorReservoir reservoir{kKept, 1, static_cast<uint64_t>(seed)};
    for (size_t i = 0; i < kRows; ++i) {
      if (float* slot = reservoir.Next()) {
        *slot = static_cast<float>(i);
      }
    }
    const auto rows = reservoir.Take();
    ASSERT_EQ(rows.size(), kKept);
    for (const float row : rows) {
      ++taken[static_cast<size_t>(row)];
    }
  }
  const int first_half =
    absl::c_accumulate(std::span{taken}.first(kRows / 2), 0);
  EXPECT_NEAR(first_half, kSeeds * int{kKept} / 2, 500);
}

}  // namespace
