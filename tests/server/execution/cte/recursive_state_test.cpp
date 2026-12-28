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

#include <gtest/gtest.h>

#include <limits>

#include "server/execution/cte/recursive_state.hpp"

namespace sdb {
namespace {

using duckdb::idx_t;
using duckdb::RecursiveCTEMetricDistribution;

TEST(RecursiveCteMetricsTest, MedianUpperBoundAtEveryBucketBoundary) {
  RecursiveCTEMetricDistribution empty;
  EXPECT_EQ(empty.MedianUpperBound(), 0);
  const auto upper_bound = [](idx_t value) {
    RecursiveCTEMetricDistribution distribution;
    distribution.Add(value);
    return distribution.MedianUpperBound();
  };
  EXPECT_EQ(upper_bound(0), 0);
  constexpr auto kLast = RecursiveCTEMetricDistribution::BIT_COUNT - 1;
  for (idx_t bit = 0; bit < kLast; ++bit) {
    EXPECT_EQ(upper_bound(idx_t{1} << bit), (idx_t{1} << (bit + 1)) - 1) << bit;
  }
  constexpr auto kMax = std::numeric_limits<idx_t>::max();
  EXPECT_EQ(upper_bound(idx_t{1} << kLast), kMax);
  EXPECT_EQ(upper_bound(kMax), kMax);
}

}  // namespace
}  // namespace sdb
