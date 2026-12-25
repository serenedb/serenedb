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

#include <algorithm>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <iresearch/common/allocator.hpp>
#include <iresearch/common/limits.hpp>
#include <iresearch/core_functions/aggregate/sketch_blob.hpp>
#include <iresearch/storage/arena_allocator.hpp>
#include <iresearch/utils/quantile/collector.hpp>
#include <iresearch/utils/quantile/dd_digest.hpp>
#include <iresearch/utils/quantile/key.hpp>
#include <iresearch/utils/quantile/kll_digest.hpp>
#include <iresearch/utils/quantile/spline_digest.hpp>
#include <iresearch/utils/quantile/t_digest.hpp>
#include <limits>
#include <random>
#include <span>
#include <string>
#include <utility>
#include <vector>

#include "tests_shared.hpp"

namespace {

using irs::quantile::Collector;
using irs::quantile::DdDigest;
using irs::quantile::KllDigest;
using irs::quantile::SplineDigest;
using irs::quantile::TDigest;
using irs::quantile::ZonedTime;

constexpr float kPositions[] = {0.001f, 0.01f, 0.05f, 0.1f,  0.25f, 0.4f,  0.5f,
                                0.6f,   0.75f, 0.9f,  0.95f, 0.99f, 0.999f};

struct Data {
  std::string name;
  std::vector<double> values;
};

std::vector<Data> Distributions(size_t count) {
  std::mt19937_64 random{42};
  const auto generate = [&](std::string name, auto&& next) {
    Data data{.name = std::move(name)};
    data.values.reserve(count);
    for (size_t i = 0; i != count; ++i) {
      data.values.push_back(next(i));
    }
    return data;
  };
  std::uniform_real_distribution<double> uniform{0, 1};
  std::normal_distribution<double> normal{0, 1};
  std::lognormal_distribution<double> lognormal{0, 2};
  std::vector<Data> data;
  data.push_back(generate("uniform", [&](size_t) { return uniform(random); }));
  data.push_back(generate("normal", [&](size_t) { return normal(random); }));
  data.push_back(
    generate("lognormal", [&](size_t) { return lognormal(random); }));
  data.push_back(
    generate("ascending", [](size_t i) { return static_cast<double>(i) + 1; }));
  data.push_back(generate(
    "descending", [&](size_t i) { return static_cast<double>(count - i); }));
  data.push_back(generate("two peaks", [&](size_t i) {
    return i % 2 == 0 ? normal(random) : 1000 + normal(random);
  }));
  data.push_back(generate("frequent values", [&](size_t i) {
    return i % 3 == 0 ? 0.5 : i % 7 == 0 ? 0.25 : uniform(random);
  }));
  data.push_back(generate(
    "few values", [](size_t i) { return static_cast<double>(i * i % 101); }));
  data.push_back(generate("shift", [&](size_t i) {
    return uniform(random) + (i < count / 2 ? 0 : 10);
  }));
  return data;
}

double RankError(const std::vector<double>& sorted, double value,
                 float position) {
  const auto size = static_cast<double>(sorted.size());
  const auto below =
    static_cast<double>(absl::c_lower_bound(sorted, value) - sorted.begin());
  const auto above =
    static_cast<double>(absl::c_upper_bound(sorted, value) - sorted.begin());
  const auto wanted = static_cast<double>(position) * size;
  if (wanted < below) {
    return (below - wanted) / size;
  }
  return wanted > above ? (wanted - above) / size : 0;
}

class Arena {
 public:
  duckdb::ArenaAllocator& operator*() { return _arena; }

 private:
  duckdb::ArenaAllocator _arena{duckdb::Allocator::DefaultAllocator()};
};

template<typename Digest>
Collector<double, Digest> Collect(std::span<const double> values,
                                  duckdb::ArenaAllocator& arena) {
  Collector<double, Digest> collector{};
  constexpr size_t kBatch = 2048;
  for (size_t first = 0; first < values.size(); first += kBatch) {
    collector.Add(
      values.subspan(first, std::min(kBatch, values.size() - first)), arena);
  }
  return collector;
}

template<typename Digest>
std::vector<double> Quantiles(Collector<double, Digest>& collector,
                              std::span<const float> positions) {
  std::vector<double> result(positions.size());
  collector.Quantiles(positions, result.data());
  return result;
}

template<typename Digest>
void ExpectRanksWithin(double bound) {
  for (const size_t count : {600, 5'000, 200'000}) {
    for (const auto& [name, values] : Distributions(count)) {
      auto sorted = values;
      absl::c_sort(sorted);
      Arena arena;
      auto collector = Collect<Digest>(values, *arena);
      const auto direct = Quantiles(collector, kPositions);
      const float ends[] = {0, 1};
      const auto bounds = Quantiles(collector, ends);
      EXPECT_EQ(sorted.front(), bounds[0]) << name;
      EXPECT_EQ(sorted.back(), bounds[1]) << name;
      EXPECT_TRUE(absl::c_is_sorted(direct)) << name;
      for (size_t i = 0; i != direct.size(); ++i) {
        EXPECT_LE(RankError(sorted, direct[i], kPositions[i]), bound)
          << name << " of " << count << " at " << kPositions[i];
      }

      constexpr size_t kParts = 7;
      Collector<double, Digest> merged{};
      for (size_t part = 0; part != kParts; ++part) {
        std::vector<double> own;
        for (size_t i = part; i < values.size(); i += kParts) {
          own.push_back(values[i]);
        }
        merged.Merge(Collect<Digest>(own, *arena), part % 2 == 0, *arena);
      }
      const auto combined = Quantiles(merged, kPositions);
      for (size_t i = 0; i != combined.size(); ++i) {
        EXPECT_LE(RankError(sorted, combined[i], kPositions[i]), 1.5 * bound)
          << name << " of " << count << " merged at " << kPositions[i];
      }
    }
  }
}

TEST(quantile_sketch_test, spline_keeps_ranks) {
  ExpectRanksWithin<SplineDigest<double>>(0.015);
}

TEST(quantile_sketch_test, kll_keeps_ranks) {
  ExpectRanksWithin<KllDigest<double>>(0.02);
}

TEST(quantile_sketch_test, tdigest_keeps_ranks) {
  ExpectRanksWithin<TDigest<double>>(0.03);
}

TEST(quantile_sketch_test, ddsketch_keeps_values) {
  for (const size_t count : {600, 200'000}) {
    for (const auto& [name, values] : Distributions(count)) {
      auto sorted = values;
      absl::c_sort(sorted);
      Arena arena;
      auto collector = Collect<DdDigest<double>>(values, *arena);
      const auto estimates = Quantiles(collector, kPositions);
      for (size_t i = 0; i != estimates.size(); ++i) {
        const auto rank =
          static_cast<size_t>(static_cast<double>(kPositions[i]) *
                              static_cast<double>(sorted.size() - 1));
        const auto low = sorted[rank == 0 ? 0 : rank - 1];
        const auto high = sorted[std::min(rank + 1, sorted.size() - 1)];
        EXPECT_GE(estimates[i], low - 0.0101 * std::abs(low) - 1e-9)
          << name << " at " << kPositions[i];
        EXPECT_LE(estimates[i], high + 0.0101 * std::abs(high) + 1e-9)
          << name << " at " << kPositions[i];
      }
    }
  }
}

TEST(quantile_sketch_test, few_values_are_exact) {
  std::vector<int32_t> values{10, 0, 2, 1};
  const float positions[] = {0.5, 0.4f, 0.1f};
  std::vector<int32_t> out(3);
  irs::quantile::ExactQuantiles(std::span{values},
                                std::span<const float>{positions}, out.data());
  EXPECT_EQ((std::vector<int32_t>{2, 1, 0}), out);
  for (const auto& [position, expected] :
       std::vector<std::pair<float, int32_t>>{
         {0, 0}, {0.5f, 2}, {0.75f, 4}, {1, 10}}) {
    irs::quantile::ExactQuantiles(
      std::span{values}, std::span<const float>{&position, 1}, out.data());
    EXPECT_EQ(expected, out[0]) << position;
  }
}

TEST(quantile_sketch_test, spline_is_exact_for_few_distinct_values) {
  Arena arena;
  Collector<int64_t, SplineDigest<int64_t>> collector{};
  std::vector<int64_t> values;
  for (int64_t i = 0; i != 100'000; ++i) {
    values.push_back((i * i % 97 - 48) * 1'000'000'000'000);
  }
  collector.Add(values, *arena);
  absl::c_sort(values);
  std::vector<int64_t> out(std::size(kPositions));
  collector.Quantiles(kPositions, out.data());
  for (size_t i = 0; i != out.size(); ++i) {
    const auto rank =
      static_cast<size_t>(static_cast<double>(kPositions[i]) *
                          static_cast<double>(values.size() - 1));
    EXPECT_EQ(values[rank], out[i]) << kPositions[i];
  }
}

TEST(quantile_sketch_test, integers_keep_every_digit) {
  constexpr int64_t kBase = 1'700'000'000'000'000'001;
  Arena arena;
  Collector<int64_t, SplineDigest<int64_t>> collector{};
  for (int64_t i = 0; i != 100'000; ++i) {
    collector.Add(kBase + i % 1000, *arena);
  }
  const float positions[] = {0, 0.5, 1};
  std::vector<int64_t> out(3);
  collector.Quantiles(positions, out.data());
  EXPECT_EQ(kBase, out[0]);
  EXPECT_NEAR(500, static_cast<double>(out[1] - kBase), 10);
  EXPECT_EQ(kBase + 999, out[2]);
}

TEST(quantile_sketch_test, arithmetic_survives_the_ends_of_a_type) {
  using irs::quantile::Before;
  using irs::quantile::Between;
  using irs::quantile::Distance;
  constexpr auto kMin = std::numeric_limits<int64_t>::min();
  constexpr auto kMax = std::numeric_limits<int64_t>::max();
  EXPECT_EQ(kMin, Between(kMin, kMax, 0));
  EXPECT_EQ(kMax, Between(kMin, kMax, 1));
  EXPECT_EQ(0x1p64, Distance(kMin, kMax));
  EXPECT_EQ(-1, Before<int64_t>(0));
  EXPECT_EQ(2, Between<int32_t>(1, 2, 0.5));
  EXPECT_EQ(-1, Between<int32_t>(-2, -1, 0.5));
  constexpr auto kLargest = std::numeric_limits<double>::max();
  EXPECT_EQ(0, Between(-kLargest, kLargest, 0.5));
  EXPECT_TRUE(std::isfinite(Distance(-kLargest, kLargest)));
  EXPECT_LT(0, Distance(0.0, std::numeric_limits<double>::denorm_min()));
  EXPECT_LT(Before(1.0), 1.0);
  const auto min = duckdb::NumericLimits<duckdb::hugeint_t>::Minimum();
  const auto max = duckdb::NumericLimits<duckdb::hugeint_t>::Maximum();
  EXPECT_EQ(min, Between(min, max, 0));
  EXPECT_EQ(max, Between(min, max, 1));
  EXPECT_EQ(duckdb::hugeint_t{6},
            Between(duckdb::hugeint_t{-6}, duckdb::hugeint_t{18}, 0.5));
}

TEST(quantile_sketch_test, spline_covers_extreme_values) {
  constexpr auto kLargest = std::numeric_limits<double>::max();
  std::mt19937_64 random{3};
  std::vector<double> values;
  for (size_t i = 0; i != 20'000; ++i) {
    const auto exponent = static_cast<int>(random() % 2000) - 1000;
    const auto sign = random() % 2 == 0 ? 1.0 : -1.0;
    values.push_back(sign *
                     std::ldexp(1.0 + 1e-9 * (random() % 1000), exponent));
  }
  values.push_back(kLargest);
  values.push_back(-kLargest);
  values.push_back(std::numeric_limits<double>::denorm_min());
  Arena arena;
  auto collector = Collect<SplineDigest<double>>(values, *arena);
  const float positions[] = {0, 0.1f, 0.5, 0.9f, 1};
  const auto out = Quantiles(collector, positions);
  EXPECT_EQ(-kLargest, out.front());
  EXPECT_EQ(kLargest, out.back());
  EXPECT_TRUE(absl::c_is_sorted(out));
  absl::c_sort(values);
  for (size_t i = 0; i != out.size(); ++i) {
    EXPECT_TRUE(std::isfinite(out[i]));
    EXPECT_LE(RankError(values, out[i], positions[i]), 0.05) << positions[i];
  }
}

template<typename Digest>
void ExpectReturnsInputs() {
  Arena arena;
  std::mt19937_64 random{9};
  std::vector<ZonedTime> values;
  for (size_t i = 0; i != 50'000; ++i) {
    values.push_back(ZonedTime{(random() % 1'000'000) << 24 | random() % 3600});
  }
  Collector<ZonedTime, Digest> collector{};
  collector.Add(values, *arena);
  Collector<ZonedTime, Digest> other{};
  other.Add(std::span<const ZonedTime>{values}.first(20'000), *arena);
  collector.Merge(other, false, *arena);
  std::vector<ZonedTime> out(std::size(kPositions));
  collector.Quantiles(kPositions, out.data());
  absl::c_sort(values);
  for (const auto value : out) {
    EXPECT_TRUE(absl::c_binary_search(values, value));
  }
}

TEST(quantile_sketch_test, zoned_times_are_returned_as_given) {
  ExpectReturnsInputs<SplineDigest<ZonedTime>>();
  ExpectReturnsInputs<KllDigest<ZonedTime>>();
}

template<typename Digest>
void ExpectSurvivesStorage() {
  for (const size_t count : {1, 512, 513, 100'000}) {
    for (const auto& [name, values] : Distributions(count)) {
      Arena arena;
      auto collector = Collect<Digest>(values, *arena);
      duckdb::SketchWriter writer{1};
      collector.Write(writer);
      const auto bytes = writer.Bytes();
      const duckdb::string_t blob{bytes};
      duckdb::SketchReader reader{blob, 1};
      Collector<double, Digest> restored{};
      restored.Read(reader, *arena);
      reader.Finish();
      EXPECT_EQ(Quantiles(collector, kPositions),
                Quantiles(restored, kPositions))
        << name << " of " << count;
      for (const auto size : {bytes.size() / 2, bytes.size() - 1}) {
        const duckdb::string_t part{bytes.substr(0, size)};
        const auto read = [&] {
          duckdb::SketchReader cut{part, 1};
          Collector<double, Digest>{}.Read(cut, *arena);
          cut.Finish();
        };
        EXPECT_THROW(read(), duckdb::InvalidInputException) << size;
      }
    }
  }
}

TEST(quantile_sketch_test, sketches_survive_storage) {
  ExpectSurvivesStorage<SplineDigest<double>>();
  ExpectSurvivesStorage<KllDigest<double>>();
  ExpectSurvivesStorage<DdDigest<double>>();
  ExpectSurvivesStorage<TDigest<double>>();
}

}  // namespace
