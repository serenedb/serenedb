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
#include <gtest/gtest.h>

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <iresearch/common/operator/comparison_operators.hpp>
#include <iresearch/common/sorting/rank_selection.hpp>
#include <iresearch/common/types/string_type.hpp>
#include <iresearch/main/client_context.hpp>
#include <iresearch/main/connection.hpp>
#include <iresearch/runtime/runtime.hpp>
#include <limits>
#include <random>
#include <span>
#include <string>
#include <vector>

namespace {

constexpr auto kLess = [](const auto& lhs, const auto& rhs) {
  return duckdb::LessThan::Operation(lhs, rhs);
};

class RankSelectionTest : public ::testing::Test {
 protected:
  template<typename T>
  std::vector<std::span<const T>> Cut(const std::vector<T>& values) {
    std::vector<std::span<const T>> lists;
    for (size_t begin = 0; begin != values.size();) {
      const size_t most = values.size() - begin;
      const size_t size =
        _rng() % 5 == 0 ? 0 : std::min<size_t>(1 + _rng() % 32'768, most);
      lists.push_back(std::span{values}.subspan(begin, size));
      begin += size;
    }
    return lists;
  }

  template<typename T, typename ValueOf = std::identity>
  void Check(const std::vector<T>& from, const ValueOf& value_of = {}) {
    using Value = std::remove_cvref_t<decltype(value_of(from.front()))>;
    const size_t size = from.size();
    SCOPED_TRACE(size);
    std::vector<Value> sorted;
    absl::c_transform(from, std::back_inserter(sorted), value_of);
    absl::c_sort(sorted, kLess);
    const std::vector<size_t> ranks{size - 1, size / 2,      0,
                                    size / 2, _rng() % size, _rng() % size};
    const auto lists = Cut(from);
    const auto selected =
      irs::RankSelection<Value>{*_connection.context}.Select(
        std::span<const std::span<const T>>{lists}, std::span{ranks}, value_of);
    ASSERT_EQ(ranks.size(), selected.size());
    for (size_t i = 0; i != ranks.size(); ++i) {
      ASSERT_FALSE(kLess(selected[i], sorted[ranks[i]])) << ranks[i];
      ASSERT_FALSE(kLess(sorted[ranks[i]], selected[i])) << ranks[i];
    }
  }

  template<typename T, typename Any>
  void CheckEveryMix(Any any) {
    for (const size_t size : {1, 2, 5000, 65'536, 65'537, 500'000}) {
      std::vector<T> values(size);
      absl::c_generate(values, any);
      ASSERT_NO_FATAL_FAILURE(Check(values));
      const T common = any();
      for (T& value : values) {
        value = _rng() % 100 != 0 ? common : value;
      }
      ASSERT_NO_FATAL_FAILURE(Check(values));
      const std::vector<T> few{any(), any(), any()};
      absl::c_generate(values, [&] { return few[_rng() % few.size()]; });
      absl::c_sort(values, kLess);
      ASSERT_NO_FATAL_FAILURE(Check(values));
    }
  }

  duckdb::Connection _connection{irs::Runtime::Get().Db()};
  std::mt19937_64 _rng{1};
};

TEST_F(RankSelectionTest, IntegersOfEveryWidth) {
  CheckEveryMix<int8_t>([&] { return static_cast<int8_t>(_rng()); });
  CheckEveryMix<uint16_t>([&] { return static_cast<uint16_t>(_rng()); });
  CheckEveryMix<int32_t>([&] { return static_cast<int32_t>(_rng()); });
  CheckEveryMix<int64_t>([&] { return static_cast<int64_t>(_rng()); });
}

TEST_F(RankSelectionTest, ManySmallIntegersCountedByManyThreads) {
  std::vector<int16_t> values(1'700'000);
  absl::c_generate(values, [&] { return static_cast<int16_t>(_rng()); });
  Check(values);
  absl::c_generate(values, [&] { return static_cast<int16_t>(_rng() % 3); });
  Check(values);
}

TEST_F(RankSelectionTest, FloatingPointsWithNaNAndInfinity) {
  CheckEveryMix<double>([&] {
    switch (_rng() % 8) {
      case 0:
        return std::numeric_limits<double>::quiet_NaN();
      case 1:
        return -std::numeric_limits<double>::infinity();
      case 2:
        return -0.0;
      default:
        return static_cast<double>(static_cast<int64_t>(_rng()));
    }
  });
}

TEST_F(RankSelectionTest, Texts) {
  std::vector<std::string> texts(3000);
  absl::c_generate(texts, [&] {
    return std::string(_rng() % 30, 'x') + std::to_string(_rng() % 5000);
  });
  CheckEveryMix<duckdb::string_t>(
    [&] { return duckdb::string_t{texts[_rng() % texts.size()]}; });
}

TEST_F(RankSelectionTest, ASampleThatMisleads) {
  constexpr size_t kSamples = size_t{1} << 12;
  std::vector<int64_t> values(300'000);
  absl::c_iota(values, 1);
  absl::c_shuffle(values, _rng);
  const size_t step = values.size() / kSamples;
  std::minstd_rand random;
  for (size_t i = 0; i != kSamples; ++i) {
    values[i * step + random() % step] = i < 2 ? 0 : int64_t{1} << 40;
  }
  Check(values);
}

TEST_F(RankSelectionTest, ValuesComputedFromTheListed) {
  std::vector<int32_t> values(300'000);
  absl::c_generate(values, [&] { return static_cast<int32_t>(_rng()); });
  Check(values, [](int32_t value) {
    return std::abs(static_cast<int64_t>(value) - 12'345);
  });
}

}  // namespace
