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

#include <cstddef>
#include <cstdint>
#include <limits>
#include <span>

#include "connector/space_filling_curve.hpp"
#include "gtest/gtest.h"

namespace irs::curve {
namespace {

TermCode EncodeTerm(const Point& point, const Options& options) {
  TermCode code{};
  const auto size = LeafCode(point, options, code.data());
  return PadTerm(std::span<const uint8_t>{code}.first(size));
}

bool Contains(std::span<const CodeInterval> intervals, const TermCode& term) {
  return absl::c_any_of(intervals, [&](const CodeInterval& interval) {
    return interval.min <= term && term <= interval.max;
  });
}

TEST(space_filling_curve_test,
     singleton_distinguishes_low_half_of_256_bit_key) {
  constexpr auto max = std::numeric_limits<uint64_t>::max();
  constexpr Point left{0, uint64_t{1} << 63, max, max - 1};
  constexpr Point right{0, uint64_t{1} << 63, max, max};
  for (const bool hilbert : {false, true}) {
    SCOPED_TRACE(hilbert);
    const Options options{.dimensions = 4, .max_level = 64, .hilbert = hilbert};
    EXPECT_EQ(TermSize(options), 32);
    const auto left_term = EncodeTerm(left, options);
    const auto right_term = EncodeTerm(right, options);
    EXPECT_NE(left_term, right_term);
    EXPECT_TRUE(absl::c_equal(std::span{left_term}.first<16>(),
                              std::span{right_term}.first<16>()));

    const auto intervals = CoverBox({.min = right, .max = right}, options, 1);
    ASSERT_EQ(intervals.size(), 1);
    EXPECT_EQ(intervals.front().min, right_term);
    EXPECT_EQ(intervals.front().max, right_term);
  }
}

TEST(space_filling_curve_test,
     box_cover_is_exact_or_conservative_under_budget) {
  constexpr uint64_t step = uint64_t{1} << 61;
  constexpr Box box{.min = {step, 2 * step}, .max = {5 * step, 6 * step}};
  for (const bool hilbert : {false, true}) {
    SCOPED_TRACE(hilbert);
    const Options options{.dimensions = 2, .max_level = 3, .hilbert = hilbert};
    EXPECT_EQ(TermSize(options), 4);
    const auto exact = CoverBox(box, options, 64);
    const auto coarse = CoverBox(box, options, 1);
    ASSERT_EQ(coarse.size(), 1);
    for (size_t i = 1; i < exact.size(); ++i) {
      EXPECT_LT(exact[i - 1].max, exact[i].min);
    }

    bool found_extra = false;
    for (uint64_t x = 0; x < 8; ++x) {
      for (uint64_t y = 0; y < 8; ++y) {
        const auto term = EncodeTerm({x * step, y * step}, options);
        const bool inside = 1 <= x && x <= 5 && 2 <= y && y <= 6;
        EXPECT_EQ(Contains(exact, term), inside) << x << ", " << y;
        const bool covered = Contains(coarse, term);
        EXPECT_TRUE(!inside || covered) << x << ", " << y;
        found_extra |= !inside && covered;
      }
    }
    EXPECT_TRUE(found_extra);
    EXPECT_TRUE(CoverBox({.min = {step}, .max = {0}}, options, 64).empty());
  }
}

}  // namespace
}  // namespace irs::curve
