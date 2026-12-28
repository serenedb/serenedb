////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2016 by EMC Corporation, All Rights Reserved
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
/// Copyright holder is EMC Corporation
///
/// @author Andrey Abramov
/// @author Vasiliy Nabatchikov
////////////////////////////////////////////////////////////////////////////////

#include <algorithm>
#include <cmath>
#include <limits>

#include "iresearch/utils/math/arithmetic.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace math = irs::math;

namespace {

template<typename T>
class StdMinMaxTest : public testing::Test {
 protected:
  static constexpr T kNaN = std::numeric_limits<T>::quiet_NaN();

  static T AtRunTime(T value) {
    volatile T hidden = value;
    return hidden;
  }
  static T Min(T first, T second) {
    return std::min(AtRunTime(first), AtRunTime(second));
  }
  static T Max(T first, T second) {
    return std::max(AtRunTime(first), AtRunTime(second));
  }
};

using StdMinMaxTypes = testing::Types<float, double>;
TYPED_TEST_SUITE(StdMinMaxTest, StdMinMaxTypes);

TYPED_TEST(StdMinMaxTest, nan_stays_only_as_the_first_argument) {
  ASSERT_TRUE(std::isnan(this->Min(this->kNaN, 1)));
  ASSERT_TRUE(std::isnan(this->Max(this->kNaN, 1)));
  ASSERT_EQ(1, this->Min(1, this->kNaN));
  ASSERT_EQ(1, this->Max(1, this->kNaN));
}

TYPED_TEST(StdMinMaxTest, equal_zeros_give_the_first_argument) {
  ASSERT_FALSE(std::signbit(this->Min(0.0, -0.0)));
  ASSERT_TRUE(std::signbit(this->Min(-0.0, 0.0)));
  ASSERT_FALSE(std::signbit(this->Max(0.0, -0.0)));
  ASSERT_TRUE(std::signbit(this->Max(-0.0, 0.0)));
}

}  // namespace

TEST(math_utils, DivCeil64) {
  ASSERT_EQ(7, math::DivCeil64(49, 7));
  ASSERT_EQ(7, math::DivCeil64(48, 7));
  ASSERT_EQ(6, math::DivCeil64(41, 7));
  ASSERT_EQ(6, math::DivCeil64(42, 7));
  ASSERT_EQ(1, math::DivCeil64(2, 2));
  ASSERT_EQ(2, math::DivCeil64(3, 2));
  ASSERT_EQ(1, math::DivCeil64(5, 7));
  ASSERT_EQ(0, math::DivCeil64(0, 7));
  ASSERT_EQ(0, math::DivCeil64(0, 1));
  ASSERT_EQ(7, math::DivCeil64(7, 1));
  ASSERT_EQ(1, math::DivCeil64(std::numeric_limits<uint64_t>::max() / 2,
                               std::numeric_limits<uint64_t>::max() / 2));
  ASSERT_EQ(1, math::DivCeil64(-1 + std::numeric_limits<uint64_t>::max() / 2,
                               1 + std::numeric_limits<uint64_t>::max() / 2));
}

TEST(math_utils, proportion) {
  ASSERT_EQ(0, math::Proportion(100, 7, 0));
  ASSERT_EQ(0, math::Proportion(0, 7, 9));
  ASSERT_EQ(33, math::Proportion(100, 1, 3));
  ASSERT_EQ(100, math::Proportion(100, 3, 3));
  constexpr auto kMax = std::numeric_limits<uint64_t>::max();
  ASSERT_EQ(kMax / 2, math::Proportion(kMax, kMax / 2, kMax));
  ASSERT_EQ(kMax - 1, math::Proportion(kMax - 1, kMax, kMax));
}
