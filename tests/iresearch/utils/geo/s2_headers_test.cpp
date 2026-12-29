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

#include <s2/s2point.h>
#include <s2/s2polygon.h>
#include <s2/s2region_term_indexer.h>

#include "gtest/gtest.h"

namespace {

constexpr double kSquareRounded = 1 + 0x1p-51;
constexpr double kSquareRest = 0x1p-104;

double MultiplyAdd(double a, double b, double c) { return a * b + c; }

TEST(S2HeadersTest, OnlyTheirOwnCodeRoundsTheProduct) {
#if !defined(__FMA__) && !defined(__aarch64__)
  GTEST_SKIP() << "no fused multiply-add in this instruction set";
#endif
  const volatile double x = 1 + 0x1p-52;
  EXPECT_EQ(MultiplyAdd(x, x, -kSquareRounded), kSquareRest);
  EXPECT_EQ(S2Point(1, 0, x).DotProd(S2Point(-kSquareRounded, 0, x)), 0);
}

}  // namespace
