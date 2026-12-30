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

#include "iresearch/utils/error/sql_exception.hpp"
#include "server/planner/planner.hpp"
#include "server/session/connection.hpp"
#include "server/session/connection_context.hpp"
#include "tests/server/engine_context.hpp"

namespace {

double MultiplyAdd(double a, double b, double c) { return a * b + c; }

TEST(ConnectionContextTest, ItsHeadersLeaveMultiplyAddFused) {
#if !defined(__FMA__) && !defined(__aarch64__)
  GTEST_SKIP() << "no fused multiply-add in this instruction set";
#endif
  const volatile double x = 1 + 0x1p-52;
  EXPECT_EQ(MultiplyAdd(x, x, -(1 + 0x1p-51)), 0x1p-104);
}

TEST(ConnectionContextTest, SqlIsPlannedOnlyWhileAQueryRuns) {
  duckdb::Connection con;
  sdb::test::BeginStatement(*con.context);
  EXPECT_THROW(duckdb::Planner{*con.context}, irs::SqlException);
}

}  // namespace
