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

#include <memory>
#include <utility>
#include <vector>

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "server/execution/expression/executor.hpp"
#include "server/function/search/ts_offsets.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/expression/function.hpp"
#include "tests/server/engine_context.hpp"

namespace sdb::connector {
namespace {

TEST(TsOffsetsTest, RejectsOffsetsWithoutSearchFilter) {
  using LT = duckdb::LogicalType;
  duckdb::ScalarFunction fn{"ts_offsets",
                            {LT::VARCHAR, LT::VARCHAR},
                            LT::LIST(LT::INTEGER),
                            OffsetsScalarFn};
  fn.SetFallible();
  fn.SetInitStateCallback(InitOffsetsLocalState);
  std::vector<std::unique_ptr<duckdb::Expression>> args;
  for (const auto* text : {"", "red fox"}) {
    args.emplace_back(
      std::make_unique<duckdb::BoundConstantExpression>(duckdb::Value{text}));
  }
  duckdb::BoundFunctionExpression expr{duckdb::BoundScalarFunction{fn},
                                       std::move(args),
                                       std::make_unique<OffsetsBindData>()};
  try {
    duckdb::ExpressionExecutor::EvaluateScalar(sdb::test::EngineContext(),
                                               expr);
    FAIL() << "computed offsets without a search filter";
  } catch (const irs::SqlException& e) {
    EXPECT_EQ(ERRCODE_INVALID_PARAMETER_VALUE, e.Code());
    EXPECT_EQ(
      "ts_offsets() requires an inverted index scan in the same sub-query",
      e.Message());
  }
}

}  // namespace
}  // namespace sdb::connector
