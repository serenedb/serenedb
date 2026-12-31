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

#include <cstdint>
#include <initializer_list>
#include <memory>
#include <string_view>
#include <type_traits>
#include <utility>
#include <vector>

#include "iresearch/types/datetime.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/utils/error/sql_error.hpp"
#include "server/catalog/builtin.hpp"
#include "server/execution/collection/column_data_collection.hpp"
#include "server/function/aggregate_function.hpp"
#include "server/function/binder.hpp"
#include "server/function/builtin/loader.hpp"
#include "server/planner/expression/aggregate.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/session/connection.hpp"
#include "server/session/result/query_result.hpp"
#include "tests/server/test_functions.hpp"

namespace duckdb::tests {
namespace {

struct AverageState {
  double sum;
  uint64_t count;
};

struct Average {
  static bool IgnoreNull() { return true; }

  template<typename T, typename State, typename Op>
  static void Operation(State& state, const T& value, AggregateUnaryInput&) {
    state.sum += static_cast<double>(value);
    ++state.count;
  }

  template<typename T, typename State, typename Op>
  static void ConstantOperation(State& state, const T& value,
                                AggregateUnaryInput&, idx_t count) {
    state.sum += static_cast<double>(value) * count;
    state.count += count;
  }

  template<typename State, typename Op>
  static void Combine(const State& source, State& target, AggregateInputData&) {
    target.sum += source.sum;
    target.count += source.count;
  }

  template<typename T, typename State>
  static void Finalize(State& state, T& result, AggregateFinalizeData& data) {
    if (!state.count) {
      data.ReturnNull();
    } else if constexpr (std::is_same_v<T, dtime_t>) {
      result = dtime_t{static_cast<int64_t>(state.sum / state.count)};
    } else {
      result = static_cast<T>(state.sum / state.count);
    }
  }
};

struct CovarianceState {
  double x;
  double y;
  double xy;
  uint64_t count;
};

struct Covariance {
  static bool IgnoreNull() { return true; }

  template<typename A, typename B, typename State, typename Op>
  static void Operation(State& state, const A& x, const B& y,
                        AggregateBinaryInput&) {
    state.x += x;
    state.y += y;
    state.xy += static_cast<double>(x) * y;
    ++state.count;
  }

  template<typename State, typename Op>
  static void Combine(const State& source, State& target, AggregateInputData&) {
    target.x += source.x;
    target.y += source.y;
    target.xy += source.xy;
    target.count += source.count;
  }

  template<typename T, typename State>
  static void Finalize(State& state, T& result, AggregateFinalizeData& data) {
    if (!state.count) {
      data.ReturnNull();
    } else {
      result = static_cast<T>((state.xy - state.x * state.y / state.count) /
                              state.count);
    }
  }
};

void RegisterAggregates(BuiltinFunctions& loader) {
  const auto add = [&](const char* name, AggregateFunction function) {
    function.SetName(name);
    loader.AddFunction(std::move(function));
  };
  add("udf_avg_double",
      AggregateFunction::UnaryAggregate<AverageState, double, double, Average>(
        LogicalType::DOUBLE, LogicalType::DOUBLE));
  add(
    "udf_avg_int",
    AggregateFunction::UnaryAggregate<AverageState, int32_t, int32_t, Average>(
      LogicalType::INTEGER, LogicalType::INTEGER));
  add(
    "udf_avg_time",
    AggregateFunction::UnaryAggregate<AverageState, dtime_t, dtime_t, Average>(
      LogicalType::TIME, LogicalType::TIME));
  add("udf_covar_pop_double",
      AggregateFunction::BinaryAggregate<CovarianceState, double, double,
                                         double, Covariance>(
        LogicalType::DOUBLE, LogicalType::DOUBLE, LogicalType::DOUBLE));
  add("udf_covar_pop_int",
      AggregateFunction::BinaryAggregate<CovarianceState, int32_t, int32_t,
                                         int32_t, Covariance>(
        LogicalType::INTEGER, LogicalType::INTEGER, LogicalType::INTEGER));
}

SDB_TEST_FUNCTIONS kAggregates{"typed aggregate UDFs", &RegisterAggregates};

TEST(AggregateUdfTest, unary_aggregates_preserve_the_declared_type) {
  Connection connection;
  auto result = connection.Query(
    "SELECT udf_avg_double(i::DOUBLE), udf_avg_int(i), "
    "udf_avg_time(TIME '01:00:00'), udf_avg_int(NULL) "
    "FROM (VALUES (1), (2), (3), (4), (5), (NULL)) t(i)");
  result->ThrowIfError();
  ASSERT_EQ(result->RowCount(), 1);
  EXPECT_EQ(result->GetTypes()[0], LogicalType::DOUBLE);
  EXPECT_EQ(result->GetTypes()[1], LogicalType::INTEGER);
  EXPECT_EQ(result->GetTypes()[2], LogicalType::TIME);
  EXPECT_EQ(result->Collection().GetValue(0, 0), Value::DOUBLE(3));
  EXPECT_EQ(result->Collection().GetValue(1, 0), Value::INTEGER(3));
  EXPECT_EQ(result->Collection().GetValue(2, 0),
            Value::TIME(dtime_t{3600000000}));
  EXPECT_TRUE(result->Collection().GetValue(3, 0).IsNull());
}

TEST(AggregateUdfTest, binary_aggregates_skip_a_pair_if_either_input_is_null) {
  Connection connection;
  auto result = connection.Query(
    "SELECT udf_covar_pop_double(3,3), udf_covar_pop_double(NULL,3), "
    "udf_covar_pop_double(3,NULL), udf_covar_pop_double(NULL,NULL), "
    "udf_covar_pop_int(3,3), udf_covar_pop_int(NULL,3), "
    "udf_covar_pop_int(3,NULL), udf_covar_pop_int(NULL,NULL)");
  result->ThrowIfError();
  ASSERT_EQ(result->RowCount(), 1);
  EXPECT_EQ(result->GetTypes()[0], LogicalType::DOUBLE);
  EXPECT_EQ(result->GetTypes()[4], LogicalType::INTEGER);
  EXPECT_EQ(result->Collection().GetValue(0, 0), Value::DOUBLE(0));
  EXPECT_EQ(result->Collection().GetValue(4, 0), Value::INTEGER(0));
  for (auto column : {1, 2, 3, 5, 6, 7}) {
    EXPECT_TRUE(result->Collection().GetValue(column, 0).IsNull());
  }
  result = connection.Query(
    "SELECT udf_covar_pop_double(x, y), udf_covar_pop_int(x, y) "
    "FROM (VALUES (1, 3), (3, 7), (NULL, 9), (9, NULL)) t(x, y)");
  result->ThrowIfError();
  EXPECT_EQ(result->Collection().GetValue(0, 0), Value::DOUBLE(2));
  EXPECT_EQ(result->Collection().GetValue(1, 0), Value::INTEGER(2));
}

TEST(AggregateUdfTest, invalid_arguments_are_rejected_at_bind_time) {
  Connection connection;
  FunctionBinder binder{*connection.context};
  const auto reject = [&](std::string_view name,
                          std::initializer_list<Value> values) {
    SCOPED_TRACE(name);
    const auto* function =
      sdb::catalog::Builtins::Get().Find(sdb::catalog::Kind::Aggregate, name);
    ASSERT_NE(function, nullptr);
    std::vector<std::pair<Identifier, std::unique_ptr<Expression>>> args;
    for (const auto& value : values) {
      args.emplace_back(Identifier{},
                        std::make_unique<BoundConstantExpression>(value));
    }
    std::unique_ptr<irs::pg::SqlErrorData> error;
    EXPECT_FALSE(
      binder.BindAggregateFunction(*function, std::move(args), error));
    EXPECT_TRUE(error);
  };
  const auto one = Value::INTEGER(1);
  const auto hour = Value::TIME(dtime_t{3600000000});
  reject("udf_avg_time", {one});
  reject("udf_avg_int", {hour});
  reject("udf_avg_double", {one, Value::INTEGER(2)});
  reject("udf_covar_pop_int", {one});
  reject("udf_covar_pop_double", {hour, one});
  reject("udf_covar_pop_double", {one, hour});
}

}  // namespace
}  // namespace duckdb::tests
