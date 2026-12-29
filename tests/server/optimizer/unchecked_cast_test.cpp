////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include <gtest/gtest.h>

#include <cstdint>
#include <functional>
#include <memory>
#include <string>
#include <utility>

#include "iresearch/runtime/config.hpp"
#include "iresearch/types/cast/function_set.hpp"
#include "iresearch/types/cast/vector_helpers.hpp"
#include "iresearch/types/statistics/numeric.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/optimizer/optimizer.hpp"
#include "server/parser/parser.hpp"
#include "server/planner/expression/cast.hpp"
#include "server/planner/expression/iterator.hpp"
#include "server/planner/operator/visitor.hpp"
#include "server/planner/planner.hpp"
#include "server/session/connection.hpp"
#include "tests/server/check_result.hpp"
#include "tests/server/engine_context.hpp"

namespace duckdb {

using irs::utils::downCast;

namespace {
namespace {

struct CastCounts {
  idx_t checked = 0;
  idx_t specialized = 0;
};

static BoundCastInfo GetDefaultCast(const LogicalType& source,
                                    const LogicalType& target) {
  CastFunctionSet function_set;
  GetCastFunctionInput input;
  return function_set.GetCastFunction(source, target, input);
}

static BaseStatistics CreateNumericStats(const LogicalType& type,
                                         const Value& min, const Value& max) {
  auto result = NumericStats::CreateEmpty(type);
  NumericStats::SetMin(result, min);
  NumericStats::SetMax(result, max);
  result.Set(StatsInfo::CAN_HAVE_VALID_VALUES);
  return result;
}

static std::unique_ptr<LogicalOperator> OptimizeQuery(
  Connection& connection, const std::string& query) {
  Parser parser(*connection.context);
  parser.ParseQuery(query);
  EXPECT_EQ(parser.statements.size(), 1);
  Planner planner(*connection.context);
  planner.CreatePlan(std::move(parser.statements[0]));
  Optimizer optimizer(*planner.binder, *connection.context);
  return optimizer.Optimize(std::move(planner.plan));
}

static void CountExpressionCasts(const Expression& expr, CastCounts& counts) {
  if (BoundCastExpression::IsCast(expr)) {
    auto& cast = downCast<BoundFunctionExpression>(expr);
    auto checked_cast = GetDefaultCast(BoundCastExpression::SourceType(cast),
                                       BoundCastExpression::TargetType(cast));
    if (BoundCastExpression::GetBoundCast(cast).Equals(checked_cast)) {
      counts.checked++;
    } else {
      counts.specialized++;
    }
  }
  ExpressionIterator::EnumerateChildren(expr, [&](const Expression& child) {
    CountExpressionCasts(child, counts);
  });
}

static CastCounts CountPlanCasts(const LogicalOperator& op) {
  CastCounts result;
  LogicalOperatorVisitor::EnumerateExpressions(
    op, [&](const std::unique_ptr<Expression>* expr) {
      CountExpressionCasts(**expr, result);
    });
  for (auto& child : op.children) {
    auto child_counts = CountPlanCasts(*child);
    result.checked += child_counts.checked;
    result.specialized += child_counts.specialized;
  }
  return result;
}

static void RequireSingleCast(const LogicalOperator& op, bool specialized) {
  auto counts = CountPlanCasts(op);
  ASSERT_TRUE(counts.checked == (specialized ? 0 : 1));
  ASSERT_TRUE(counts.specialized == (specialized ? 1 : 0));
}

static optional_ptr<const BoundFunctionExpression> FindCast(
  const LogicalOperator& op) {
  optional_ptr<const BoundFunctionExpression> result;
  LogicalOperatorVisitor::EnumerateExpressions(
    op, [&](const std::unique_ptr<Expression>* expr) {
      ExpressionIterator::VisitExpression<BoundFunctionExpression>(
        **expr, [&](const BoundFunctionExpression& function) {
          if (!result && BoundCastExpression::IsCast(function)) {
            result = function;
          }
        });
    });
  if (result) {
    return result;
  }
  for (auto& child : op.children) {
    result = FindCast(*child);
    if (result) {
      return result;
    }
  }
  return nullptr;
}

struct OffsetCast {
  template<typename SRC, typename DST>
  static DST Operation(SRC input) {
    return static_cast<DST>(input + 1);
  }
};

static bool BigintToTinyintOffsetCast(Vector& source, Vector& result,
                                      idx_t count, CastParameters& parameters) {
  return VectorCastHelpers::TemplatedCastLoop<int64_t, int8_t, OffsetCast>(
    source, result, count, parameters);
}

static bool TinyintToBigintOffsetCast(Vector& source, Vector& result,
                                      idx_t count, CastParameters& parameters) {
  return VectorCastHelpers::TemplatedCastLoop<int8_t, int64_t, OffsetCast>(
    source, result, count, parameters);
}

static std::unique_ptr<BaseStatistics> BigintToTinyintOffsetStatistics(
  CastStatisticsInput& input) {
  if (input.child_stats.GetStatsType() != StatisticsType::NUMERIC_STATS ||
      !NumericStats::HasMinMax(input.child_stats)) {
    return nullptr;
  }
  auto min = BigIntValue::Get(NumericStats::Min(input.child_stats));
  auto max = BigIntValue::Get(NumericStats::Max(input.child_stats));
  if (min < -129 || max > 126) {
    return nullptr;
  }
  auto result = NumericStats::CreateEmpty(input.target_type);
  result.CopyBase(input.child_stats);
  NumericStats::SetMin(result, Value::TINYINT(static_cast<int8_t>(min + 1)));
  NumericStats::SetMax(result, Value::TINYINT(static_cast<int8_t>(max + 1)));
  return result.ToUnique();
}

}  // namespace

TEST(UncheckedCastTest, CastStatisticsOnlySpecializeProvenNativeIntegerRanges) {
  auto checked_cast = GetDefaultCast(LogicalType::BIGINT, LogicalType::TINYINT);
  ASSERT_TRUE(checked_cast.HasStatisticsCallback());

  auto safe_stats = CreateNumericStats(LogicalType::BIGINT, Value::BIGINT(-128),
                                       Value::BIGINT(127));
  auto safe_cast = checked_cast.Copy();
  auto propagated = safe_cast.PropagateStatistics(
    LogicalType::BIGINT, LogicalType::TINYINT, safe_stats);
  ASSERT_TRUE(propagated);
  ASSERT_TRUE(NumericStats::Min(*propagated) == Value::TINYINT(-128));
  ASSERT_TRUE(NumericStats::Max(*propagated) == Value::TINYINT(127));
  ASSERT_FALSE(safe_cast.Equals(checked_cast));

  auto all_null_stats = NumericStats::CreateEmpty(LogicalType::BIGINT);
  all_null_stats.Set(StatsInfo::CAN_HAVE_NULL_VALUES);
  auto all_null_cast = checked_cast.Copy();
  auto all_null_result = all_null_cast.PropagateStatistics(
    LogicalType::BIGINT, LogicalType::TINYINT, all_null_stats);
  ASSERT_TRUE(all_null_result);
  ASSERT_TRUE(all_null_result->CanHaveNull());
  ASSERT_TRUE(!all_null_result->CanHaveNoNull());
  ASSERT_FALSE(all_null_cast.Equals(checked_cast));
  auto unsafe_stats = CreateNumericStats(
    LogicalType::BIGINT, Value::BIGINT(-129), Value::BIGINT(127));
  ASSERT_TRUE(!safe_cast.PropagateStatistics(
    LogicalType::BIGINT, LogicalType::TINYINT, unsafe_stats));
  ASSERT_TRUE(safe_cast.Equals(checked_cast));

  auto boolean_cast =
    GetDefaultCast(LogicalType::INTEGER, LogicalType::BOOLEAN);
  auto boolean_stats = CreateNumericStats(LogicalType::INTEGER,
                                          Value::INTEGER(0), Value::INTEGER(1));
  auto checked_boolean_cast = boolean_cast.Copy();
  ASSERT_TRUE(!boolean_cast.PropagateStatistics(
    LogicalType::INTEGER, LogicalType::BOOLEAN, boolean_stats));
  ASSERT_TRUE(boolean_cast.Equals(checked_boolean_cast));

  auto hugeint_cast =
    GetDefaultCast(LogicalType::HUGEINT, LogicalType::TINYINT);
  ASSERT_TRUE(hugeint_cast.HasStatisticsCallback());
  auto floating_cast =
    GetDefaultCast(LogicalType::DOUBLE, LogicalType::TINYINT);
  ASSERT_TRUE(floating_cast.HasStatisticsCallback());

  auto copy = checked_cast.Copy();
  ASSERT_TRUE(copy.Equals(checked_cast));
  copy.SetFunction(DefaultCasts::NopCast);
  ASSERT_TRUE(!copy.HasStatisticsCallback());
  ASSERT_TRUE(!copy.Equals(checked_cast));
}

TEST(UncheckedCastTest, SpecializedCastsPreserveVectorEncodingsAndValidity) {
  auto checked_cast = GetDefaultCast(LogicalType::BIGINT, LogicalType::TINYINT);
  auto cast = checked_cast.Copy();
  auto stats = CreateNumericStats(LogicalType::BIGINT, Value::BIGINT(-128),
                                  Value::BIGINT(127));
  ASSERT_TRUE(
    cast.PropagateStatistics(LogicalType::BIGINT, LogicalType::TINYINT, stats));
  ASSERT_FALSE(cast.Equals(checked_cast));

  Vector flat(LogicalType::BIGINT, 4);
  auto flat_data = FlatVector::GetDataMutable<int64_t>(flat);
  flat_data[0] = -128;
  flat_data[1] = 0;
  flat_data[2] = 42;
  flat_data[3] = 127;
  FlatVector::ValidityMutable(flat).SetInvalid(2);
  Vector flat_result(LogicalType::TINYINT, 4);
  CastParameters parameters;
  ASSERT_TRUE(cast.Cast(flat, flat_result, 4, parameters));
  ASSERT_TRUE(flat_result.GetValue(0) == Value::TINYINT(-128));
  ASSERT_TRUE(flat_result.GetValue(1) == Value::TINYINT(0));
  ASSERT_TRUE(flat_result.GetValue(2).IsNull());
  ASSERT_TRUE(flat_result.GetValue(3) == Value::TINYINT(127));

  SelectionVector selection(4);
  selection.set_index(0, 3);
  selection.set_index(1, 2);
  selection.set_index(2, 1);
  selection.set_index(3, 0);
  Vector dictionary(LogicalType::BIGINT, 4);
  dictionary.Slice(flat, selection, 4);
  Vector dictionary_result(LogicalType::TINYINT, 4);
  ASSERT_TRUE(cast.Cast(dictionary, dictionary_result, 4, parameters));
  ASSERT_TRUE(dictionary_result.GetValue(0) == Value::TINYINT(127));
  ASSERT_TRUE(dictionary_result.GetValue(1).IsNull());
  ASSERT_TRUE(dictionary_result.GetValue(2) == Value::TINYINT(0));
  ASSERT_TRUE(dictionary_result.GetValue(3) == Value::TINYINT(-128));

  Vector constant(Value::BIGINT(127), count_t(4));
  Vector constant_result(LogicalType::TINYINT, 4);
  ASSERT_TRUE(cast.Cast(constant, constant_result, 4, parameters));
  ASSERT_TRUE(constant_result.GetVectorType() == VectorType::CONSTANT_VECTOR);
  ASSERT_TRUE(constant_result.GetValue(0) == Value::TINYINT(127));
}

TEST(UncheckedCastTest,
     OptimizerSpecializationRespectsExactIntegerCastBoundaries) {
  Connection connection;
  connection
    .Query(
      "CREATE TEMP TABLE signed_safe AS SELECT * FROM (VALUES (-128::BIGINT), "
      "(127)) t(i)")
    ->ThrowIfError();
  connection
    .Query(
      "CREATE TEMP TABLE signed_low AS SELECT * FROM (VALUES (-129::BIGINT), "
      "(127)) "
      "t(i)")
    ->ThrowIfError();
  connection
    .Query(
      "CREATE TEMP TABLE signed_high AS SELECT * FROM (VALUES (-128::BIGINT), "
      "(128)) t(i)")
    ->ThrowIfError();
  connection
    .Query(
      "CREATE TEMP TABLE unsigned_safe AS SELECT * FROM (VALUES (0::BIGINT), "
      "(255)) "
      "t(i)")
    ->ThrowIfError();
  connection
    .Query(
      "CREATE TEMP TABLE unsigned_low AS SELECT * FROM (VALUES (-1::BIGINT), "
      "(255)) "
      "t(i)")
    ->ThrowIfError();
  connection
    .Query(
      "CREATE TEMP TABLE unsigned_high AS SELECT * FROM (VALUES (0::BIGINT), "
      "(256)) "
      "t(i)")
    ->ThrowIfError();
  connection
    .Query(
      "CREATE TEMP TABLE boolean_values AS SELECT * FROM (VALUES (0::INTEGER), "
      "(1)) "
      "t(i)")
    ->ThrowIfError();

  sdb::test::BeginStatement(*connection.context);
  RequireSingleCast(
    *OptimizeQuery(connection, "SELECT i::TINYINT FROM signed_safe"), true);
  RequireSingleCast(
    *OptimizeQuery(connection,
                   "SELECT TRY_CAST(i AS TINYINT) FROM signed_safe"),
    true);
  RequireSingleCast(
    *OptimizeQuery(connection, "SELECT i::TINYINT FROM signed_low"), false);
  RequireSingleCast(
    *OptimizeQuery(connection, "SELECT i::TINYINT FROM signed_high"), false);
  RequireSingleCast(
    *OptimizeQuery(connection, "SELECT i::UTINYINT FROM unsigned_safe"), true);
  RequireSingleCast(
    *OptimizeQuery(connection, "SELECT i::UTINYINT FROM unsigned_low"), false);
  RequireSingleCast(
    *OptimizeQuery(connection, "SELECT i::UTINYINT FROM unsigned_high"), false);
  RequireSingleCast(
    *OptimizeQuery(connection, "SELECT i::BOOLEAN FROM boolean_values"), false);
  connection.Rollback();
}

TEST(UncheckedCastTest, StatisticsSpecializeCastsOnlyAfterASuccessfulProof) {
  Connection connection;
  connection
    .Query(
      "CREATE TEMP TABLE safe_values AS SELECT i::BIGINT i FROM range(128) "
      "t(i)")
    ->ThrowIfError();
  connection
    .Query(
      "CREATE TEMP TABLE unsafe_values AS SELECT i::BIGINT i FROM range(256) "
      "t(i)")
    ->ThrowIfError();
  connection
    .Query(
      "CREATE TEMP TABLE huge_values AS SELECT i::HUGEINT i FROM range(128) "
      "t(i)")
    ->ThrowIfError();

  sdb::test::BeginStatement(*connection.context);
  auto safe_plan =
    OptimizeQuery(connection, "SELECT i::TINYINT FROM safe_values");
  RequireSingleCast(*safe_plan, true);
  auto unsafe_plan =
    OptimizeQuery(connection, "SELECT i::TINYINT FROM unsafe_values");
  RequireSingleCast(*unsafe_plan, false);
  RequireSingleCast(
    *OptimizeQuery(connection, "SELECT i::TINYINT FROM huge_values"), false);

  auto safe_cast = FindCast(*safe_plan);
  auto unsafe_cast = FindCast(*unsafe_plan);
  ASSERT_TRUE(safe_cast);
  ASSERT_TRUE(unsafe_cast);
  ASSERT_TRUE(safe_cast->Equals(*unsafe_cast) == false);
  auto safe_copy = safe_cast->Copy();
  ASSERT_TRUE(safe_copy->Equals(*safe_cast));
  connection.Rollback();

  auto safe_result = connection.Query(
    "SELECT min(i::TINYINT), max(i::TINYINT) FROM safe_values");
  safe_result->ThrowIfError();
  test::CheckColumn(*safe_result, 0, {0});
  test::CheckColumn(*safe_result, 1, {127});
  auto unsafe_result = connection.Query(
    "SELECT count(*) FILTER (WHERE TRY_CAST(i AS TINYINT) IS NULL) "
    "FROM unsafe_values");
  unsafe_result->ThrowIfError();
  test::CheckColumn(*unsafe_result, 0, {128});
  ASSERT_TRUE(
    connection.Query("SELECT sum(i::TINYINT) FROM unsafe_values")->HasError());
}

TEST(UncheckedCastTest, CompressedMaterializationUsesCastOwnedProofs) {
  Connection connection;
  connection
    .Query(
      "CREATE TEMP TABLE safe_values AS SELECT i::BIGINT i FROM range(128) "
      "t(i)")
    ->ThrowIfError();
  connection
    .Query(
      "CREATE TEMP TABLE huge_values AS SELECT i::HUGEINT i FROM range(128) "
      "t(i)")
    ->ThrowIfError();

  sdb::test::BeginStatement(*connection.context);
  auto order_counts = CountPlanCasts(
    *OptimizeQuery(connection, "SELECT i FROM safe_values ORDER BY i"));
  ASSERT_TRUE(order_counts.specialized == 2);
  ASSERT_TRUE(order_counts.checked == 0);

  auto cte_counts =
    CountPlanCasts(*OptimizeQuery(connection,
                                  "WITH cte AS MATERIALIZED (SELECT i FROM "
                                  "safe_values) SELECT i FROM cte ORDER BY i"));
  ASSERT_TRUE(cte_counts.specialized == 2);
  ASSERT_TRUE(cte_counts.checked == 0);

  auto huge_counts = CountPlanCasts(
    *OptimizeQuery(connection, "SELECT i FROM huge_values ORDER BY i"));
  ASSERT_TRUE(huge_counts.specialized == 0);
  ASSERT_TRUE(huge_counts.checked == 2);
  connection.Rollback();

  auto result = connection.Query(
    "SELECT sum(i) FROM (SELECT i FROM safe_values ORDER BY i)");
  result->ThrowIfError();
  test::CheckColumn(*result, 0, {8128});
}

TEST(UncheckedCastTest,
     CustomCastsWithoutStatisticsCallbacksAreNotSpecialized) {
  Connection connection;
  CastFunctionSet casts;
  casts.RegisterCastFunction(LogicalType::BIGINT, LogicalType::TINYINT,
                             BoundCastInfo(BigintToTinyintOffsetCast));

  GetCastFunctionInput input(*connection.context);
  auto custom_cast =
    casts.GetCastFunction(LogicalType::BIGINT, LogicalType::TINYINT, input);
  ASSERT_TRUE(!custom_cast.HasStatisticsCallback());
  Vector bigint(Value::BIGINT(42), count_t(1));
  Vector tinyint(LogicalType::TINYINT, 1);
  CastParameters parameters;
  ASSERT_TRUE(custom_cast.Cast(bigint, tinyint, 1, parameters));
  EXPECT_EQ(tinyint.GetValue(0), Value::TINYINT(43));
  casts.RegisterCastFunction(LogicalType::TINYINT, LogicalType::BIGINT,
                             BoundCastInfo(TinyintToBigintOffsetCast));
  auto reverse =
    casts.GetCastFunction(LogicalType::TINYINT, LogicalType::BIGINT, input);
  Vector output(LogicalType::BIGINT, 1);
  ASSERT_TRUE(reverse.Cast(tinyint, output, 1, parameters));
  EXPECT_EQ(output.GetValue(0), Value::BIGINT(44));
}

TEST(UncheckedCastTest,
     CompressedMaterializationUsesValuePreservingDefaultCasts) {
  Connection connection;
  CastFunctionSet casts;
  BoundCastInfo custom_cast(BigintToTinyintOffsetCast);
  custom_cast.SetStatisticsCallback(BigintToTinyintOffsetStatistics);
  casts.RegisterCastFunction(LogicalType::BIGINT, LogicalType::TINYINT,
                             std::move(custom_cast));

  connection
    .Query(
      "CREATE TEMP TABLE custom_values AS SELECT i::BIGINT i FROM range(101) "
      "t(i)")
    ->ThrowIfError();
  GetCastFunctionInput input;
  auto registered =
    casts.GetCastFunction(LogicalType::BIGINT, LogicalType::TINYINT, input);
  auto stats = CreateNumericStats(LogicalType::BIGINT, Value::BIGINT(0),
                                  Value::BIGINT(100));
  auto shifted = registered.PropagateStatistics(LogicalType::BIGINT,
                                                LogicalType::TINYINT, stats);
  ASSERT_TRUE(shifted);
  EXPECT_EQ(NumericStats::Min(*shifted), Value::TINYINT(1));
  EXPECT_EQ(NumericStats::Max(*shifted), Value::TINYINT(101));

  auto materialized = connection.Query(
    "SELECT sum(i) FROM (SELECT i FROM custom_values ORDER BY i)");
  materialized->ThrowIfError();
  test::CheckColumn(*materialized, 0, {5050});
}

}  // namespace
}  // namespace duckdb
