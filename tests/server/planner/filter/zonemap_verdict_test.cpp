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

#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>
#include <gtest/gtest.h>

#include <memory>
#include <ranges>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/types/expression_type.hpp"
#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/projection_index.hpp"
#include "iresearch/types/statistics/base.hpp"
#include "iresearch/types/statistics/propagate_result.hpp"
#include "iresearch/types/statistics/variant.hpp"
#include "iresearch/types/value.hpp"
#include "server/execution/expression/executor.hpp"
#include "server/function/scalar/tablefilter/filters.hpp"
#include "server/planner/expression/between.hpp"
#include "server/planner/expression/comparison.hpp"
#include "server/planner/expression/conjunction.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/expression/expression.hpp"
#include "server/planner/expression/iterator.hpp"
#include "server/planner/expression/operator.hpp"
#include "server/planner/expression/reference.hpp"
#include "server/planner/filter/compile_zonemap.hpp"
#include "server/planner/filter/expression_filter.hpp"
#include "server/planner/planner.hpp"
#include "server/session/connection.hpp"
#include "tests/server/engine_context.hpp"

namespace {

using duckdb::BaseStatistics;
using duckdb::BoundComparisonExpression;
using duckdb::BoundConstantExpression;
using duckdb::BoundReferenceExpression;
using duckdb::Expression;
using duckdb::ExpressionFilter;
using duckdb::ExpressionType;
using duckdb::FilterPropagateResult;
using duckdb::LogicalType;
using duckdb::Value;

constexpr auto kUnknown = FilterPropagateResult::NO_PRUNING_POSSIBLE;
constexpr auto kAlways = FilterPropagateResult::FILTER_ALWAYS_TRUE;
constexpr auto kNever = FilterPropagateResult::FILTER_ALWAYS_FALSE;
constexpr auto kTrueOrNull = FilterPropagateResult::FILTER_TRUE_OR_NULL;
constexpr auto kFalseOrNull = FilterPropagateResult::FILTER_FALSE_OR_NULL;

struct Block {
  std::vector<std::string_view> rows;
  FilterPropagateResult verdict;
};

bool Contradicts(FilterPropagateResult verdict, const Value& answer) {
  const bool passes = !answer.IsNull() && duckdb::BooleanValue::Get(answer);
  switch (verdict) {
    case kAlways:
      return !passes;
    case kTrueOrNull:
      return !passes && !answer.IsNull();
    case kNever:
    case kFalseOrNull:
      return passes;
    case kUnknown:
      return false;
  }
  return true;
}

std::unique_ptr<Expression> Not(std::unique_ptr<Expression> condition) {
  return std::make_unique<duckdb::BoundOperatorExpression>(
    ExpressionType::OPERATOR_NOT, std::move(condition));
}

class ZonemapVerdictTest : public ::testing::Test {
 protected:
  void SetUp() final { sdb::test::BeginStatement(*_con.context); }
  void TearDown() final { _con.Rollback(); }

  std::unique_ptr<Expression> Bind(const std::string& sql) {
    duckdb::Planner planner{*_con.context};
    planner.CreatePlan(std::move(_con.ExtractStatements(sql).front()));
    return std::move(planner.plan->expressions.front());
  }

  Value Evaluate(const Expression& expr) {
    return duckdb::ExpressionExecutor::EvaluateScalar(*_con.context, expr);
  }

  Value Read(std::string_view type, std::string_view text) {
    return Evaluate(
      *Bind(absl::StrCat("SELECT CAST(", text, " AS ", type, ")")));
  }

  LogicalType TypeOf(std::string_view type) {
    return Read(type, "NULL").type();
  }

  void FoldConstants(std::unique_ptr<Expression>& expr) {
    if (expr->IsFoldable()) {
      expr = std::make_unique<BoundConstantExpression>(Evaluate(*expr));
      return;
    }
    duckdb::ExpressionIterator::EnumerateChildren(
      *expr,
      [&](std::unique_ptr<Expression>& child) { FoldConstants(child); });
  }

  std::unique_ptr<Expression> OverX(std::string_view type,
                                    std::string_view text) {
    auto expr = Bind(absl::StrCat("SELECT ", text, " FROM (SELECT CAST(NULL AS ",
                                  type, ") AS x) t"));
    FoldConstants(expr);
    ExpressionFilter::ReplaceExpressionRecursive(
      expr, BoundReferenceExpression{TypeOf(type), 0},
      ExpressionType::BOUND_COLUMN_REF);
    return expr;
  }

  BaseStatistics StatisticsOf(std::string_view type,
                              const std::vector<std::string_view>& rows) {
    auto stats = BaseStatistics::CreateEmpty(TypeOf(type));
    for (const auto row : rows) {
      const auto value = Read(type, row);
      if (value.IsNull()) {
        stats.SetHasNull();
      } else {
        stats.Merge(BaseStatistics::FromConstant(value));
      }
    }
    return stats;
  }

  void Check(std::string_view type, const Expression& filter,
             const std::vector<Block>& blocks) {
    const auto checker = duckdb::CompileZonemapChecker(filter);
    const auto check = [&](const Block& block) {
      SCOPED_TRACE(absl::StrCat(filter.ToString(), " over ",
                                absl::StrJoin(block.rows, ", ")));
      const auto verdict =
        checker->Check(StatisticsOf(type, block.rows), _con.context.get());
      EXPECT_EQ(verdict, block.verdict);
      for (const auto row : block.rows) {
        auto of_row = filter.Copy();
        ExpressionFilter::ReplaceExpressionRecursive(
          of_row, BoundConstantExpression{Read(type, row)});
        EXPECT_FALSE(Contradicts(verdict, Evaluate(*of_row))) << row;
      }
    };
    for (const auto& block : blocks) {
      check(block);
    }
    for (const auto& block : blocks | std::views::reverse) {
      check(block);
    }
  }

  void Check(std::string_view type, std::string_view filter,
             const std::vector<Block>& blocks) {
    Check(type, *OverX(type, filter), blocks);
  }

  duckdb::Connection _con;
};

TEST_F(ZonemapVerdictTest, ComparisonsOfFunctions) {
  Check("INTEGER", "x + 1 = 6",
        {{{"5"}, kAlways},
         {{"5", "NULL"}, kUnknown},
         {{"6", "9"}, kNever},
         {{"4", "9"}, kUnknown},
         {{"NULL"}, kNever}});
  Check("INTEGER", "x + 1 <> 6",
        {{{"5"}, kNever}, {{"6", "9"}, kAlways}, {{"NULL"}, kNever}});
  Check("DOUBLE", "x + 1 = 6", {{{"5"}, kAlways}, {{"'nan'"}, kNever}});
  Check("VARCHAR", "lower(x) = 'é'",
        {{{"'A'", "'B'"}, kUnknown}, {{"'É'"}, kAlways}, {{"'E'"}, kNever}});
}

TEST_F(ZonemapVerdictTest, ListsAndRangesOfFunctions) {
  Check("INTEGER", "x + 1 IN (6, 7)",
        {{{"5", "6"}, kAlways},
         {{"5", "6", "NULL"}, kTrueOrNull},
         {{"6", "9"}, kUnknown},
         {{"7", "9"}, kNever},
         {{"NULL"}, kNever}});
  Check("INTEGER", "x + 1 IN (6, NULL)",
        {{{"5"}, kAlways}, {{"5", "NULL"}, kTrueOrNull}, {{"6", "9"}, kNever}});
  Check("INTEGER", *Not(OverX("INTEGER", "x + 1 IN (6, 7)")),
        {{{"5", "6"}, kNever},
         {{"5", "6", "NULL"}, kFalseOrNull},
         {{"7", "9"}, kUnknown}});
  Check("INTEGER", *Not(OverX("INTEGER", "x IN (6, NULL)")),
        {{{"5"}, kFalseOrNull}, {{"6"}, kFalseOrNull}});
  const auto between = duckdb::BoundBetweenExpression::Create(
    OverX("INTEGER", "x + 1"),
    std::make_unique<BoundConstantExpression>(Value::INTEGER(1)),
    std::make_unique<BoundConstantExpression>(Value::INTEGER(6)), true, true);
  Check("INTEGER", *between,
        {{{"0", "5"}, kAlways},
         {{"0", "5", "NULL"}, kUnknown},
         {{"6", "9"}, kNever},
         {{"NULL"}, kNever}});
}

TEST_F(ZonemapVerdictTest, NullChecksOfFunctions) {
  Check("INTEGER", "x + 1 IS NULL",
        {{{"NULL"}, kAlways}, {{"1", "3"}, kNever}, {{"1", "NULL"}, kUnknown}});
  Check("INTEGER", "x + 1 IS NOT NULL",
        {{{"NULL"}, kNever}, {{"1", "3"}, kAlways}, {{"1", "NULL"}, kUnknown}});
}

TEST_F(ZonemapVerdictTest, Casts) {
  Check("INTEGER", "CAST(x AS BIGINT) < 6",
        {{{"1", "5"}, kAlways},
         {{"1", "5", "NULL"}, kUnknown},
         {{"6", "9"}, kNever}});
  Check("INTEGER", "CAST(x AS VARCHAR) = '5'",
        {{{"5"}, kAlways},
         {{"6"}, kNever},
         {{"5", "6"}, kUnknown},
         {{"NULL"}, kNever}});
  Check(
    "VARCHAR", "TRY_CAST(x AS INTEGER) = 5",
    {{{"'5'"}, kAlways}, {{"'five'"}, kNever}, {{"'4'", "'6'"}, kUnknown}});
  Check("DOUBLE", "CAST(x AS VARCHAR) <> '5'",
        {{{"0", "'-0'"}, kUnknown}, {{"5", "'nan'"}, kUnknown}});
}

TEST_F(ZonemapVerdictTest, Booleans) {
  Check("BOOLEAN", "x",
        {{{"true"}, kAlways},
         {{"true", "NULL"}, kTrueOrNull},
         {{"false"}, kNever},
         {{"true", "false"}, kUnknown},
         {{"NULL"}, kFalseOrNull}});
  Check("BOOLEAN", *Not(OverX("BOOLEAN", "x")),
        {{{"false", "NULL"}, kTrueOrNull},
         {{"true"}, kNever},
         {{"NULL"}, kFalseOrNull}});
  Check("DOUBLE", "isnan(x)",
        {{{"1", "2"}, kNever},
         {{"'nan'"}, kAlways},
         {{"1", "NULL"}, kFalseOrNull},
         {{"1", "'nan'"}, kUnknown}});
}

TEST_F(ZonemapVerdictTest, FieldsOfAStruct) {
  Check("STRUCT(a INTEGER)", "(x).a = 5",
        {{{"{'a': 5}"}, kAlways},
         {{"{'a': 5}", "NULL"}, kUnknown},
         {{"{'a': 6}", "{'a': 9}"}, kNever},
         {{"NULL"}, kNever}});
}

TEST_F(ZonemapVerdictTest, CaseAndCoalesce) {
  Check("INTEGER", "coalesce(x, 0) >= 0",
        {{{"1", "NULL"}, kAlways},
         {{"-5"}, kNever},
         {{"-5", "1"}, kUnknown},
         {{"NULL"}, kAlways}});
  Check("INTEGER", "CASE WHEN x > 3 THEN x ELSE 0 END < 6",
        {{{"1", "5"}, kAlways}, {{"7", "9"}, kUnknown}});
}

TEST_F(ZonemapVerdictTest, TwoOperandsOfOneColumn) {
  Check("INTEGER", "x + 1 > x",
        {{{"5"}, kAlways}, {{"1", "5"}, kUnknown}, {{"5", "NULL"}, kTrueOrNull}});
}

TEST_F(ZonemapVerdictTest, OptionalFiltersAnswerForTheirCondition) {
  const auto filter = duckdb::CreateOptionalFilterExpression(
    OverX("INTEGER", "x + 1 = 6"), LogicalType::INTEGER);
  const auto checker = duckdb::CompileZonemapChecker(*filter);
  const auto check = [&](const std::vector<std::string_view>& rows) {
    return checker->Check(StatisticsOf("INTEGER", rows), _con.context.get());
  };
  EXPECT_EQ(check({"6", "9"}), kNever);
  EXPECT_EQ(check({"5"}), kAlways);
  EXPECT_EQ(check({"4", "9"}), kUnknown);
}

TEST_F(ZonemapVerdictTest, VariantsCompareByTheTypeOfTheirValues) {
  const auto filter = BoundComparisonExpression::Create(
    ExpressionType::COMPARE_EQUAL,
    std::make_unique<BoundReferenceExpression>(LogicalType::VARIANT(), 0),
    std::make_unique<BoundConstantExpression>(
      Read("VARIANT", "CAST(5 AS BIGINT)")));
  const auto checker = duckdb::CompileZonemapChecker(*filter);
  const auto check = [&](std::string_view type,
                         const std::vector<std::string_view>& rows) {
    const auto stats = duckdb::VariantStats::StatisticsPropagateToVariant(
      TypeOf(type), StatisticsOf(type, rows));
    return checker->Check(*stats, _con.context.get());
  };
  EXPECT_EQ(check("INTEGER", {"5"}), kAlways);
  EXPECT_EQ(check("INTEGER", {"6", "9"}), kNever);
  EXPECT_EQ(check("VARCHAR", {"'5'"}), kUnknown);
  EXPECT_EQ(check("BIGINT", {"5"}), kAlways);
  EXPECT_EQ(check("INTEGER", {"5", "NULL"}), kUnknown);
  EXPECT_EQ(check("INTEGER", {"NULL"}), kUnknown);
}

TEST_F(ZonemapVerdictTest, SeveralColumns) {
  const auto column = [](duckdb::idx_t index) {
    return std::make_unique<BoundReferenceExpression>(LogicalType::INTEGER,
                                                      index);
  };
  const auto first_is_greater = [&] {
    return BoundComparisonExpression::Create(ExpressionType::COMPARE_GREATERTHAN,
                                             column(0), column(1));
  };
  const std::vector<duckdb::ProjectionIndex> columns{duckdb::ProjectionIndex{0},
                                                     duckdb::ProjectionIndex{1}};
  const auto verdict = [&](const duckdb::MultiColumnChecker& checker,
                           const std::vector<std::string_view>& first,
                           const std::vector<std::string_view>& second) {
    std::vector<BaseStatistics> stats;
    stats.push_back(StatisticsOf("INTEGER", first));
    stats.push_back(StatisticsOf("INTEGER", second));
    return checker.Check(stats, *_con.context);
  };

  const ExpressionFilter greater{first_is_greater(), columns};
  const duckdb::MultiColumnChecker is_greater{greater};
  EXPECT_EQ(verdict(is_greater, {"1", "2"}, {"5", "9"}), kNever);
  EXPECT_EQ(verdict(is_greater, {"1", "5"}, {"5", "9"}), kNever);
  EXPECT_EQ(verdict(is_greater, {"1", "6"}, {"5", "9"}), kUnknown);

  const ExpressionFilter either{
    std::make_unique<duckdb::BoundConjunctionExpression>(
      ExpressionType::CONJUNCTION_OR, first_is_greater(),
      BoundComparisonExpression::Create(
        ExpressionType::COMPARE_EQUAL, column(1),
        std::make_unique<BoundConstantExpression>(Value::INTEGER(7)))),
    columns};
  const duckdb::MultiColumnChecker is_either{either};
  EXPECT_EQ(verdict(is_either, {"1", "2"}, {"8", "9"}), kNever);
  EXPECT_EQ(verdict(is_either, {"1", "2"}, {"5", "9"}), kUnknown);
}

}  // namespace
