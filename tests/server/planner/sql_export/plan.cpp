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

#include "tests/server/planner/sql_export/plan.hpp"

#include <absl/strings/str_cat.h>
#include <gtest/gtest.h>

#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "server/optimizer/optimizer.hpp"
#include "server/parser/parser.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/operator/dummy_scan.hpp"
#include "server/planner/planner.hpp"
#include "server/session/connection.hpp"

namespace duckdb::plan_test {

std::unique_ptr<LogicalOperator> OptimizeLogicalPlanExportQuery(
  Connection& connection, const std::string& query) {
  Parser parser(*connection.context);
  parser.ParseQuery(query);
  EXPECT_EQ(parser.statements.size(), 1);
  Planner planner(*connection.context);
  planner.CreatePlan(std::move(parser.statements[0]));
  Optimizer optimizer(*planner.binder, *connection.context);
  return optimizer.Optimize(std::move(planner.plan));
}

optional_ptr<LogicalOperator> FindLogicalPlanExportOperator(
  LogicalOperator& op, LogicalOperatorType type) {
  if (op.type == type) {
    return op;
  }
  for (auto& child : op.children) {
    if (!child) {
      continue;
    }
    auto result = FindLogicalPlanExportOperator(*child, type);
    if (result) {
      return result;
    }
  }
  return nullptr;
}

void RequireLogicalPlanExportIssue(const PlanExportResult& result,
                                   LogicalPlanVerificationIssueCode code,
                                   LogicalPlanVerificationPhase phase,
                                   const LogicalPlanVerificationPath& path) {
  ASSERT_TRUE(result.IsValid());
  ASSERT_TRUE(result.HasError());
  ASSERT_FALSE(result.IsSuccess());
  ASSERT_TRUE(result.GetIssues().size() == 1);
  SCOPED_TRACE(result.GetIssues()[0].message);
  ASSERT_TRUE(result.GetIssues()[0].code == code);
  ASSERT_TRUE(result.GetIssues()[0].phase == phase);
  ASSERT_TRUE(result.GetIssues()[0].path ==
              std::optional<LogicalPlanVerificationPath>(path));
}

void RequirePlanExportIssue(const PlanExportResult& result,
                            LogicalPlanVerificationIssueCode code,
                            const LogicalPlanVerificationPath& path) {
  RequireLogicalPlanExportIssue(
    result, code, LogicalPlanVerificationPhase::PLAN_EXPORT, path);
}

std::unique_ptr<Expression> PlanIntegerConstant(int32_t value) {
  return std::make_unique<BoundConstantExpression>(Value::INTEGER(value));
}

std::unique_ptr<LogicalExpressionGet> IntegerValues(
  TableIndex table_index,
  std::initializer_list<std::initializer_list<int32_t>> input_rows) {
  std::vector<std::vector<std::unique_ptr<Expression>>> rows;
  idx_t column_count = 0;
  for (auto& input_row : input_rows) {
    std::vector<std::unique_ptr<Expression>> row;
    for (auto value : input_row) {
      row.push_back(PlanIntegerConstant(value));
    }
    column_count = row.size();
    rows.push_back(std::move(row));
  }
  std::vector<LogicalType> types(column_count, LogicalType::INTEGER);
  auto result = std::make_unique<LogicalExpressionGet>(
    table_index, std::move(types), std::move(rows));
  result->children.push_back(
    std::make_unique<LogicalDummyScan>(TableIndex(table_index.index + 1000)));
  return result;
}

std::unique_ptr<LogicalProjection> PlanProjection(
  TableIndex table_index, std::unique_ptr<LogicalOperator> child,
  std::vector<std::unique_ptr<Expression>> expressions) {
  auto result =
    std::make_unique<LogicalProjection>(table_index, std::move(expressions));
  result->children.push_back(std::move(child));
  return result;
}

std::vector<std::string> SQLExportRows(QueryResult& result, bool ordered) {
  std::vector<std::string> rows;
  auto result_rows = result.Collection().GetRows();
  for (idx_t row = 0; row < result_rows.size(); row++) {
    std::string text;
    for (idx_t col = 0; col < result.ColumnCount(); col++) {
      auto value = result_rows.GetValue(col, row).ToSQLString();
      text += absl::StrCat(value.size()) + ":" + value;
    }
    rows.push_back(std::move(text));
  }
  if (!ordered) {
    std::sort(rows.begin(), rows.end());
  }
  return rows;
}

}  // namespace duckdb::plan_test
