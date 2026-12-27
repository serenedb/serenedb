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

#include <iresearch/common/error_data.hpp>
#include <iresearch/common/exception.hpp>
#include <iresearch/execution/column_binding_resolver.hpp>
#include <iresearch/planner/expression/bound_columnref_expression.hpp>
#include <iresearch/planner/logical_plan_verifier.hpp>
#include <iresearch/planner/operator/logical_dummy_scan.hpp>
#include <iresearch/planner/operator/logical_projection.hpp>
#include <memory>
#include <utility>
#include <vector>

namespace sdb {
namespace {

std::unique_ptr<duckdb::LogicalProjection> ProjectionOf(
  duckdb::LogicalType type, duckdb::ColumnBinding column) {
  std::vector<std::unique_ptr<duckdb::Expression>> expressions;
  expressions.push_back(std::make_unique<duckdb::BoundColumnRefExpression>(
    duckdb::Identifier{"total"}, std::move(type), column));
  auto projection = std::make_unique<duckdb::LogicalProjection>(
    duckdb::TableIndex{1}, std::move(expressions));
  projection->children.push_back(
    std::make_unique<duckdb::LogicalDummyScan>(duckdb::TableIndex{0}));
  return projection;
}

std::vector<duckdb::LogicalPlanVerificationIssue> IssuesOfReading(
  duckdb::LogicalType type, duckdb::ColumnBinding column) {
  return duckdb::LogicalPlanVerifier::VerifyAlways(
           *ProjectionOf(std::move(type), column))
    .GetIssues();
}

TEST(LogicalPlanVerifierTest, ReportsAColumnTheInputDoesNotHave) {
  const auto issues =
    IssuesOfReading(duckdb::LogicalType::INTEGER,
                    {duckdb::TableIndex{7}, duckdb::ProjectionIndex{2}});
  ASSERT_EQ(issues.size(), 1);
  EXPECT_EQ(issues[0].code,
            duckdb::LogicalPlanVerificationIssueCode::INVALID_BINDING);
  EXPECT_EQ(issues[0].message,
            "Failed to bind column reference \"total\" [table=7, column=2] "
            "against 1 bindings");
}

TEST(LogicalPlanVerifierTest, ReportsAColumnReadAsAnotherType) {
  const duckdb::ColumnBinding column{duckdb::TableIndex{0},
                                     duckdb::ProjectionIndex{0}};
  EXPECT_TRUE(IssuesOfReading(duckdb::LogicalType::INTEGER, column).empty());

  const auto issues = IssuesOfReading(duckdb::LogicalType::VARCHAR, column);
  ASSERT_EQ(issues.size(), 1);
  EXPECT_EQ(issues[0].code,
            duckdb::LogicalPlanVerificationIssueCode::TYPE_MISMATCH);
  EXPECT_EQ(issues[0].message,
            "Failed to bind column reference \"total\" [table=0, column=0]: "
            "inequal types (VARCHAR != INTEGER)");
}

TEST(LogicalPlanVerifierTest, ResolvingAColumnTheInputDoesNotHaveNamesItsOwn) {
  const auto projection =
    ProjectionOf(duckdb::LogicalType::INTEGER,
                 {duckdb::TableIndex{7}, duckdb::ProjectionIndex{2}});
  try {
    duckdb::ColumnBindingResolver{}.VisitOperator(*projection);
    FAIL() << "a column no input has was resolved";
  } catch (const duckdb::InternalException& e) {
    EXPECT_EQ(
      duckdb::ErrorData{e}.RawMessage(),
      R"(Failed to bind column reference "total" [7.2] (bindings: {#[0.0]}))");
  }
}

}  // namespace
}  // namespace sdb
