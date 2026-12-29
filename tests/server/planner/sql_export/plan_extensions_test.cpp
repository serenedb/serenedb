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

#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "iresearch/utils/meta/down_cast.hpp"
#include "server/parser/parser.hpp"
#include "server/parser/statement/select.hpp"
#include "server/planner/expression/columnref.hpp"
#include "server/planner/expression/default.hpp"
#include "server/planner/operator/explain.hpp"
#include "server/session/connection.hpp"
#include "tests/server/check_result.hpp"
#include "tests/server/planner/sql_export/plan.hpp"

namespace duckdb::plan_test {

using irs::utils::downCast;

static std::unique_ptr<SQLExportExtensionOperator> LeafExtension(
  const std::string& name, TableIndex index) {
  return std::make_unique<SQLExportExtensionOperator>(
    name, std::vector<ColumnBinding>{{index, ProjectionIndex(0)}},
    std::vector<LogicalType>{LogicalType::INTEGER},
    std::vector<TableIndex>{index});
}

static PlanExportResult ExportExtensionProjection(
  SQLExportExtensionOperator& op, LogicalPlanSQLExportContext& context,
  const LogicalPlanVerificationPath& path) {
  auto child = context.ExportChild(
    *op.children[0], LogicalPlanSQLExportHelpers::PlanChildPath(path, 0));
  if (child.HasError()) {
    return PlanExportResult::Failure(child.GetIssues());
  }
  auto bindings =
    LogicalPlanSQLExportHelpers::CreateBindingContext({child.GetValue()});
  auto select = std::make_unique<SelectNode>();
  select->from_table =
    LogicalPlanSQLExportHelpers::CreateSubquery(std::move(child.GetValue()));
  auto expressions = LogicalPlanSQLExportHelpers::CollectExpressions(op);
  for (idx_t i = 0; i < expressions.size(); i++) {
    auto expression =
      context.ExportExpression(op, expressions, i, bindings, path);
    if (expression.HasError()) {
      return PlanExportResult::Failure(expression.GetIssues());
    }
    select->select_list.push_back(std::move(expression.GetValue()));
  }
  return op.ExportQuery(std::move(select), path);
}

TEST(SqlExportPlanExtensionsTest,
     ExtensionOperatorsWithoutSQLReconstructionRemainUnsupported) {
  Connection connection;
  auto plan = LeafExtension("unhandled_extension", TableIndex(82));
  RequirePlanExportIssue(
    LogicalPlanSQLExporter::Export(*connection.context, *plan),
    LogicalPlanVerificationIssueCode::UNSUPPORTED_EXTENSION);
}

TEST(SqlExportPlanExtensionsTest,
     SQLVerificationFallbackPreservesExtensionReconstructionFailures) {
  Connection connection;
  for (bool allow_unsupported : {false, true}) {
    auto plan = LeafExtension("failed_extension", TableIndex(82));
    plan->export_sql = [](SQLExportExtensionOperator&,
                          LogicalPlanSQLExportContext&,
                          const LogicalPlanVerificationPath& path) {
      auto unsupported = LogicalPlanSQLExportHelpers::PlanUnsupportedFeature(
        path, "extension_feature", "Unsupported extension feature");
      auto defect = SQLExportHelpers::MakeIssue(
        LogicalPlanVerificationIssueCode::INTERNAL_INVARIANT,
        LogicalPlanVerificationPhase::PLAN_EXPORT, path, {},
        "Extension reconstruction defect");
      return PlanExportResult::Failure(
        {std::move(unsupported), std::move(defect)});
    };
    auto exported = LogicalPlanSQLExporter::Export(*connection.context, *plan);
    ASSERT_TRUE(exported.HasError());
    ASSERT_TRUE(exported.GetIssues().size() == 2);
    ASSERT_TRUE(exported.GetIssues()[0].code ==
                LogicalPlanVerificationIssueCode::UNSUPPORTED_EXPORT_FEATURE);
    ASSERT_TRUE(exported.GetIssues()[1].code ==
                LogicalPlanVerificationIssueCode::INTERNAL_INVARIANT);
    LogicalExplain explain(std::move(plan), ExplainType::EXPLAIN_SQL,
                           ProfilerPrintFormat::Default(),
                           ExplainFormatShape::CLI);
    explain.allow_unsupported_sql = allow_unsupported;
#ifndef DUCKDB_CRASH_ON_ASSERT
    ASSERT_THROW(explain.CreateSQLResult(*connection.context, TableIndex(83)),
                 InternalException);
#endif
  }
}

TEST(SqlExportPlanExtensionsTest,
     ExtensionSQLReconstructionOwnsItsResultAndPreservesPositionalBindings) {
  std::optional<LogicalPlanSQLExportRelation> owned;
  {
    Connection connection;
    std::vector<ColumnBinding> bindings;
    std::vector<std::unique_ptr<Expression>> expressions;
    for (idx_t i : {idx_t(1), idx_t(0)}) {
      bindings.emplace_back(TableIndex(85), ProjectionIndex(i));
      expressions.push_back(std::make_unique<BoundColumnRefExpression>(
        Identifier("same"), LogicalType::INTEGER, bindings.back()));
    }
    auto plan = std::make_unique<SQLExportExtensionOperator>(
      "positional_child", bindings,
      std::vector<LogicalType>(2, LogicalType::INTEGER),
      std::vector<TableIndex>{}, std::move(expressions));
    plan->children.push_back(
      IntegerValues(TableIndex(85), {{10, 20}, {10, 20}}));
    plan->export_sql = ExportExtensionProjection;
    auto result = LogicalPlanSQLExporter::Export(*connection.context, *plan);
    ASSERT_TRUE(result.IsSuccess());
    owned = std::move(result.GetValue());
    downCast<LogicalExpressionGet>(*plan->children[0]).expressions[0][0] =
      std::make_unique<BoundDefaultExpression>(LogicalType::INTEGER);
    auto failure = LogicalPlanSQLExporter::Export(*connection.context, *plan);
    RequireLogicalPlanExportIssue(
      failure, LogicalPlanVerificationIssueCode::UNSUPPORTED_EXPRESSION,
      LogicalPlanVerificationPhase::EXPRESSION_EXPORT,
      LogicalPlanVerificationPath{
        LogicalPlanVerificationPathRoot::LOGICAL_PLAN,
        {{LogicalPlanVerificationPathComponentType::OPERATOR_CHILD, 0},
         {LogicalPlanVerificationPathComponentType::OPERATOR_EXPRESSION, 0}}});
  }

  Connection connection;
  auto rows = connection.Query(owned->query->ToString());
  rows->ThrowIfError();
  ASSERT_TRUE(rows->RowCount() == 2);
  auto row_values = rows->Collection().GetRows();
  for (idx_t row = 0; row < 2; row++) {
    ASSERT_TRUE(row_values.GetValue(0, row) == Value::INTEGER(20));
    ASSERT_TRUE(row_values.GetValue(1, row) == Value::INTEGER(10));
  }
}

TEST(SqlExportPlanExtensionsTest,
     ExtensionSQLReconstructionPropagatesExceptions) {
  Connection connection;
  auto plan = LeafExtension("throwing_extension", TableIndex(120));
  plan->export_sql =
    [](SQLExportExtensionOperator&, LogicalPlanSQLExportContext&,
       const LogicalPlanVerificationPath&) -> PlanExportResult {
    throw std::runtime_error("synthetic export failure");
  };
  ASSERT_THROW(LogicalPlanSQLExporter::Export(*connection.context, *plan),
               std::runtime_error);
}

TEST(SqlExportPlanExtensionsTest,
     IsolatesExtensionColumnNamesAndScopeModifiers) {
  Connection connection;
  for (const auto& sql :
       {"SELECT 42, 43", "SELECT 42 AS same, 43 AS same",
        "SELECT 42 AS \"odd.name\", 43 AS \"a b\"",
        "SELECT v.a, v.b FROM (VALUES (1,2),(1,2),(3,4)) v(a,b)",
        "SELECT DISTINCT v.a, v.b FROM (VALUES (1,2),(1,2),(3,4)) v(a,b)",
        "SELECT v.a, v.b FROM (VALUES (1,2),(3,4)) v(a,b) ORDER BY v.a DESC "
        "LIMIT 1",
        "SELECT v.a, v.b FROM (VALUES (1,2),(3,4)) v(a,b) LIMIT 0",
        "SELECT v.a, v.b FROM (VALUES (1,2),(3,4)) v(a,b) QUALIFY row_number() "
        "OVER ()=1",
        "WITH v(a,b) AS (VALUES (11,12)) SELECT v.a,v.b FROM v"}) {
    SCOPED_TRACE(sql);
    auto leaf = std::make_unique<SQLExportExtensionOperator>(
      "positional",
      std::vector<ColumnBinding>{{TableIndex(800), ProjectionIndex(0)},
                                 {TableIndex(800), ProjectionIndex(1)}},
      std::vector<LogicalType>{LogicalType::INTEGER, LogicalType::INTEGER},
      std::vector<TableIndex>{TableIndex(800)});
    std::vector<std::unique_ptr<Expression>> expressions;
    for (auto index : {1, 0, 1}) {
      expressions.push_back(std::make_unique<BoundColumnRefExpression>(
        LogicalType::INTEGER,
        ColumnBinding(TableIndex(800), ProjectionIndex(index))));
    }
    leaf->export_sql = [&](SQLExportExtensionOperator& op,
                           LogicalPlanSQLExportContext&,
                           const LogicalPlanVerificationPath& path) {
      Parser parser(*connection.context);
      parser.ParseQuery(sql);
      return op.ExportQuery(
        std::move(downCast<SelectStatement>(*parser.statements[0]).node), path);
    };
    auto plan =
      PlanProjection(TableIndex(801), std::move(leaf), std::move(expressions));
    auto exported = LogicalPlanSQLExporter::Export(*connection.context, *plan);
    ASSERT_TRUE(exported.IsSuccess());
    ASSERT_TRUE(exported.GetValue().fields.size() == 3);
    auto direct =
      connection.Query("SELECT q.b,q.a,q.b FROM (" + std::string(sql) +
                       ") q(a,b) ORDER BY 1,2,3");
    auto result = connection.Query(exported.GetValue().query->ToString() +
                                   " ORDER BY 1,2,3");
    ASSERT_FALSE(direct->HasError());
    ASSERT_FALSE(result->HasError());
    ASSERT_TRUE(result->GetTypes() == direct->GetTypes());
    test::CheckRows(*result, *direct);
    if (std::string(sql).find("WITH") != std::string::npos) {
      ASSERT_TRUE(
        downCast<SelectNode>(*exported.GetValue().query).from_table->type ==
        TableReferenceType::SUBQUERY);
    }
  }
}

}  // namespace duckdb::plan_test
