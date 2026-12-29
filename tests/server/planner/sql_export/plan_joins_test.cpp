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
#include <stdexcept>
#include <string>
#include <type_traits>
#include <utility>
#include <vector>

#include "iresearch/utils/meta/down_cast.hpp"
#include "server/parser/parser.hpp"
#include "server/parser/query_node/select.hpp"
#include "server/parser/statement/logical_plan.hpp"
#include "server/parser/statement/select.hpp"
#include "server/parser/tableref/join.hpp"
#include "server/planner/expression/columnref.hpp"
#include "server/planner/operator/comparison_join.hpp"
#include "server/planner/operator/cross_product.hpp"
#include "server/planner/operator/empty_result.hpp"
#include "server/planner/sql_export/helpers.hpp"
#include "server/planner/sql_export/plan_exporter.hpp"
#include "server/session/connection.hpp"
#include "tests/server/check_result.hpp"
#include "tests/server/engine_context.hpp"
#include "tests/server/planner/sql_export/plan.hpp"
#include "tests/server/planner/sql_export/query.hpp"

namespace duckdb::plan_test {

using irs::utils::downCast;

TEST(SqlExportPlanJoinsTest, InlinesPlainJoinSourcesWithoutAliasCapture) {
  Connection connection;
  sdb::test::BeginStatement(*connection.context);
  for (auto aliases : {std::pair<std::string, std::string>{"v", "w"},
                       {"v", "v"},
                       {"r1", "v"},
                       {"v", "r0"},
                       {"r1", "r0"}}) {
    for (bool filtered : {false, true}) {
      if (filtered && (aliases.first != "v" || aliases.second == "v")) {
        continue;
      }
      SCOPED_TRACE(aliases.first);
      SCOPED_TRACE(aliases.second);
      SCOPED_TRACE(filtered);
      auto leaf = [](const std::string& name, idx_t index) {
        return std::make_unique<SQLExportExtensionOperator>(
          name,
          std::vector<ColumnBinding>{{TableIndex(index), ProjectionIndex(0)}},
          std::vector<LogicalType>{LogicalType::INTEGER},
          std::vector<TableIndex>{TableIndex(index)});
      };
      auto plan = std::make_unique<LogicalCrossProduct>(leaf("left", 800),
                                                        leaf("right", 801));
      plan->ResolveOperatorTypes();
      auto export_source = [&](SQLExportExtensionOperator& input,
                               LogicalPlanSQLExportContext&,
                               const LogicalPlanVerificationPath& path) {
        auto is_left = input.GetExtensionName() == "left";
        auto alias = is_left ? aliases.first : aliases.second;
        auto values = is_left ? "(VALUES(1),(2))" : "(VALUES(10),(20))";
        auto sql =
          "SELECT " + alias + ".x FROM " + values + " " + alias + "(x)";
        if (is_left && filtered) {
          sql += " WHERE " + alias + ".x=1";
        }
        Parser parser(*connection.context);
        parser.ParseQuery(sql);
        return input.ExportQuery(
          std::move(downCast<SelectStatement>(*parser.statements[0]).node),
          path);
      };
      for (auto& child : plan->children) {
        downCast<SQLExportExtensionOperator>(*child).export_sql = export_source;
      }
      auto exported =
        LogicalPlanSQLExporter::Export(*connection.context, *plan);
      SCOPED_TRACE((exported.HasError() ? exported.GetIssues()[0].message
                                        : std::string()));
      ASSERT_TRUE(exported.IsSuccess());
      if (aliases.first == "v" && aliases.second == "w" && !filtered) {
        auto& join = downCast<JoinRef>(
          *downCast<SelectNode>(*exported.GetValue().query).from_table);
        ASSERT_TRUE(join.left->alias == Identifier("v"));
        ASSERT_TRUE(join.right->alias == Identifier("w"));
      }
      auto sql = exported.GetValue().query->ToString() + " ORDER BY 1,2";
      SCOPED_TRACE(sql);
      auto generated = connection.Query(sql);
      generated->ThrowIfError();
      if (filtered) {
        test::CheckColumn(*generated, 0, {1, 1});
        test::CheckColumn(*generated, 1, {10, 20});
      } else {
        test::CheckColumn(*generated, 0, {1, 1, 2, 2});
        test::CheckColumn(*generated, 1, {10, 20, 10, 20});
      }
    }
  }
  connection.Rollback();
}

TEST(SqlExportPlanJoinsTest,
     GroupedMARKExportRequiresReconstructibleRetainedMetadata) {
  Connection connection;
  sdb::test::BeginStatement(*connection.context);
  const std::vector<LogicalType> types{LogicalType::VARCHAR_COLLATION("nocase"),
                                       LogicalType::BIGINT,
                                       LogicalType::INTEGER};
  auto join = std::make_unique<LogicalComparisonJoin>(JoinType::MARK);
  join->mark_index = TableIndex(1102);
  for (idx_t side = 0; side < 2; side++) {
    std::vector<ColumnBinding> bindings;
    for (idx_t i = 0; i < types.size(); i++) {
      bindings.emplace_back(TableIndex(1100 + side), ProjectionIndex(i));
    }
    join->children.push_back(
      std::make_unique<LogicalEmptyResult>(types, std::move(bindings)));
  }
  for (idx_t i = 0; i < types.size(); i++) {
    join->conditions.emplace_back(
      std::make_unique<BoundColumnRefExpression>(
        types[i], ColumnBinding(TableIndex(1100), ProjectionIndex(i))),
      std::make_unique<BoundColumnRefExpression>(
        types[i], ColumnBinding(TableIndex(1101), ProjectionIndex(i))),
      i + 1 == types.size() ? ExpressionType::COMPARE_EQUAL
                            : ExpressionType::COMPARE_NOT_DISTINCT_FROM);
  }
  join->ResolveOperatorTypes();
  const std::vector<LogicalType> groups{types[0], types[1]};
  join->mark_types = groups;
  ASSERT_TRUE(
    LogicalPlanSQLExporter::Export(*connection.context, *join).IsSuccess());
  for (auto& metadata : std::vector<std::vector<LogicalType>>{
         {},
         {types[0]},
         {types[1], types[0]},
         {LogicalType::VARCHAR, types[1]},
         {LogicalType::VARCHAR_COLLATION("noaccent"), types[1]}}) {
    join->mark_types = metadata;
    auto exported = LogicalPlanSQLExporter::Export(*connection.context, *join);
    RequirePlanExportIssue(
      exported, LogicalPlanVerificationIssueCode::UNSUPPORTED_EXPORT_FEATURE);
  }
  join->mark_types = groups;
  std::swap(join->conditions[0], join->conditions[2]);
  RequirePlanExportIssue(
    LogicalPlanSQLExporter::Export(*connection.context, *join),
    LogicalPlanVerificationIssueCode::UNSUPPORTED_EXPORT_FEATURE);
  connection.Rollback();
}

TEST(SqlExportPlanJoinsTest, PreservesJoinOutputMapsAndEmptySides) {
  Connection connection;
  sdb::test::BeginStatement(*connection.context);
  for (auto type :
       {JoinType::INNER, JoinType::LEFT, JoinType::RIGHT, JoinType::OUTER,
        JoinType::SEMI, JoinType::ANTI, JoinType::RIGHT_SEMI,
        JoinType::RIGHT_ANTI, JoinType::MARK, JoinType::SINGLE}) {
    for (idx_t empty_mask : {0, 1, 2, 3}) {
      SCOPED_TRACE(testing::PrintToString(type));
      SCOPED_TRACE(empty_mask);
      std::unique_ptr<LogicalOperator> left =
        IntegerValues(TableIndex(1010), {{1, 10}, {2, 20}, {2, 21}});
      std::unique_ptr<LogicalOperator> right =
        IntegerValues(TableIndex(1011), {{2, 100}, {3, 200}});
      if (empty_mask & 1) {
        left = std::make_unique<LogicalEmptyResult>(std::move(left));
      }
      if (empty_mask & 2) {
        right = std::make_unique<LogicalEmptyResult>(std::move(right));
      }
      auto join = std::make_unique<LogicalComparisonJoin>(type);
      join->mark_index = TableIndex(1012);
      join->left_projection_map = {ProjectionIndex(1)};
      join->right_projection_map = {ProjectionIndex(1), ProjectionIndex(0)};
      join->conditions.emplace_back(
        std::make_unique<BoundColumnRefExpression>(
          LogicalType::INTEGER,
          ColumnBinding(TableIndex(1010), ProjectionIndex(0))),
        std::make_unique<BoundColumnRefExpression>(
          LogicalType::INTEGER,
          ColumnBinding(TableIndex(1011), ProjectionIndex(0))),
        ExpressionType::COMPARE_EQUAL);
      join->children.push_back(std::move(left));
      join->children.push_back(std::move(right));
      join->ResolveOperatorTypes();
      auto exported =
        LogicalPlanSQLExporter::Export(*connection.context, *join);
      ASSERT_TRUE(exported.IsSuccess());
      connection.Query("PRAGMA disable_optimizer")->ThrowIfError();
      auto direct = connection.Query(
        std::make_unique<LogicalPlanStatement>(std::move(join)));
      connection.Query("PRAGMA enable_optimizer")->ThrowIfError();
      auto generated = connection.Query(exported.GetValue().query->ToString());
      direct->ThrowIfError();
      generated->ThrowIfError();
      ASSERT_TRUE(generated->GetTypes() == direct->GetTypes());
      ASSERT_TRUE(SQLExportRows(*generated, false) ==
                  SQLExportRows(*direct, false));
    }
  }
  connection.Rollback();
}

}  // namespace duckdb::plan_test
