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

#include <absl/cleanup/cleanup.h>
#include <absl/strings/match.h>
#include <gtest/gtest.h>

#include <cstdint>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/execution/plan/column_binding_resolver.hpp"
#include "server/planner/expression/columnref.hpp"
#include "server/planner/expression/conjunction.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/operator/cross_product.hpp"
#include "server/planner/operator/dummy_scan.hpp"
#include "server/planner/operator/expression_get.hpp"
#include "server/planner/operator/extension_operator.hpp"
#include "server/planner/operator/filter.hpp"
#include "server/planner/operator/projection.hpp"
#include "server/planner/plan_verifier.hpp"
#include "server/session/connection.hpp"

namespace duckdb {

using irs::utils::downCast;

namespace {

class VerificationExtensionOperator final : public LogicalExtensionOperator {
 public:
  VerificationExtensionOperator(ColumnBinding binding,
                                std::vector<TableIndex> table_indexes)
    : _binding{binding}, _table_indexes{std::move(table_indexes)} {}

  std::vector<ColumnBinding> GetColumnBindings() final { return {_binding}; }

  std::vector<TableIndex> GetTableIndex() const final { return _table_indexes; }

  PhysicalOperator& CreatePlan(ClientContext&, PhysicalPlanGenerator&) final {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG("Synthetic verification operator cannot create a physical plan"));
  }

 protected:
  void ResolveTypes() final { types = {LogicalType::INTEGER}; }

 private:
  ColumnBinding _binding;
  std::vector<TableIndex> _table_indexes;
};

class IncompleteTypeLeaf : public LogicalOperator {
 public:
  IncompleteTypeLeaf(TableIndex table_index_p, LogicalType type_p)
    : LogicalOperator(LogicalOperatorType::LOGICAL_DUMMY_SCAN),
      table_index(table_index_p),
      type(std::move(type_p)) {}

  std::vector<ColumnBinding> GetColumnBindings() final {
    return {ColumnBinding(table_index, ProjectionIndex(0))};
  }

  std::vector<TableIndex> GetTableIndex() const final { return {table_index}; }

 protected:
  void ResolveTypes() final { types = {type}; }

 private:
  TableIndex table_index;
  LogicalType type;
};

static std::unique_ptr<LogicalProjection> ReferenceProjection(
  TableIndex table_index, ColumnBinding binding, LogicalType type,
  std::unique_ptr<LogicalOperator> child,
  const std::string& alias = std::string()) {
  std::vector<std::unique_ptr<Expression>> expressions;
  if (alias.empty()) {
    expressions.push_back(
      std::make_unique<BoundColumnRefExpression>(type, binding));
  } else {
    expressions.push_back(std::make_unique<BoundColumnRefExpression>(
      Identifier(alias), type, binding));
  }
  auto result =
    std::make_unique<LogicalProjection>(table_index, std::move(expressions));
  result->children.push_back(std::move(child));
  return result;
}

static std::unique_ptr<LogicalProjection> ProjectFromScan(
  TableIndex child_index, ColumnBinding binding, LogicalType type,
  const std::string& alias) {
  return ReferenceProjection(
    TableIndex(child_index.index + 1), binding, std::move(type),
    std::make_unique<LogicalDummyScan>(child_index), alias);
}

static std::unique_ptr<LogicalProjection> InvalidProjection(
  TableIndex child_index, TableIndex invalid_index, const std::string& alias) {
  return ProjectFromScan(child_index,
                         ColumnBinding(invalid_index, ProjectionIndex(0)),
                         LogicalType::INTEGER, alias);
}

static const Value& GetFact(const LogicalPlanVerificationIssue& issue,
                            const std::string& name) {
  for (auto& fact : issue.facts) {
    if (fact.first == name) {
      return fact.second;
    }
  }
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                  ERR_MSG("Missing logical plan verification issue fact"));
}

static void RequireInvariant(const LogicalPlanVerificationIssue& issue,
                             const std::string& invariant,
                             const LogicalPlanVerificationPath& path) {
  ASSERT_TRUE(issue.code ==
              LogicalPlanVerificationIssueCode::INTERNAL_INVARIANT);
  ASSERT_TRUE(issue.phase == LogicalPlanVerificationPhase::VERIFY);
  ASSERT_TRUE(issue.path == path);
  ASSERT_TRUE(GetFact(issue, "invariant") == Value(invariant));
}

static std::unique_ptr<LogicalExpressionGet> IntegerExpressionGet(
  TableIndex table_index) {
  std::vector<std::vector<std::unique_ptr<Expression>>> rows;
  std::vector<std::unique_ptr<Expression>> row;
  row.push_back(std::make_unique<BoundConstantExpression>(Value::INTEGER(42)));
  rows.push_back(std::move(row));
  return std::make_unique<LogicalExpressionGet>(
    table_index, std::vector<LogicalType>{LogicalType::INTEGER},
    std::move(rows));
}

TEST(LogicalPlanVerificationTest, RejectsUnsafeLogicalOperatorSlots) {
  {
    SCOPED_TRACE("null child slot");
    std::vector<std::unique_ptr<Expression>> expressions;
    expressions.push_back(
      std::make_unique<BoundConstantExpression>(Value::INTEGER(42)));
    auto plan = std::make_unique<LogicalProjection>(TableIndex(1),
                                                    std::move(expressions));
    plan->children.push_back(nullptr);

    auto result = LogicalPlanVerifier::VerifyAlways(*plan);
    ASSERT_TRUE(result.IsValid());
    ASSERT_TRUE(result.GetIssues().size() == 1);
    RequireInvariant(
      result.GetIssues()[0], "null_operator_child",
      LogicalPlanVerificationPath{
        LogicalPlanVerificationPathRoot::LOGICAL_PLAN,
        {{LogicalPlanVerificationPathComponentType::OPERATOR_CHILD, 0}}});
    ASSERT_TRUE(GetFact(result.GetIssues()[0], "child_index") ==
                Value::UBIGINT(0));
  }

  {
    SCOPED_TRACE("null operator expression slot");
    std::vector<std::unique_ptr<Expression>> expressions;
    expressions.push_back(nullptr);
    auto plan = std::make_unique<LogicalProjection>(TableIndex(2),
                                                    std::move(expressions));
    plan->children.push_back(std::make_unique<LogicalDummyScan>(TableIndex(3)));

    auto result = LogicalPlanVerifier::VerifyAlways(*plan);
    ASSERT_TRUE(result.IsValid());
    ASSERT_TRUE(result.GetIssues().size() == 1);
    RequireInvariant(
      result.GetIssues()[0], "null_operator_expression",
      LogicalPlanVerificationPath{
        LogicalPlanVerificationPathRoot::LOGICAL_PLAN,
        {{LogicalPlanVerificationPathComponentType::OPERATOR_EXPRESSION, 0}}});
    ASSERT_TRUE(GetFact(result.GetIssues()[0], "expression_index") ==
                Value::UBIGINT(0));
  }
}

TEST(LogicalPlanVerificationTest, RetainsValidValuesAndFilterProjection) {
  auto values = IntegerExpressionGet(TableIndex(19));
  values->children.push_back(
    std::make_unique<LogicalDummyScan>(TableIndex(20)));
  auto filter = std::make_unique<LogicalFilter>(
    std::make_unique<BoundConstantExpression>(Value::BOOLEAN(true)));
  filter->projection_map.push_back(ProjectionIndex(0));
  filter->children.push_back(std::move(values));
  ASSERT_TRUE(LogicalPlanVerifier::VerifyAlways(*filter).IsSuccess());
  ASSERT_TRUE(filter->types == std::vector<LogicalType>{LogicalType::INTEGER});
}

TEST(LogicalPlanVerificationTest, AcceptsProjectionOverScan) {
  auto child_index = TableIndex(30);
  auto child = std::make_unique<LogicalDummyScan>(child_index);
  auto plan = ReferenceProjection(
    TableIndex(31), ColumnBinding(child_index, ProjectionIndex(0)),
    LogicalType::INTEGER, std::move(child));
  auto result = LogicalPlanVerifier::VerifyAlways(*plan);
  ASSERT_TRUE(result.IsValid());
  ASSERT_TRUE(result.IsSuccess());
}

TEST(LogicalPlanVerificationTest, ReportsExactBindingAndTypePaths) {
  {
    SCOPED_TRACE("invalid projection binding");
    auto child_index = TableIndex(40);
    auto invalid_binding = ColumnBinding(TableIndex(400), ProjectionIndex(3));
    auto child = ProjectFromScan(child_index, invalid_binding,
                                 LogicalType::INTEGER, "invalid_binding");
    auto plan = ReferenceProjection(
      TableIndex(42), ColumnBinding(TableIndex(41), ProjectionIndex(0)),
      LogicalType::INTEGER, std::move(child));

    auto result = LogicalPlanVerifier::VerifyAlways(*plan);
    ASSERT_TRUE(result.IsValid());
    ASSERT_TRUE(result.GetIssues().size() == 1);
    auto& issue = result.GetIssues()[0];
    ASSERT_TRUE(issue.code ==
                LogicalPlanVerificationIssueCode::INVALID_BINDING);
    ASSERT_TRUE((
      issue.path ==
      LogicalPlanVerificationPath{
        LogicalPlanVerificationPathRoot::LOGICAL_PLAN,
        {{LogicalPlanVerificationPathComponentType::OPERATOR_CHILD, 0},
         {LogicalPlanVerificationPathComponentType::OPERATOR_EXPRESSION, 0}}}));
    ASSERT_TRUE(GetFact(issue, "table_index") == Value::UBIGINT(400));
    ASSERT_TRUE(GetFact(issue, "column_index") == Value::UBIGINT(3));
  }

  {
    SCOPED_TRACE("parent reference type mismatch");
    auto child_index = TableIndex(50);
    auto plan = ReferenceProjection(
      TableIndex(51), ColumnBinding(child_index, ProjectionIndex(0)),
      LogicalType::VARCHAR, std::make_unique<LogicalDummyScan>(child_index));

    auto result = LogicalPlanVerifier::VerifyAlways(*plan);
    ASSERT_TRUE(result.IsValid());
    ASSERT_TRUE(result.GetIssues().size() == 1);
    auto& issue = result.GetIssues()[0];
    ASSERT_TRUE(issue.code == LogicalPlanVerificationIssueCode::TYPE_MISMATCH);
    ASSERT_TRUE((
      issue.path ==
      LogicalPlanVerificationPath{
        LogicalPlanVerificationPathRoot::LOGICAL_PLAN,
        {{LogicalPlanVerificationPathComponentType::OPERATOR_EXPRESSION, 0}}}));
    ASSERT_TRUE(issue.construct->type ==
                LogicalPlanVerificationConstructType::BINDING_TYPE_MISMATCH);
    ASSERT_TRUE(issue.construct->type_mismatch->expected_type ==
                LogicalType::INTEGER);
    ASSERT_TRUE(issue.construct->type_mismatch->actual_type ==
                LogicalType::VARCHAR);
  }

  {
    SCOPED_TRACE("nested expression binding");
    auto child_index = TableIndex(55);
    auto invalid_binding = ColumnBinding(TableIndex(550), ProjectionIndex(0));
    std::vector<std::unique_ptr<Expression>> expressions;
    expressions.push_back(std::make_unique<BoundConjunctionExpression>(
      ExpressionType::CONJUNCTION_AND,
      std::make_unique<BoundColumnRefExpression>(LogicalType::BOOLEAN,
                                                 invalid_binding),
      std::make_unique<BoundConstantExpression>(Value::BOOLEAN(true))));
    auto child = std::make_unique<LogicalProjection>(TableIndex(56),
                                                     std::move(expressions));
    child->children.push_back(std::make_unique<LogicalDummyScan>(child_index));
    auto plan = ReferenceProjection(
      TableIndex(57), ColumnBinding(TableIndex(56), ProjectionIndex(0)),
      LogicalType::BOOLEAN, std::move(child));

    auto result = LogicalPlanVerifier::VerifyAlways(*plan);
    ASSERT_TRUE(result.IsValid());
    ASSERT_TRUE(result.GetIssues().size() == 1);
    ASSERT_TRUE(
      (result.GetIssues()[0].path ==
       LogicalPlanVerificationPath{
         LogicalPlanVerificationPathRoot::LOGICAL_PLAN,
         {{LogicalPlanVerificationPathComponentType::OPERATOR_CHILD, 0},
          {LogicalPlanVerificationPathComponentType::OPERATOR_EXPRESSION, 0},
          {LogicalPlanVerificationPathComponentType::EXPRESSION_CHILD, 0}}}));
  }
}

TEST(LogicalPlanVerificationTest, StructuresMalformedExpressionBindings) {
  auto VerifyInvalidBinding =
    [](std::unique_ptr<LogicalOperator> plan,
       const LogicalPlanVerificationPath& expected_path,
       const ColumnBinding& expected_binding) {
      auto result = LogicalPlanVerifier::VerifyAlways(*plan);
      ASSERT_TRUE(result.IsValid());
      ASSERT_TRUE(result.GetIssues().size() == 1);
      auto& issue = result.GetIssues()[0];
      ASSERT_TRUE(issue.code ==
                  LogicalPlanVerificationIssueCode::INVALID_BINDING);
      ASSERT_TRUE(issue.path == expected_path);
      ASSERT_TRUE(GetFact(issue, "table_index") ==
                  Value::UBIGINT(expected_binding.table_index.index));
      ASSERT_TRUE(
        GetFact(issue, "column_index") ==
        Value::UBIGINT(expected_binding.column_index.GetIndexUnsafe()));
      ASSERT_TRUE(GetFact(issue, "table_index_valid") ==
                  Value::BOOLEAN(expected_binding.table_index.IsValid()));
      ASSERT_TRUE(GetFact(issue, "column_index_valid") ==
                  Value::BOOLEAN(expected_binding.column_index.IsValid()));
    };

  {
    SCOPED_TRACE("root invalid table component");
    auto binding = ColumnBinding(TableIndex(), ProjectionIndex(0));
    auto plan = ProjectFromScan(TableIndex(401), binding, LogicalType::INTEGER,
                                "root_invalid_table");
    VerifyInvalidBinding(
      std::move(plan),
      LogicalPlanVerificationPath{
        LogicalPlanVerificationPathRoot::LOGICAL_PLAN,
        {{LogicalPlanVerificationPathComponentType::OPERATOR_EXPRESSION, 0}}},
      binding);
  }

  {
    SCOPED_TRACE("root invalid column component");
    auto binding = ColumnBinding(TableIndex(402), ProjectionIndex());
    auto plan = ProjectFromScan(TableIndex(402), binding, LogicalType::INTEGER,
                                "root_invalid_column");
    VerifyInvalidBinding(
      std::move(plan),
      LogicalPlanVerificationPath{
        LogicalPlanVerificationPathRoot::LOGICAL_PLAN,
        {{LogicalPlanVerificationPathComponentType::OPERATOR_EXPRESSION, 0}}},
      binding);
  }

  {
    SCOPED_TRACE("root invalid table and column components");
    auto binding = ColumnBinding(TableIndex(), ProjectionIndex());
    auto plan = ProjectFromScan(TableIndex(403), binding, LogicalType::INTEGER,
                                "root_invalid_both");
    VerifyInvalidBinding(
      std::move(plan),
      LogicalPlanVerificationPath{
        LogicalPlanVerificationPathRoot::LOGICAL_PLAN,
        {{LogicalPlanVerificationPathComponentType::OPERATOR_EXPRESSION, 0}}},
      binding);
  }

  {
    SCOPED_TRACE("nested invalid table component");
    auto child_index = TableIndex(404);
    auto binding = ColumnBinding(TableIndex(), ProjectionIndex(0));
    auto pass_through = ProjectFromScan(
      child_index, binding, LogicalType::INTEGER, "nested_invalid_table");
    auto plan = ReferenceProjection(
      TableIndex(406), ColumnBinding(TableIndex(405), ProjectionIndex(0)),
      LogicalType::INTEGER, std::move(pass_through));
    VerifyInvalidBinding(
      std::move(plan),
      LogicalPlanVerificationPath{
        LogicalPlanVerificationPathRoot::LOGICAL_PLAN,
        {{LogicalPlanVerificationPathComponentType::OPERATOR_CHILD, 0},
         {LogicalPlanVerificationPathComponentType::OPERATOR_EXPRESSION, 0}}},
      binding);
  }

  {
    SCOPED_TRACE("nested invalid column component");
    auto child_index = TableIndex(406);
    auto binding = ColumnBinding(child_index, ProjectionIndex());
    auto pass_through = ProjectFromScan(
      child_index, binding, LogicalType::INTEGER, "nested_invalid_column");
    auto plan = ReferenceProjection(
      TableIndex(408), ColumnBinding(TableIndex(407), ProjectionIndex(0)),
      LogicalType::INTEGER, std::move(pass_through));
    VerifyInvalidBinding(
      std::move(plan),
      LogicalPlanVerificationPath{
        LogicalPlanVerificationPathRoot::LOGICAL_PLAN,
        {{LogicalPlanVerificationPathComponentType::OPERATOR_CHILD, 0},
         {LogicalPlanVerificationPathComponentType::OPERATOR_EXPRESSION, 0}}},
      binding);
  }

  {
    SCOPED_TRACE("nested invalid table and column components");
    auto child_index = TableIndex(408);
    auto binding = ColumnBinding(TableIndex(), ProjectionIndex());
    auto pass_through = ProjectFromScan(
      child_index, binding, LogicalType::INTEGER, "nested_invalid_both");
    auto plan = ReferenceProjection(
      TableIndex(410), ColumnBinding(TableIndex(409), ProjectionIndex(0)),
      LogicalType::INTEGER, std::move(pass_through));
    VerifyInvalidBinding(
      std::move(plan),
      LogicalPlanVerificationPath{
        LogicalPlanVerificationPathRoot::LOGICAL_PLAN,
        {{LogicalPlanVerificationPathComponentType::OPERATOR_CHILD, 0},
         {LogicalPlanVerificationPathComponentType::OPERATOR_EXPRESSION, 0}}},
      binding);
  }
}

TEST(LogicalPlanVerificationTest, RejectsReferencesToSiblingInput) {
  auto left_index = TableIndex(57);
  auto right_index = TableIndex(58);
  auto sibling_binding = ColumnBinding(left_index, ProjectionIndex(0));

  {
    SCOPED_TRACE("root binary operator");
    auto plan = std::make_unique<LogicalCrossProduct>(
      std::make_unique<LogicalDummyScan>(left_index),
      ProjectFromScan(right_index, sibling_binding, LogicalType::INTEGER,
                      "sibling_reference"));

    auto result = LogicalPlanVerifier::VerifyAlways(*plan);
    ASSERT_TRUE(result.IsValid());
    ASSERT_TRUE(result.GetIssues().size() == 1);
    ASSERT_TRUE(result.GetIssues()[0].code ==
                LogicalPlanVerificationIssueCode::INVALID_BINDING);
    ASSERT_TRUE((
      result.GetIssues()[0].path ==
      LogicalPlanVerificationPath{
        LogicalPlanVerificationPathRoot::LOGICAL_PLAN,
        {{LogicalPlanVerificationPathComponentType::OPERATOR_CHILD, 1},
         {LogicalPlanVerificationPathComponentType::OPERATOR_EXPRESSION, 0}}}));
  }

  {
    SCOPED_TRACE("nested binary operator");
    auto cross_product = std::make_unique<LogicalCrossProduct>(
      std::make_unique<LogicalDummyScan>(left_index),
      ProjectFromScan(right_index, sibling_binding, LogicalType::INTEGER,
                      "nested_sibling_reference"));
    auto plan = ReferenceProjection(
      TableIndex(60), ColumnBinding(TableIndex(59), ProjectionIndex(0)),
      LogicalType::INTEGER, std::move(cross_product));

    auto result = LogicalPlanVerifier::VerifyAlways(*plan);
    ASSERT_TRUE(result.IsValid());
    ASSERT_TRUE(result.GetIssues().size() == 1);
    ASSERT_TRUE(result.GetIssues()[0].code ==
                LogicalPlanVerificationIssueCode::INVALID_BINDING);
    ASSERT_TRUE((
      result.GetIssues()[0].path ==
      LogicalPlanVerificationPath{
        LogicalPlanVerificationPathRoot::LOGICAL_PLAN,
        {{LogicalPlanVerificationPathComponentType::OPERATOR_CHILD, 0},
         {LogicalPlanVerificationPathComponentType::OPERATOR_CHILD, 1},
         {LogicalPlanVerificationPathComponentType::OPERATOR_EXPRESSION, 0}}}));
  }
}

TEST(LogicalPlanVerificationTest, RejectsDuplicateAndInvalidTableIndexes) {
  {
    SCOPED_TRACE("duplicate table index");
    auto duplicate_index = TableIndex(70);
    auto plan = std::make_unique<LogicalCrossProduct>(
      std::make_unique<LogicalDummyScan>(duplicate_index),
      std::make_unique<LogicalDummyScan>(duplicate_index));

    auto result = LogicalPlanVerifier::VerifyAlways(*plan);
    ASSERT_TRUE(result.IsValid());
    ASSERT_TRUE(result.GetIssues().size() == 1);
    auto& issue = result.GetIssues()[0];
    ASSERT_TRUE(issue.code ==
                LogicalPlanVerificationIssueCode::INTERNAL_INVARIANT);
    ASSERT_TRUE(
      (issue.path ==
       LogicalPlanVerificationPath{
         LogicalPlanVerificationPathRoot::LOGICAL_PLAN,
         {{LogicalPlanVerificationPathComponentType::OPERATOR_CHILD, 1}}}));
    ASSERT_TRUE(GetFact(issue, "invariant") == Value("duplicate_table_index"));
    ASSERT_TRUE(GetFact(issue, "table_index") == Value::UBIGINT(70));
  }

  {
    SCOPED_TRACE("parent duplicate table index");
    auto duplicate_index = TableIndex(71);
    auto binding = ColumnBinding(duplicate_index, ProjectionIndex(0));
    auto plan =
      ReferenceProjection(duplicate_index, binding, LogicalType::INTEGER,
                          std::make_unique<LogicalDummyScan>(duplicate_index));

    auto result = LogicalPlanVerifier::VerifyAlways(*plan);
    ASSERT_TRUE(result.IsValid());
    ASSERT_TRUE(result.GetIssues().size() == 1);
    ASSERT_TRUE(result.GetIssues()[0].code ==
                LogicalPlanVerificationIssueCode::INTERNAL_INVARIANT);
    ASSERT_TRUE(result.GetIssues()[0].path == LogicalPlanVerificationPath{});
  }

  {
    SCOPED_TRACE("duplicate issues are suppressed");
    auto duplicate_index = TableIndex(75);
    auto plan = std::make_unique<VerificationExtensionOperator>(
      ColumnBinding(duplicate_index, ProjectionIndex(0)),
      std::vector<TableIndex>{duplicate_index, duplicate_index,
                              duplicate_index});

    auto result = LogicalPlanVerifier::VerifyAlways(*plan);
    ASSERT_TRUE(result.IsValid());
    ASSERT_TRUE(result.GetIssues().size() == 1);
    ASSERT_TRUE(result.GetIssues()[0].path == LogicalPlanVerificationPath{});
  }

  {
    SCOPED_TRACE("invalid root table-index ownership");
    auto binding = ColumnBinding(TableIndex(793), ProjectionIndex(0));
    auto plan = std::make_unique<VerificationExtensionOperator>(
      binding, std::vector<TableIndex>{TableIndex()});

    auto result = LogicalPlanVerifier::VerifyAlways(*plan);
    ASSERT_TRUE(result.IsValid());
    ASSERT_TRUE(result.GetIssues().size() == 1);
    ASSERT_TRUE(result.GetIssues()[0].code ==
                LogicalPlanVerificationIssueCode::INTERNAL_INVARIANT);
    ASSERT_TRUE(result.GetIssues()[0].path == LogicalPlanVerificationPath{});
    ASSERT_TRUE(GetFact(result.GetIssues()[0], "invariant") ==
                Value("invalid_table_index"));
    ASSERT_TRUE(GetFact(result.GetIssues()[0], "table_index_ordinal") ==
                Value::UBIGINT(0));
    ASSERT_TRUE(GetFact(result.GetIssues()[0], "table_index_valid") ==
                Value::BOOLEAN(false));
  }

  {
    SCOPED_TRACE("invalid nested table-index ownership");
    auto binding = ColumnBinding(TableIndex(794), ProjectionIndex(0));
    auto child = std::make_unique<VerificationExtensionOperator>(
      binding, std::vector<TableIndex>{TableIndex()});
    auto plan = ReferenceProjection(TableIndex(795), binding,
                                    LogicalType::INTEGER, std::move(child));

    auto result = LogicalPlanVerifier::VerifyAlways(*plan);
    ASSERT_TRUE(result.IsValid());
    ASSERT_TRUE(result.GetIssues().size() == 1);
    ASSERT_TRUE(result.GetIssues()[0].code ==
                LogicalPlanVerificationIssueCode::INTERNAL_INVARIANT);
    ASSERT_TRUE(
      (result.GetIssues()[0].path ==
       LogicalPlanVerificationPath{
         LogicalPlanVerificationPathRoot::LOGICAL_PLAN,
         {{LogicalPlanVerificationPathComponentType::OPERATOR_CHILD, 0}}}));
  }
}

TEST(LogicalPlanVerificationTest, PreservesSettingAndExtensionBindings) {
#ifdef SDB_FAULT_INJECTION
  Connection connection;
  auto reset = absl::MakeCleanup(
    [&] { connection.Query("RESET GLOBAL sdb_faults")->ThrowIfError(); });
#endif
  auto child_index = TableIndex(80);
  auto invalid_binding = ColumnBinding(TableIndex(800), ProjectionIndex(0));
  auto invalid_plan =
    ReferenceProjection(TableIndex(81), invalid_binding, LogicalType::INTEGER,
                        std::make_unique<LogicalDummyScan>(child_index));

#ifdef SDB_FAULT_INJECTION
  connection.Query("RESET GLOBAL sdb_faults")->ThrowIfError();
#endif
  invalid_plan->types = {LogicalType::VARCHAR};
  ASSERT_NO_THROW(LogicalPlanVerifier::Verify(*invalid_plan));
  ASSERT_TRUE(invalid_plan->types ==
              std::vector<LogicalType>{LogicalType::VARCHAR});
  ASSERT_TRUE(LogicalPlanVerifier::VerifyAlways(*invalid_plan).HasError());

#ifdef SDB_FAULT_INJECTION
  connection.Query("SET GLOBAL sdb_faults='verify_column_bindings'")
    ->ThrowIfError();
  ASSERT_THROW(LogicalPlanVerifier::Verify(*invalid_plan), irs::InternalError);
#endif

  auto valid_plan = ReferenceProjection(
    TableIndex(82), ColumnBinding(child_index, ProjectionIndex(0)),
    LogicalType::INTEGER, std::make_unique<LogicalDummyScan>(child_index));
  ASSERT_NO_THROW(LogicalPlanVerifier::Verify(*valid_plan));

  std::vector<std::unique_ptr<Expression>> malformed_expressions;
  malformed_expressions.push_back(
    std::make_unique<BoundConstantExpression>(Value::INTEGER(42)));
  auto malformed_plan = std::make_unique<LogicalProjection>(
    TableIndex(83), std::move(malformed_expressions));
  malformed_plan->children.push_back(nullptr);
#ifdef SDB_FAULT_INJECTION
  connection.Query("RESET GLOBAL sdb_faults")->ThrowIfError();
#endif
  ASSERT_NO_THROW(LogicalPlanVerifier::Verify(*malformed_plan));
#ifdef SDB_FAULT_INJECTION
  connection.Query("SET GLOBAL sdb_faults='verify_column_bindings'")
    ->ThrowIfError();
  ASSERT_THROW(LogicalPlanVerifier::Verify(*malformed_plan),
               irs::InternalError);
#endif

  auto legacy_index = TableIndex(90);
  auto legacy_plan = ReferenceProjection(
    TableIndex(91), ColumnBinding(legacy_index, ProjectionIndex(0)),
    LogicalType::VARCHAR,
    std::make_unique<VerificationExtensionOperator>(
      ColumnBinding(legacy_index, ProjectionIndex(0)),
      std::vector<TableIndex>{legacy_index}));
  auto legacy_result = LogicalPlanVerifier::VerifyAlways(*legacy_plan);
  ASSERT_TRUE(legacy_result.IsValid());
  ASSERT_TRUE(legacy_result.IsSuccess());

#ifdef SDB_FAULT_INJECTION
  auto child_failure =
    InvalidProjection(TableIndex(92), TableIndex(920), "legacy_child_first");
  auto mixed_failure = ReferenceProjection(
    TableIndex(94), ColumnBinding(TableIndex(930), ProjectionIndex(0)),
    LogicalType::INTEGER, std::move(child_failure), "canonical_parent_first");
  try {
    LogicalPlanVerifier::Verify(*mixed_failure);
    FAIL() << "Expected enabled verification to reject invalid bindings";
  } catch (const irs::InternalError& exception) {
    ASSERT_TRUE(absl::StrContains(exception.what(), "legacy_child_first"));
    ASSERT_FALSE(absl::StrContains(exception.what(), "canonical_parent_first"));
  }
#endif
}

TEST(LogicalPlanVerificationTest, DoesNotRewriteExpressions) {
  auto child_index = TableIndex(938);
  auto binding = ColumnBinding(child_index, ProjectionIndex(0));
  auto plan =
    ReferenceProjection(TableIndex(939), binding, LogicalType::INTEGER,
                        std::make_unique<LogicalDummyScan>(child_index));
  ASSERT_TRUE(plan->expressions[0]->GetExpressionClass() ==
              ExpressionClass::BOUND_COLUMN_REF);

  auto result = LogicalPlanVerifier::VerifyAlways(*plan);
  ASSERT_TRUE(result.IsValid());
  ASSERT_TRUE(result.IsSuccess());
  ASSERT_TRUE(plan->expressions[0]->GetExpressionClass() ==
              ExpressionClass::BOUND_COLUMN_REF);
  ASSERT_TRUE(
    downCast<BoundColumnRefExpression>(*plan->expressions[0]).Binding() ==
    binding);
}

TEST(LogicalPlanVerificationTest, ResolvesExtensionColumnReferences) {
  auto child_index = TableIndex(937);
  auto binding = ColumnBinding(child_index, ProjectionIndex(0));
  auto plan = std::make_unique<VerificationExtensionOperator>(
    binding, std::vector<TableIndex>{});
  plan->children.push_back(std::make_unique<LogicalDummyScan>(child_index));
  plan->expressions.push_back(
    std::make_unique<BoundColumnRefExpression>(LogicalType::INTEGER, binding));
  plan->ResolveOperatorTypes();
  ASSERT_TRUE(plan->expressions[0]->GetExpressionClass() ==
              ExpressionClass::BOUND_COLUMN_REF);

  ColumnBindingResolver resolver;
  ASSERT_NO_THROW(resolver.VisitOperator(*plan));
  ASSERT_TRUE(plan->expressions[0]->GetExpressionClass() ==
              ExpressionClass::BOUND_REF);
  ASSERT_TRUE(plan->expressions[0]->GetReturnType() == LogicalType::INTEGER);
}

TEST(LogicalPlanVerificationTest,
     NormalColumnBindingResolutionPreservesMatchingIncompleteTypes) {
  auto ResolveMatchingType = [](LogicalType type) {
    auto child_index = TableIndex(939);
    auto child = std::make_unique<IncompleteTypeLeaf>(child_index, type);
    auto plan = ReferenceProjection(
      TableIndex(940), ColumnBinding(child_index, ProjectionIndex(0)), type,
      std::move(child));
    plan->ResolveOperatorTypes();
    ASSERT_TRUE(plan->expressions[0]->GetExpressionClass() ==
                ExpressionClass::BOUND_COLUMN_REF);

    ColumnBindingResolver resolver;
    ASSERT_NO_THROW(resolver.VisitOperator(*plan));
    ASSERT_TRUE(plan->expressions[0]->GetExpressionClass() ==
                ExpressionClass::BOUND_REF);
    ASSERT_TRUE(plan->expressions[0]->GetReturnType() == type);
  };

  {
    SCOPED_TRACE("ANY");
    ResolveMatchingType(LogicalType::ANY);
  }
  {
    SCOPED_TRACE("TEMPLATE");
    ResolveMatchingType(LogicalType::TEMPLATE("T"));
  }
  {
    SCOPED_TRACE("nested incomplete type");
    ResolveMatchingType(LogicalType::LIST(LogicalType::ANY));
  }
}

TEST(LogicalPlanVerificationTest, StructuresIncompleteExpressionTypes) {
  auto VerifyIncompleteType = [](LogicalType expression_type,
                                 const std::string& alias) {
    auto child_index = TableIndex(940);
    auto plan = ProjectFromScan(child_index,
                                ColumnBinding(child_index, ProjectionIndex(0)),
                                std::move(expression_type), alias);
    auto result = LogicalPlanVerifier::VerifyAlways(*plan);
    ASSERT_TRUE(result.IsValid());
    ASSERT_TRUE(result.GetIssues().size() == 1);
    auto& issue = result.GetIssues()[0];
    ASSERT_TRUE(issue.code ==
                LogicalPlanVerificationIssueCode::INTERNAL_INVARIANT);
    ASSERT_TRUE((
      issue.path ==
      LogicalPlanVerificationPath{
        LogicalPlanVerificationPathRoot::LOGICAL_PLAN,
        {{LogicalPlanVerificationPathComponentType::OPERATOR_EXPRESSION, 0}}}));
    ASSERT_TRUE(GetFact(issue, "invariant") ==
                Value("incomplete_binding_type"));
    ASSERT_TRUE(GetFact(issue, "expected_type_complete") ==
                Value::BOOLEAN(true));
    ASSERT_TRUE(GetFact(issue, "actual_type_complete") ==
                Value::BOOLEAN(false));
  };

  {
    SCOPED_TRACE("ANY");
    VerifyIncompleteType(LogicalType::ANY, "incomplete_any");
  }
  {
    SCOPED_TRACE("TEMPLATE");
    VerifyIncompleteType(LogicalType::TEMPLATE("T"), "incomplete_template");
  }
  {
    SCOPED_TRACE("nested incomplete type");
    VerifyIncompleteType(LogicalType::LIST(LogicalType::ANY),
                         "incomplete_nested");
  }
  {
    SCOPED_TRACE("incomplete expected type");
    auto child_index = TableIndex(941);
    auto child =
      std::make_unique<IncompleteTypeLeaf>(child_index, LogicalType::ANY);
    auto plan = ReferenceProjection(
      TableIndex(942), ColumnBinding(child_index, ProjectionIndex(0)),
      LogicalType::INTEGER, std::move(child));
    auto result = LogicalPlanVerifier::VerifyAlways(*plan);
    ASSERT_TRUE(result.IsValid());
    ASSERT_TRUE(result.GetIssues().size() == 1);
    auto& issue = result.GetIssues()[0];
    ASSERT_TRUE(issue.code ==
                LogicalPlanVerificationIssueCode::INTERNAL_INVARIANT);
    ASSERT_TRUE((
      issue.path ==
      LogicalPlanVerificationPath{
        LogicalPlanVerificationPathRoot::LOGICAL_PLAN,
        {{LogicalPlanVerificationPathComponentType::OPERATOR_EXPRESSION, 0}}}));
    ASSERT_TRUE(GetFact(issue, "invariant") ==
                Value("incomplete_binding_type"));
    ASSERT_TRUE(GetFact(issue, "expected_type_complete") ==
                Value::BOOLEAN(false));
    ASSERT_TRUE(GetFact(issue, "actual_type_complete") == Value::BOOLEAN(true));
  }
}

static std::unique_ptr<LogicalOperator> MultipleIssuePlan(
  const std::string& left_alias, const std::string& right_alias) {
  return std::make_unique<LogicalCrossProduct>(
    InvalidProjection(TableIndex(100), TableIndex(1000), left_alias),
    InvalidProjection(TableIndex(102), TableIndex(1001), right_alias));
}

TEST(LogicalPlanVerificationTest, ResultsHaveDeterministicStructuralIdentity) {
  auto first_plan = MultipleIssuePlan("first_left", "first_right");
  auto second_plan = MultipleIssuePlan("second_left", "second_right");
  auto first = LogicalPlanVerifier::VerifyAlways(*first_plan);
  auto second = LogicalPlanVerifier::VerifyAlways(*second_plan);

  ASSERT_TRUE(first.IsValid());
  ASSERT_TRUE(second.IsValid());
  ASSERT_TRUE(first.GetIssues().size() == 2);
  ASSERT_TRUE(first.GetIssues() == second.GetIssues());
  ASSERT_TRUE(
    (first.GetIssues()[0].path ==
     LogicalPlanVerificationPath{
       LogicalPlanVerificationPathRoot::LOGICAL_PLAN,
       {{LogicalPlanVerificationPathComponentType::OPERATOR_CHILD, 0},
        {LogicalPlanVerificationPathComponentType::OPERATOR_EXPRESSION, 0}}}));
  ASSERT_TRUE(
    (first.GetIssues()[1].path ==
     LogicalPlanVerificationPath{
       LogicalPlanVerificationPathRoot::LOGICAL_PLAN,
       {{LogicalPlanVerificationPathComponentType::OPERATOR_CHILD, 1},
        {LogicalPlanVerificationPathComponentType::OPERATOR_EXPRESSION, 0}}}));
  ASSERT_TRUE(first.GetIssues()[0].message != second.GetIssues()[0].message);

  auto message_only_change = first.GetIssues()[0];
  message_only_change.message = "Different explanatory text";
  ASSERT_TRUE(message_only_change == first.GetIssues()[0]);
}

TEST(LogicalPlanVerificationTest, ResultRecordsEnforceTheirStructuralContract) {
  LogicalPlanVerificationPath full_plan_path{
    LogicalPlanVerificationPathRoot::LOGICAL_PLAN,
    {{LogicalPlanVerificationPathComponentType::OPERATOR_CHILD, 0},
     {LogicalPlanVerificationPathComponentType::OPERATOR_EXPRESSION, 1},
     {LogicalPlanVerificationPathComponentType::EXPRESSION_CHILD, 2}}};
  ASSERT_TRUE(full_plan_path.IsValid());
  ASSERT_TRUE((LogicalPlanVerificationPath{
    LogicalPlanVerificationPathRoot::STANDALONE_EXPRESSION,
    {{LogicalPlanVerificationPathComponentType::EXPRESSION_CHILD,
      0}}}.IsValid()));
  ASSERT_FALSE((LogicalPlanVerificationPath{
    LogicalPlanVerificationPathRoot::LOGICAL_PLAN,
    {{LogicalPlanVerificationPathComponentType::OPERATOR_EXPRESSION, 0},
     {LogicalPlanVerificationPathComponentType::OPERATOR_CHILD,
      0}}}.IsValid()));

  LogicalPlanVerificationIssue unsupported_extension;
  unsupported_extension.code =
    LogicalPlanVerificationIssueCode::UNSUPPORTED_EXTENSION;
  unsupported_extension.construct =
    LogicalPlanVerificationConstructIdentity::Extension("synthetic_extension");
  ASSERT_FALSE(unsupported_extension.IsValid());
  unsupported_extension.path = full_plan_path;
  ASSERT_TRUE(unsupported_extension.IsValid());

  LogicalPlanVerificationIssue invalid_type_mismatch;
  invalid_type_mismatch.code = LogicalPlanVerificationIssueCode::TYPE_MISMATCH;
  invalid_type_mismatch.path = full_plan_path;
  invalid_type_mismatch.construct =
    LogicalPlanVerificationConstructIdentity::Expression(
      ExpressionClass::BOUND_COLUMN_REF);
  ASSERT_FALSE(invalid_type_mismatch.IsValid());
  invalid_type_mismatch.construct =
    LogicalPlanVerificationConstructIdentity::BindingTypeMismatch(
      LogicalType::INTEGER, LogicalType::VARCHAR);
  ASSERT_TRUE(invalid_type_mismatch.IsValid());
  invalid_type_mismatch.code =
    static_cast<LogicalPlanVerificationIssueCode>(255);
  ASSERT_FALSE(invalid_type_mismatch.IsValid());
  invalid_type_mismatch.code = LogicalPlanVerificationIssueCode::TYPE_MISMATCH;
  invalid_type_mismatch.phase = static_cast<LogicalPlanVerificationPhase>(255);
  ASSERT_FALSE(invalid_type_mismatch.IsValid());
  invalid_type_mismatch.phase = LogicalPlanVerificationPhase::VERIFY;

  auto incomplete_mismatch =
    LogicalPlanVerificationConstructIdentity::BindingTypeMismatch(
      LogicalType::ANY, LogicalType::INTEGER);
  ASSERT_FALSE(incomplete_mismatch.IsValid());
  auto incomplete_actual_mismatch =
    LogicalPlanVerificationConstructIdentity::BindingTypeMismatch(
      LogicalType::INTEGER, LogicalType::ANY);
  ASSERT_FALSE(incomplete_actual_mismatch.IsValid());
  for (const auto& type :
       {LogicalType(LogicalType::ANY), LogicalType::TEMPLATE("T"),
        LogicalType::LIST(LogicalType::ANY)}) {
    LogicalPlanVerificationConstructIdentity identity;
    identity.type = LogicalPlanVerificationConstructType::LOGICAL_TYPE;
    identity.logical_type = type;
    ASSERT_FALSE(identity.IsValid());
  }
  LogicalPlanVerificationFunctionIdentity incomplete_argument_function;
  incomplete_argument_function.name = "incomplete_argument";
  incomplete_argument_function.arguments = {LogicalType::TEMPLATE("T")};
  incomplete_argument_function.return_type = LogicalType::INTEGER;
  ASSERT_FALSE(incomplete_argument_function.IsValid());
  LogicalPlanVerificationFunctionIdentity incomplete_return_function;
  incomplete_return_function.name = "incomplete_return";
  incomplete_return_function.arguments = {LogicalType::INTEGER};
  incomplete_return_function.return_type = LogicalType::ANY;
  ASSERT_FALSE(incomplete_return_function.IsValid());

  ASSERT_FALSE(
    LogicalPlanVerificationResult<LogicalPlanVerificationSuccess>::Failure({})
      .IsValid());
  ASSERT_TRUE(
    LogicalPlanVerificationResult<LogicalPlanVerificationSuccess>::Failure(
      {invalid_type_mismatch})
      .IsValid());

  LogicalPlanVerificationIssue filter_issue;
  filter_issue.path = full_plan_path;
  filter_issue.construct =
    LogicalPlanVerificationConstructIdentity::LogicalOperator(
      LogicalOperatorType::LOGICAL_FILTER);
  filter_issue.facts = {{"z_fact", Value::INTEGER(2)},
                        {"a_fact", Value::INTEGER(1)}};
  filter_issue.message = "filter message";
  LogicalPlanVerificationIssue projection_issue;
  projection_issue.path = full_plan_path;
  projection_issue.construct =
    LogicalPlanVerificationConstructIdentity::LogicalOperator(
      LogicalOperatorType::LOGICAL_PROJECTION);
  projection_issue.facts = {{"a_fact", Value::INTEGER(2)}};
  projection_issue.message = "projection message";
  auto other_filter_issue = filter_issue;
  other_filter_issue.facts = {{"a_fact", Value::INTEGER(1)},
                              {"z_fact", Value::INTEGER(3)}};
  other_filter_issue.message = "other filter message";
  auto duplicate_filter_issue = filter_issue;
  duplicate_filter_issue.message = "different filter message";
  auto null_fact_issue = projection_issue;
  null_fact_issue.facts = {{"nullable_fact", Value(LogicalType::INTEGER)}};
  null_fact_issue.message = "null fact message";
  auto duplicate_null_fact_issue = null_fact_issue;
  duplicate_null_fact_issue.message = "different null fact message";
  auto pointer_fact_issue = projection_issue;
  pointer_fact_issue.facts = {{"pointer_fact", Value::POINTER(42)}};
  ASSERT_FALSE(
    LogicalPlanVerificationResult<LogicalPlanVerificationSuccess>::Failure(
      {pointer_fact_issue})
      .IsValid());
  auto stable_scalar_fact_issue = projection_issue;
  stable_scalar_fact_issue.facts = {
    {"bit_fact", Value::BIT("101")},
    {"date_fact", Value::DATE(Date::FromDate(2026, 8, 28))},
    {"decimal_fact", Value::DECIMAL(int64_t(12345), 7, 2)},
    {"integer_fact", Value::INTEGER(42)},
    {"null_fact", Value(LogicalType::VARCHAR)},
    {"sqlnull_fact", Value(LogicalType::SQLNULL)},
    {"string_fact", Value("stable")}};
  ASSERT_TRUE(
    LogicalPlanVerificationResult<LogicalPlanVerificationSuccess>::Failure(
      {stable_scalar_fact_issue})
      .IsValid());

  auto RequireInvalidFact = [&](const std::string& name, Value value) {
    auto invalid_fact_issue = projection_issue;
    invalid_fact_issue.facts = {{name, std::move(value)}};
    auto result =
      LogicalPlanVerificationResult<LogicalPlanVerificationSuccess>::Failure(
        {projection_issue, invalid_fact_issue});
    ASSERT_FALSE(result.IsValid());
    ASSERT_TRUE(result.GetIssues().size() == 2);
  };
  RequireInvalidFact("nested_fact",
                     Value::LIST(LogicalType::INTEGER, {Value::INTEGER(1)}));
  RequireInvalidFact("any_fact", Value(LogicalType::ANY));
  RequireInvalidFact("template_fact", Value(LogicalType::TEMPLATE("T")));
  RequireInvalidFact("type_fact", Value::TYPE(LogicalType::INTEGER));
  RequireInvalidFact("validity_fact",
                     Value(LogicalType(LogicalTypeId::VALIDITY)));
  RequireInvalidFact("lambda_fact", Value(LogicalType::LAMBDA));

  auto invalid_enum_issue = projection_issue;
  invalid_enum_issue.code = static_cast<LogicalPlanVerificationIssueCode>(255);
  auto invalid_enum_result =
    LogicalPlanVerificationResult<LogicalPlanVerificationSuccess>::Failure(
      {projection_issue, invalid_enum_issue});
  ASSERT_FALSE(invalid_enum_result.IsValid());
  ASSERT_TRUE(invalid_enum_result.GetIssues().size() == 2);

  auto invalid_path_issue = projection_issue;
  invalid_path_issue.path = LogicalPlanVerificationPath{
    LogicalPlanVerificationPathRoot::LOGICAL_PLAN,
    {{static_cast<LogicalPlanVerificationPathComponentType>(255), 0}}};
  auto invalid_path_result =
    LogicalPlanVerificationResult<LogicalPlanVerificationSuccess>::Failure(
      {projection_issue, invalid_path_issue});
  ASSERT_FALSE(invalid_path_result.IsValid());
  ASSERT_TRUE(invalid_path_result.GetIssues().size() == 2);

  auto invalid_construct_issue = projection_issue;
  invalid_construct_issue.construct =
    LogicalPlanVerificationConstructIdentity::Extension("");
  auto invalid_construct_result =
    LogicalPlanVerificationResult<LogicalPlanVerificationSuccess>::Failure(
      {projection_issue, invalid_construct_issue});
  ASSERT_FALSE(invalid_construct_result.IsValid());
  ASSERT_TRUE(invalid_construct_result.GetIssues().size() == 2);

  auto invalid_fact_result =
    LogicalPlanVerificationResult<LogicalPlanVerificationSuccess>::Failure(
      {projection_issue, pointer_fact_issue});
  ASSERT_FALSE(invalid_fact_result.IsValid());
  ASSERT_TRUE(invalid_fact_result.GetIssues().size() == 2);

  auto forward =
    LogicalPlanVerificationResult<LogicalPlanVerificationSuccess>::Failure(
      {filter_issue, null_fact_issue, projection_issue, other_filter_issue,
       duplicate_filter_issue, duplicate_null_fact_issue});
  auto reverse =
    LogicalPlanVerificationResult<LogicalPlanVerificationSuccess>::Failure(
      {duplicate_null_fact_issue, other_filter_issue, projection_issue,
       filter_issue});
  ASSERT_TRUE(forward.IsValid());
  ASSERT_TRUE(reverse.IsValid());
  ASSERT_TRUE(forward.GetIssues() == reverse.GetIssues());
  ASSERT_TRUE(forward.GetIssues().size() == 4);
  for (auto& issue : forward.GetIssues()) {
    ASSERT_TRUE(std::is_sorted(issue.facts.begin(), issue.facts.end(),
                               [](const std::pair<std::string, Value>& left,
                                  const std::pair<std::string, Value>& right) {
                                 return left.first < right.first;
                               }));
  }
}

}  // namespace
}  // namespace duckdb
