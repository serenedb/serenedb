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

#include <cmath>
#include <cstring>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "iresearch/types/type_visitor.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/parser/expression/cast.hpp"
#include "server/planner/expression/cast.hpp"
#include "server/planner/expression/columnref.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/sql_export/expression_exporter.hpp"
#include "server/planner/sql_export/helpers.hpp"
#include "server/session/connection.hpp"
#include "tests/server/engine_context.hpp"
#include "tests/server/planner/sql_export/expression.hpp"

namespace duckdb::expression_test {

using irs::utils::downCast;

static const Value& GetIssueFact(const LogicalPlanVerificationIssue& issue,
                                 const std::string& name) {
  for (auto& fact : issue.facts) {
    if (fact.first == name) {
      return fact.second;
    }
  }
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                  ERR_MSG("Missing logical plan SQL export issue fact"));
}

TEST(SqlExportExpressionLiteralsTest,
     BoundConstantSQLExportDiscardsDisplayMetadata) {
  BoundExpressionSQLExportContext context;
  BoundConstantExpression metadata_expression(Value::INTEGER(1));
  metadata_expression.SetAlias(Identifier("display_only"));
  metadata_expression.SetQueryLocation(optional_idx(17));
  auto metadata_result =
    BoundExpressionSQLExporter::Export(metadata_expression, context);
  ASSERT_TRUE(metadata_result.IsSuccess());
  ASSERT_FALSE(metadata_result.GetValue()->HasAlias());
  ASSERT_FALSE(metadata_result.GetValue()->HasQueryLocation());
  ASSERT_FALSE(
    downCast<CastExpression>(*metadata_result.GetValue()).Child().HasAlias());
  ASSERT_FALSE(downCast<CastExpression>(*metadata_result.GetValue())
                 .Child()
                 .HasQueryLocation());
}

TEST(SqlExportExpressionLiteralsTest, TypeAdmissionFollowsDuckDBValueTypes) {
  auto types = LogicalType::AllTypes();
  for (idx_t value = 0; value <= NumericLimits<uint8_t>::Maximum(); value++) {
    auto id = static_cast<LogicalTypeId>(value);
    bool admitted = id == LogicalTypeId::SQLNULL || id == LogicalTypeId::TYPE;
    for (auto& type : types) {
      admitted |= type.id() == id;
    }
    ASSERT_TRUE(SQLExportHelpers::IsSQLExportType(id) == admitted);
  }
  types.push_back(LogicalType::SQLNULL);
  types.push_back(LogicalType::TYPE());
  types.push_back(LogicalType::POINTER);
  types.push_back(LogicalType::ANY);
  types.push_back(LogicalType::INVALID);
  auto binding = ColumnBinding(TableIndex(0), ProjectionIndex(0));
  LogicalPlanVerificationPath path;
  path.root = LogicalPlanVerificationPathRoot::STANDALONE_EXPRESSION;
  for (auto& type : types) {
    const bool admitted =
      SQLExportHelpers::IsSQLExportType(type.id()) && type.IsComplete();
    for (auto& candidate :
         std::vector<LogicalType>{type, LogicalType::LIST(type)}) {
      ASSERT_TRUE(SQLExportHelpers::IsSQLRepresentableType(candidate) ==
                  admitted);
      ASSERT_TRUE(SQLExportHelpers::IsSQLValueType(candidate) == admitted);
      BoundColumnRefExpression expression(candidate, binding);
      auto context = ResolveBinding(binding, {Identifier("value")}, candidate);
      auto result = BoundExpressionSQLExporter::Export(expression, context);
      if (admitted) {
        ASSERT_TRUE(result.IsValid());
        ASSERT_TRUE(result.IsSuccess());
        ASSERT_TRUE(result.GetValue());
      } else {
        RequireIssue(
          result, LogicalPlanVerificationIssueCode::INTERNAL_INVARIANT, path);
      }
    }
  }
  auto tuple =
    LogicalType::TUPLE(std::vector<LogicalType>{LogicalType::INTEGER});
  ASSERT_TRUE(SQLExportHelpers::IsSQLRepresentableType(tuple));
  ASSERT_FALSE(SQLExportHelpers::IsSQLRepresentableType(
    LogicalType::TUPLE(std::vector<LogicalType>{})));
  ASSERT_TRUE(SQLExportHelpers::IsSQLValueType(tuple));
  ASSERT_TRUE(SQLExportHelpers::IsSQLValueType(LogicalType::LIST(tuple)));
  ASSERT_FALSE(SQLExportHelpers::IsSQLValueType(
    LogicalType::TUPLE(std::vector<LogicalType>{LogicalType::POINTER})));
}

TEST(SqlExportExpressionLiteralsTest,
     DistinguishesInheritedAndUnrepresentedCollations) {
  const auto collated = LogicalType::VARCHAR_COLLATION("nocase");
  const ColumnBinding binding(TableIndex(1), ProjectionIndex(0));
  LogicalPlanVerificationPath path;
  path.root = LogicalPlanVerificationPathRoot::STANDALONE_EXPRESSION;
  for (const auto& type :
       {collated, LogicalType::LIST(collated), LogicalType::ARRAY(collated, 2),
        LogicalType::LIST(LogicalType::LIST(collated)),
        LogicalType::STRUCT({{Identifier("s"), collated}}),
        LogicalType::MAP(LogicalType::INTEGER, collated)}) {
    SCOPED_TRACE(type.ToString());
    auto plain = TypeVisitor::VisitReplace(type, [](const LogicalType& child) {
      return child.id() == LogicalTypeId::VARCHAR ? LogicalType::VARCHAR
                                                  : child;
    });
    ASSERT_TRUE(type == plain);
    ASSERT_FALSE(type.EqualsIncludingCollation(plain));
    ASSERT_FALSE(plain.EqualsIncludingCollation(type));
    ASSERT_TRUE(type.EqualsIncludingCollation(type));
    BoundColumnRefExpression column(type, binding);
    auto matching = ResolveBinding(binding, {Identifier("v")}, type);
    auto exported = BoundExpressionSQLExporter::Export(column, matching);
    ASSERT_TRUE(exported.IsSuccess());
    ASSERT_TRUE(exported.GetValue()->GetExpressionClass() ==
                ExpressionClass::COLUMN_REF);
    auto changed = ResolveBinding(binding, {Identifier("v")}, plain);
    auto replacement = BoundExpressionSQLExporter::Export(column, changed);
    if (type.id() == LogicalTypeId::VARCHAR) {
      ASSERT_TRUE(replacement.IsSuccess());
      ASSERT_TRUE(replacement.GetValue()->GetExpressionClass() ==
                  ExpressionClass::COLLATE);
    } else {
      RequireIssue(replacement,
                   LogicalPlanVerificationIssueCode::UNSUPPORTED_EXPORT_FEATURE,
                   path);
      ASSERT_TRUE(replacement.GetIssues()[0].construct ==
                  LogicalPlanVerificationConstructIdentity::ExportFeature(
                    "nested_result_collation"));
      auto& replacement_issue = replacement.GetIssues()[0];
      ASSERT_TRUE(GetIssueFact(replacement_issue, "logical_type") ==
                  Value(type.ToString()));
      ASSERT_TRUE(GetIssueFact(replacement_issue, "input_logical_type") ==
                  Value(plain.ToString()));
      ASSERT_TRUE(GetIssueFact(replacement_issue, "varchar_collations") ==
                  Value(SQLExportHelpers::TypeCollationSignature(type)));
      ASSERT_TRUE(GetIssueFact(replacement_issue, "input_varchar_collations") ==
                  Value(SQLExportHelpers::TypeCollationSignature(plain)));
    }
    BoundColumnRefExpression reset(plain, binding);
    auto reset_result = BoundExpressionSQLExporter::Export(reset, matching);
    RequireIssue(reset_result,
                 LogicalPlanVerificationIssueCode::UNSUPPORTED_EXPORT_FEATURE,
                 path);
    ASSERT_TRUE(reset_result.GetIssues()[0].construct ==
                LogicalPlanVerificationConstructIdentity::ExportFeature(
                  type.id() == LogicalTypeId::VARCHAR
                    ? "column_collation_reset"
                    : "nested_result_collation"));
    if (type.id() != LogicalTypeId::VARCHAR) {
      auto& reset_issue = reset_result.GetIssues()[0];
      ASSERT_TRUE(GetIssueFact(reset_issue, "logical_type") ==
                  Value(plain.ToString()));
      ASSERT_TRUE(GetIssueFact(reset_issue, "input_logical_type") ==
                  Value(type.ToString()));
      ASSERT_TRUE(GetIssueFact(reset_issue, "varchar_collations") ==
                  Value(SQLExportHelpers::TypeCollationSignature(plain)));
      ASSERT_TRUE(GetIssueFact(reset_issue, "input_varchar_collations") ==
                  Value(SQLExportHelpers::TypeCollationSignature(type)));
    }
  }
}

TEST(SqlExportExpressionLiteralsTest,
     NestedSQLCastReconstructionDistinguishesCollationAndErrorSemantics) {
  Connection connection;
  sdb::test::BeginStatement(*connection.context);
  BoundExpressionSQLExportContext context;

  LogicalPlanVerificationPath path;
  path.root = LogicalPlanVerificationPathRoot::STANDALONE_EXPRESSION;
  const auto target =
    LogicalType::LIST(LogicalType::VARCHAR_COLLATION("nocase"));
  GetCastFunctionInput input(*connection.context);
  for (bool same_type : {false, true}) {
    for (bool try_cast : {false, true}) {
      SCOPED_TRACE(same_type);
      SCOPED_TRACE(try_cast);
      const auto source = same_type ? LogicalType::LIST(LogicalType::VARCHAR)
                                    : LogicalType::LIST(LogicalType::INTEGER);
      auto cast_info =
        CastFunctionSet::Get().GetCastFunction(source, target, input);
      auto expression = BoundCastExpression::Create(
        std::make_unique<BoundConstantExpression>(Value(source)), target,
        std::move(cast_info), try_cast);
      std::vector<std::unique_ptr<Expression>> variants;
      variants.push_back(expression->Copy());
      variants.push_back(BinaryRoundTrip(*connection.context, *expression));
      variants.push_back(std::move(expression));
      for (auto& variant : variants) {
        auto exported = BoundExpressionSQLExporter::Export(*variant, context);
        if (same_type || try_cast) {
          RequireIssue(
            exported,
            LogicalPlanVerificationIssueCode::UNSUPPORTED_EXPORT_FEATURE, path);
          ASSERT_TRUE(exported.GetIssues()[0].construct ==
                      LogicalPlanVerificationConstructIdentity::ExportFeature(
                        "nested_result_collation"));
        } else {
          ASSERT_TRUE(exported.IsSuccess());
          auto rebound =
            connection.Query("SELECT " + exported.GetValue()->ToString());
          rebound->ThrowIfError();
          ASSERT_TRUE(rebound->GetTypes()[0].EqualsIncludingCollation(target));
          ASSERT_TRUE(rebound->Collection().GetValue(0, 0).IsNull());
        }
      }
    }
  }
  connection.Rollback();
}

}  // namespace duckdb::expression_test
