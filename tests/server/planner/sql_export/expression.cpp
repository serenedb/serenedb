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

#include "tests/server/planner/sql_export/expression.hpp"

#include <absl/strings/str_cat.h>
#include <absl/strings/str_format.h>
#include <gtest/gtest.h>

#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/serializer/binary_deserializer.hpp"
#include "iresearch/utils/serializer/binary_serializer.hpp"
#include "iresearch/utils/serializer/memory_stream.hpp"
#include "server/optimizer/optimizer.hpp"
#include "server/parser/parser.hpp"
#include "server/planner/expression/columnref.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/expression/iterator.hpp"
#include "server/planner/operator/operator.hpp"
#include "server/planner/planner.hpp"
#include "server/session/connection.hpp"
#include "tests/server/check_result.hpp"

namespace duckdb::expression_test {

using irs::utils::downCast;

std::unique_ptr<LogicalOperator> OptimizeExportQuery(Connection& connection,
                                                     const std::string& query) {
  Parser parser(*connection.context);
  parser.ParseQuery(query);
  EXPECT_EQ(parser.statements.size(), 1);
  Planner planner(*connection.context);
  planner.CreatePlan(std::move(parser.statements[0]));
  Optimizer optimizer(*planner.binder, *connection.context);
  return optimizer.Optimize(std::move(planner.plan));
}

std::unique_ptr<LogicalOperator> BindExportQuery(Connection& connection,
                                                 const std::string& query) {
  Parser parser(*connection.context);
  parser.ParseQuery(query);
  EXPECT_EQ(parser.statements.size(), 1);
  Planner planner(*connection.context);
  planner.CreatePlan(std::move(parser.statements[0]));
  return std::move(planner.plan);
}

optional_ptr<const Expression> FindExpression(
  const Expression& expression,
  const std::function<bool(const Expression&)>& matches) {
  if (matches(expression)) {
    return expression;
  }
  optional_ptr<const Expression> result;
  ExpressionIterator::EnumerateChildren(
    expression, [&](const Expression& child) {
      if (!result) {
        result = FindExpression(child, matches);
      }
    });
  return result;
}

optional_ptr<const Expression> FindExpression(
  const LogicalOperator& op,
  const std::function<bool(const Expression&)>& matches) {
  for (auto& expression : op.expressions) {
    auto result = FindExpression(*expression, matches);
    if (result) {
      return result;
    }
  }
  for (auto& child : op.children) {
    auto result = FindExpression(*child, matches);
    if (result) {
      return result;
    }
  }
  return nullptr;
}

BoundExpressionSQLExportContext ResolveBinding(ColumnBinding target,
                                               std::vector<Identifier> names,
                                               LogicalType type) {
  BoundExpressionSQLExportContext context;
  context.resolve_binding = [target, names = std::move(names),
                             type =
                               std::move(type)](const ColumnBinding& binding)
    -> std::optional<ResolvedSQLColumnReference> {
    if (binding != target) {
      return {};
    }
    return ResolvedSQLColumnReference{names, type};
  };
  return context;
}

void RequireRoundTrip(Connection& connection, const Expression& expression,
                      const BoundExpressionSQLExportContext& context,
                      const std::string& from_clause,
                      const std::string& oracle_expression) {
  auto exported = BoundExpressionSQLExporter::Export(expression, context);
  ASSERT_TRUE(exported.IsValid());
  std::string issue_description;
  if (exported.HasError()) {
    for (auto& issue : exported.GetIssues()) {
      issue_description += absl::StrFormat(
        "code=%d message=%s; ", static_cast<idx_t>(issue.code), issue.message);
    }
  }
  SCOPED_TRACE(issue_description);
  ASSERT_TRUE(exported.IsSuccess());
  auto exported_sql = "SELECT " + exported.GetValue()->ToString() + from_clause;
  auto exported_result = connection.Query(exported_sql);
  auto export_error =
    exported_result->HasError() ? exported_result->GetError() : std::string();
  SCOPED_TRACE(::testing::Message{} << "exported SQL=" << exported_sql);
  SCOPED_TRACE(::testing::Message{} << "export error=" << export_error);
  ASSERT_FALSE(exported_result->HasError());
  auto oracle_result =
    connection.Query("SELECT " + oracle_expression + from_clause);
  ASSERT_FALSE(oracle_result->HasError());
  SCOPED_TRACE(::testing::Message{} << "exported SQL=" << exported_sql);

  test::CheckRows(*exported_result, *oracle_result);
}

void RequireIssue(const ExportResult& result,
                  LogicalPlanVerificationIssueCode code,
                  const LogicalPlanVerificationPath& path) {
  ASSERT_TRUE(result.IsValid());
  ASSERT_TRUE(result.HasError());
  ASSERT_FALSE(result.IsSuccess());
  ASSERT_TRUE(result.GetIssues().size() == 1);
  SCOPED_TRACE(result.GetIssues()[0].message);
  ASSERT_TRUE(result.GetIssues()[0].code == code);
  ASSERT_TRUE(result.GetIssues()[0].phase ==
              LogicalPlanVerificationPhase::EXPRESSION_EXPORT);
  ASSERT_TRUE(result.GetIssues()[0].path ==
              std::optional<LogicalPlanVerificationPath>(path));
}

std::unique_ptr<Expression> Constant(Value value) {
  return std::make_unique<BoundConstantExpression>(std::move(value));
}

std::unique_ptr<Expression> BinaryRoundTrip(ClientContext& context,
                                            const Expression& expression) {
  MemoryStream stream(Allocator::Get(context));
  BinarySerializer::Serialize(expression, stream);
  stream.Rewind();
  BinaryDeserializer deserializer{stream};
  deserializer.Set<ClientContext&>(context);
  return deserializer.Deserialize<Expression>();
}

void CollectSQLBindings(const Expression& expression,
                        std::vector<SQLBindingEntry>& entries) {
  if (expression.GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF) {
    auto& column = downCast<BoundColumnRefExpression>(expression);
    for (auto& entry : entries) {
      if (entry.binding == column.Binding()) {
        ASSERT_TRUE(entry.type == column.GetReturnType());
        return;
      }
    }
    entries.push_back(
      SQLBindingEntry{column.Binding(), column.GetReturnType(),
                      Identifier("exported_" + absl::StrCat(entries.size()))});
    return;
  }
  ExpressionIterator::EnumerateChildren(
    expression,
    [&](const Expression& child) { CollectSQLBindings(child, entries); });
}

}  // namespace duckdb::expression_test
