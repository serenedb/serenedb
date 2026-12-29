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

#pragma once

#include <gtest/gtest.h>

#include <cmath>
#include <cstring>
#include <functional>
#include <memory>
#include <string>
#include <vector>

#include "server/planner/sql_export/expression_exporter.hpp"
#include "server/planner/sql_export/helpers.hpp"
#include "server/session/connection.hpp"

namespace duckdb::expression_test {

using ExportResult =
  LogicalPlanVerificationResult<std::unique_ptr<ParsedExpression>>;

std::unique_ptr<LogicalOperator> OptimizeExportQuery(Connection& connection,
                                                     const std::string& query);

std::unique_ptr<LogicalOperator> BindExportQuery(Connection& connection,
                                                 const std::string& query);

optional_ptr<const Expression> FindExpression(
  const Expression& expression,
  const std::function<bool(const Expression&)>& matches);

optional_ptr<const Expression> FindExpression(
  const LogicalOperator& op,
  const std::function<bool(const Expression&)>& matches);

BoundExpressionSQLExportContext ResolveBinding(ColumnBinding target,
                                               std::vector<Identifier> names,
                                               LogicalType type);

void RequireRoundTrip(Connection& connection, const Expression& expression,
                      const BoundExpressionSQLExportContext& context,
                      const std::string& from_clause,
                      const std::string& oracle_expression);

void RequireIssue(const ExportResult& result,
                  LogicalPlanVerificationIssueCode code,
                  const LogicalPlanVerificationPath& path);

std::unique_ptr<Expression> Constant(Value value);

std::unique_ptr<Expression> BinaryRoundTrip(ClientContext& context,
                                            const Expression& expression);

struct SQLBindingEntry {
  ColumnBinding binding;
  LogicalType type;
  Identifier name;
};

void CollectSQLBindings(const Expression& expression,
                        std::vector<SQLBindingEntry>& entries);

}  // namespace duckdb::expression_test
