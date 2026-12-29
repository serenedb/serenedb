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

#include <cstdint>
#include <functional>
#include <memory>
#include <stdexcept>
#include <string>
#include <type_traits>
#include <utility>
#include <vector>

#include "iresearch/utils/error/exception.hpp"
#include "server/execution/plan/generator.hpp"
#include "server/planner/operator/expression_get.hpp"
#include "server/planner/operator/extension_operator.hpp"
#include "server/planner/operator/projection.hpp"
#include "server/planner/sql_export/helpers.hpp"
#include "server/planner/sql_export/plan_exporter.hpp"
#include "server/planner/sql_export/plan_exporter_internal.hpp"
#include "server/session/connection.hpp"
#include "tests/server/planner/sql_export/query.hpp"

namespace duckdb::plan_test {

using PlanExportResult =
  LogicalPlanVerificationResult<LogicalPlanSQLExportRelation>;

static_assert(!std::is_copy_constructible<LogicalPlanSQLExportRelation>::value,
              "Logical plan SQL export relations must remain move-only");

std::unique_ptr<LogicalOperator> OptimizeLogicalPlanExportQuery(
  Connection& connection, const std::string& query);

optional_ptr<LogicalOperator> FindLogicalPlanExportOperator(
  LogicalOperator& op, LogicalOperatorType type);

void RequireLogicalPlanExportIssue(const PlanExportResult& result,
                                   LogicalPlanVerificationIssueCode code,
                                   LogicalPlanVerificationPhase phase,
                                   const LogicalPlanVerificationPath& path);

void RequirePlanExportIssue(const PlanExportResult& result,
                            LogicalPlanVerificationIssueCode code,
                            const LogicalPlanVerificationPath& path = {});

std::unique_ptr<Expression> PlanIntegerConstant(int32_t value);

std::unique_ptr<LogicalExpressionGet> IntegerValues(
  TableIndex table_index,
  std::initializer_list<std::initializer_list<int32_t>> input_rows);

std::unique_ptr<LogicalProjection> PlanProjection(
  TableIndex table_index, std::unique_ptr<LogicalOperator> child,
  std::vector<std::unique_ptr<Expression>> expressions);

class SQLExportExtensionOperator : public LogicalExtensionOperator {
 public:
  SQLExportExtensionOperator(
    std::string name_p, std::vector<ColumnBinding> bindings_p,
    std::vector<LogicalType> types_p,
    std::vector<TableIndex> table_indexes_p = {},
    std::vector<std::unique_ptr<Expression>> expressions_p = {})
    : LogicalExtensionOperator(std::move(expressions_p)),
      name(std::move(name_p)),
      bindings(std::move(bindings_p)),
      resolved_types(std::move(types_p)),
      table_indexes(std::move(table_indexes_p)) {}

  std::function<PlanExportResult(SQLExportExtensionOperator&,
                                 LogicalPlanSQLExportContext&,
                                 const LogicalPlanVerificationPath&)>
    export_sql;

  PlanExportResult ToSQL(LogicalPlanSQLExportContext& context,
                         const LogicalPlanVerificationPath& path) final {
    if (!export_sql) {
      return LogicalExtensionOperator::ToSQL(context, path);
    }
    return export_sql(*this, context, path);
  }

  PlanExportResult ExportQuery(std::unique_ptr<QueryNode> query,
                               const LogicalPlanVerificationPath& path) {
    auto fields = LogicalPlanSQLExportHelpers::CreateFields(*this, path);
    if (fields.HasError()) {
      return PlanExportResult::Failure(fields.GetIssues());
    }
    return PlanExportResult::Success(
      {std::move(query), std::move(fields.GetValue())});
  }

  std::vector<ColumnBinding> GetColumnBindings() final { return bindings; }

  std::vector<TableIndex> GetTableIndex() const final { return table_indexes; }

  std::string GetExtensionName() const final { return name; }
  optional_ptr<const std::string> GetTypeBindingVerificationIdentifier()
    const noexcept final {
    return name;
  }

  PhysicalOperator& CreatePlan(ClientContext&,
                               PhysicalPlanGenerator&) override {
    throw NotImplementedException(
      "Synthetic SQL export operator cannot create a physical plan");
  }

 protected:
  void ResolveTypes() final { types = resolved_types; }

 private:
  std::string name;

  std::vector<ColumnBinding> bindings;
  std::vector<LogicalType> resolved_types;
  std::vector<TableIndex> table_indexes;
};

std::vector<std::string> SQLExportRows(QueryResult& result, bool ordered);

}  // namespace duckdb::plan_test
