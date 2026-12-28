////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <optional>

#include "iresearch/common/identifier.hpp"
#include "iresearch/parser/parsed_expression.hpp"
#include "iresearch/parser/query_node.hpp"
#include "iresearch/parser/tableref.hpp"
#include "iresearch/planner/bound_expression_sql_exporter.hpp"
#include "iresearch/planner/column_binding.hpp"
#include "iresearch/planner/logical_plan_verification_result.hpp"

namespace duckdb {

class ClientContext;
class LogicalOperator;
struct LogicalExtensionOperator;

struct LogicalPlanSQLExportField {
  ColumnBinding source_binding;
  //! Type represented by the exported SQL expression.
  LogicalType type;
  //! Optimizer-selected type accepted from the bound plan, when different.
  std::optional<LogicalType> optimizer_type;
};

struct LogicalPlanSQLExportRelation {
  std::unique_ptr<QueryNode> query;
  //! A zero-column relation has a SQL placeholder column that is absent from
  //! fields.
  std::vector<LogicalPlanSQLExportField> fields;
};

using LogicalPlanSQLExportResult =
  LogicalPlanVerificationResult<LogicalPlanSQLExportRelation>;

struct LogicalPlanSQLExportOptions {
  std::optional<std::vector<Identifier>> output_names;
};

class LogicalPlanSQLExporter {
 public:
  //! Export a verified plan to an owned query with positional binding/type
  //! fields.
  static LogicalPlanVerificationResult<LogicalPlanSQLExportRelation> Export(
    ClientContext& context, LogicalOperator& root,
    const LogicalPlanSQLExportOptions& options = {});
};

}  // namespace duckdb
