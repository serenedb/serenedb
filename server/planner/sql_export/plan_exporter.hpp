//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/planner/logical_plan_sql_exporter.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/types/identifier.hpp"
#include <optional>
#include "server/parser/parsed_expression.hpp"
#include "server/parser/query_node.hpp"
#include "server/parser/tableref.hpp"
#include "server/planner/column_binding.hpp"
#include "server/planner/sql_export/expression_exporter.hpp"
#include "server/planner/plan_verification_result.hpp"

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
	//! A zero-column relation has a SQL placeholder column that is absent from fields.
	std::vector<LogicalPlanSQLExportField> fields;
};

using LogicalPlanSQLExportResult = LogicalPlanVerificationResult<LogicalPlanSQLExportRelation>;

struct LogicalPlanSQLExportOptions {
	std::optional<std::vector<Identifier>> output_names;
};

class LogicalPlanSQLExporter {
public:
	//! Export a verified plan to an owned query with positional binding/type fields.
	DUCKDB_API static LogicalPlanVerificationResult<LogicalPlanSQLExportRelation>
	Export(ClientContext &context, LogicalOperator &root, const LogicalPlanSQLExportOptions &options = {});
};

} // namespace duckdb
