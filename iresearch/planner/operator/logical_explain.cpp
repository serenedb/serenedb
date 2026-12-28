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

#include "iresearch/planner/operator/logical_explain.hpp"

#include <absl/strings/str_cat.h>

#include "catalog/lookup.hpp"
#include "catalog/print.hpp"
#include "iresearch/common/types/column/column_data_collection.hpp"
#include "iresearch/common/types/data_chunk.hpp"
#include "iresearch/planner/logical_plan_sql_exporter.hpp"
#include "iresearch/planner/operator/logical_column_data_get.hpp"

namespace duckdb {

LogicalExplain::LogicalExplain(std::unique_ptr<LogicalOperator> plan,
                               ExplainType explain_type,
                               const ProfilerPrintFormat& format,
                               ExplainFormatShape output_shape)
  : LogicalOperator(LogicalOperatorType::LOGICAL_EXPLAIN),
    explain_type(explain_type),
    output_shape(output_shape),
    format(format) {
  children.push_back(std::move(plan));
}

std::unique_ptr<LogicalOperator> LogicalExplain::CreateSQLResult(
  ClientContext& context, TableIndex table_index) {
  D_ASSERT(explain_type == ExplainType::EXPLAIN_SQL);
  D_ASSERT(children.size() == 1);
  LogicalPlanSQLExportOptions options;
  options.output_names = sql_output_names;
  auto exported =
    LogicalPlanSQLExporter::Export(context, *children[0], options);
  if (exported.HasError()) {
    auto& issue = exported.GetIssues()[0];
    auto message =
      absl::StrCat("EXPLAIN (SQL) cannot render this query: ", issue.message);
    if (issue.construct &&
        issue.construct->type ==
          LogicalPlanVerificationConstructType::SOURCE_FUNCTION) {
      auto& construct = *issue.construct;
      if (construct.function) {
        auto& function = *construct.function;
        if (function.name != "logical_source") {
          message =
            absl::StrCat("EXPLAIN (SQL) cannot render table function \"",
                         function.name, "\".");
        }
      }
    }
    for (auto& entry : exported.GetIssues()) {
      switch (entry.code) {
        case LogicalPlanVerificationIssueCode::UNSUPPORTED_OPERATOR:
        case LogicalPlanVerificationIssueCode::UNSUPPORTED_EXPRESSION:
        case LogicalPlanVerificationIssueCode::UNSUPPORTED_FUNCTION:
        case LogicalPlanVerificationIssueCode::UNSUPPORTED_SOURCE:
        case LogicalPlanVerificationIssueCode::UNSUPPORTED_EXTENSION:
        case LogicalPlanVerificationIssueCode::UNSUPPORTED_EXPORT_FEATURE:
          break;
        default:
          throw InternalException(absl::StrCat(
            "EXPLAIN (SQL) cannot render this query: ", entry.message));
      }
    }
    if (!allow_unsupported_sql) {
      throw NotImplementedException({{"sql_export_unsupported", "true"}},
                                    message);
    }
  }
  const bool keyed = output_shape != ExplainFormatShape::SERVER;
  std::vector<LogicalType> result_types(keyed ? 2 : 1, LogicalType::VARCHAR);
  auto collection = std::make_unique<ColumnDataCollection>(
    context, result_types, ColumnDataAllocatorType::IN_MEMORY_ALLOCATOR);
  if (exported.IsSuccess()) {
    DataChunk chunk;
    chunk.Initialize(Allocator::Get(context), result_types);
    if (keyed) {
      chunk.data[0].Append(Value("sql"));
    }
    const auto names = sdb::catalog::SessionLookup(context);
    const sdb::catalog::Printer printer{names, names.Scope().place};
    chunk.data.back().Append(Value(printer.Query(*exported.GetValue().query)));
    collection->Append(chunk);
  }
  return std::make_unique<LogicalColumnDataGet>(
    table_index, std::move(result_types), std::move(collection));
}

idx_t LogicalExplain::EstimateCardinality(ClientContext& context) { return 3; }

void LogicalExplain::ResolveTypes() {
  if (output_shape == ExplainFormatShape::SERVER) {
    types = {LogicalType::VARCHAR};
  } else {
    types = {LogicalType::VARCHAR, LogicalType::VARCHAR};
  }
}
std::vector<ColumnBinding> LogicalExplain::GetColumnBindings() {
  return GenerateColumnBindings(
    TableIndex(), output_shape == ExplainFormatShape::SERVER ? 1 : 2);
}

}  // namespace duckdb
