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

#include "server/parser/statement/explain.hpp"

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "server/execution/explain/tree_renderer/tree_renderer.hpp"
#include "server/planner/binder.hpp"
#include "server/planner/operator/explain.hpp"
#include "server/session/settings/settings.hpp"

namespace duckdb {

BoundStatement Binder::Bind(ExplainStatement& stmt) {
  BoundStatement result;
  if (stmt.explain_type == ExplainType::EXPLAIN_SQL &&
      stmt.stmt->type != StatementType::SELECT_STATEMENT) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG("EXPLAIN (SQL) supports SELECT, VALUES and WITH queries only"));
  }

  auto output_shape = Settings::Get<ExplainOutputFormatSetting>(context);

  // bind the underlying statement
  auto plan = Bind(*stmt.stmt);
  // render the unoptimized logical plan, but only when it will be shown: a
  // plain EXPLAIN in a multi-plan format. (it is unused for EXPLAIN ANALYZE,
  // and single-plan formats like FORMAT WEB render only the final plan)
  std::string logical_plan_unopt;
  if (stmt.explain_type == ExplainType::EXPLAIN_STANDARD &&
      Settings::Get<ExplainOutputSetting>(context) == ExplainOutputType::ALL) {
    auto renderer = TreeRenderer::CreateRenderer(context, stmt.format);
    if (!renderer || !renderer->RendersSinglePlan()) {
      logical_plan_unopt = plan.plan->ToString(context, stmt.format);
    }
  }
  auto explain = std::make_unique<LogicalExplain>(
    std::move(plan.plan), stmt.explain_type, stmt.format, output_shape);
  explain->logical_plan_unopt = std::move(logical_plan_unopt);
  if (stmt.explain_type == ExplainType::EXPLAIN_SQL) {
    explain->sql_output_names = std::move(plan.names);
    explain->allow_unsupported_sql = stmt.allow_unsupported_sql;
  }

  result.plan = std::move(explain);
  if (output_shape == ExplainFormatShape::SERVER) {
    result.names = {"QUERY PLAN"};
    result.types = {LogicalType::VARCHAR};
  } else {
    result.names = {"explain_key", "explain_value"};
    result.types = {LogicalType::VARCHAR, LogicalType::VARCHAR};
  }

  auto& properties = GetStatementProperties();
  properties.return_type = StatementReturnType::QUERY_RESULT;
  return result;
}

}  // namespace duckdb
