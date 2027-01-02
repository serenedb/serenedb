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

#include "server/planner/operator/expression_get.hpp"

#include <algorithm>

#include "iresearch/utils/meta/down_cast.hpp"
#include "server/execution/collection/column_data_collection.hpp"
#include "server/execution/plan/generator.hpp"
#include "server/execution/scan/column_data_scan.hpp"
#include "server/execution/scan/expression_scan.hpp"

namespace duckdb {

PhysicalOperator& PhysicalPlanGenerator::CreatePlan(LogicalExpressionGet& op) {
  D_ASSERT(op.children.size() == 1);
  auto& plan = CreatePlan(*op.children[0]);

  auto& expr_scan = Make<PhysicalExpressionScan>(
    op.types, std::move(op.expressions), op.estimated_cardinality);
  expr_scan.children.push_back(plan);

  auto& cast_expr_scan = downCast<PhysicalExpressionScan>(expr_scan);
  if (!cast_expr_scan.IsFoldable()) {
    return expr_scan;
  }

  auto& allocator = Allocator::Get(context);
  // simple expression scan (i.e. no subqueries to evaluate and no prepared
  // statement parameters) we can evaluate all the expressions right now and
  // turn this into a chunk collection scan
  auto& chunk_scan = Make<PhysicalColumnDataScan>(
    op.types, PhysicalOperatorType::COLUMN_DATA_SCAN,
    cast_expr_scan.expressions.size(),
    std::make_unique<ColumnDataCollection>(context, op.types));
  auto& cast_chunk_scan = downCast<PhysicalColumnDataScan>(chunk_scan);

  DataChunk chunk;
  chunk.Initialize(
    allocator, op.types,
    std::min<idx_t>(cast_expr_scan.expressions.size(), STANDARD_VECTOR_SIZE));
  DataChunk temp_chunk;
  temp_chunk.Initialize(allocator, op.types, 1);

  ColumnDataAppendState append_state;
  cast_chunk_scan.collection->InitializeAppend(append_state);
  for (idx_t expression_idx = 0;
       expression_idx < cast_expr_scan.expressions.size(); expression_idx++) {
    if (chunk.size() == STANDARD_VECTOR_SIZE) {
      cast_chunk_scan.collection->Append(append_state, chunk);
      chunk.Reset();
    }
    temp_chunk.Reset();
    cast_expr_scan.EvaluateExpression(context, expression_idx, nullptr, chunk,
                                      temp_chunk);
  }
  cast_chunk_scan.collection->Append(append_state, chunk);
  return chunk_scan;
}

}  // namespace duckdb
