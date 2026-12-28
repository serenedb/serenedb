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

#include "iresearch/common/enums/output_type.hpp"
#include "iresearch/common/tree_renderer.hpp"
#include "iresearch/common/types/column/column_data_collection.hpp"
#include "iresearch/execution/operator/helper/physical_execute.hpp"
#include "iresearch/execution/operator/helper/physical_explain_analyze.hpp"
#include "iresearch/execution/operator/scan/physical_column_data_scan.hpp"
#include "iresearch/execution/physical_plan_generator.hpp"
#include "iresearch/main/settings.hpp"
#include "iresearch/planner/operator/logical_explain.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

PhysicalOperator& PhysicalPlanGenerator::CreatePlan(LogicalExplain& op) {
  D_ASSERT(op.children.size() == 1);
  // single-plan formats (e.g. FORMAT WEB) render only the final plan, so they
  // produce a single artifact
  auto renderer = TreeRenderer::CreateRenderer(context, op.format);
  bool single_plan = renderer && renderer->RendersSinglePlan();
  bool analyze = op.explain_type == ExplainType::EXPLAIN_ANALYZE;
  auto explain_output = Settings::Get<ExplainOutputSetting>(context);
  // render the optimized logical plan before physical planning consumes it -
  // but only when it will be shown
  std::string logical_plan_opt;
  if (!analyze && !single_plan &&
      explain_output != ExplainOutputType::PHYSICAL_ONLY) {
    logical_plan_opt = op.children[0]->ToString(context, op.format);
  }
  auto& plan = CreatePlan(*op.children[0]);
  if (analyze) {
    auto& explain = Make<PhysicalExplainAnalyze>(op.types, op.format);
    explain.children.push_back(plan);
    return explain;
  }
  if (plan.type == PhysicalOperatorType::EXECUTE) {
    downCast<PhysicalExecute>(plan).CountExecution();
  }

  // Format the plan and set the output of the EXPLAIN.
  std::vector<std::string> keys, values;
  if (single_plan) {
    op.physical_plan = plan.ToString(context, op.format);
    keys = {"physical_plan"};
    values = {op.physical_plan};
  } else {
    switch (explain_output) {
      case ExplainOutputType::OPTIMIZED_ONLY:
        keys = {"logical_opt"};
        values = {std::move(logical_plan_opt)};
        break;
      case ExplainOutputType::PHYSICAL_ONLY:
        op.physical_plan = plan.ToString(context, op.format);
        keys = {"physical_plan"};
        values = {op.physical_plan};
        break;
      default:
        op.physical_plan = plan.ToString(context, op.format);
        keys = {"logical_plan", "logical_opt", "physical_plan"};
        values = {op.logical_plan_unopt, std::move(logical_plan_opt),
                  op.physical_plan};
    }
  }

  auto& allocator = Allocator::Get(context);
  auto collection = std::make_unique<ColumnDataCollection>(
    context, op.types, ColumnDataAllocatorType::IN_MEMORY_ALLOCATOR);

  DataChunk chunk;
  chunk.Initialize(allocator, op.types);
  if (op.output_shape == ExplainFormatShape::SERVER) {
    bool split_lines = renderer && renderer->RendersLines();
    for (idx_t i = 0; i < values.size(); i++) {
      if (split_lines && values.size() > 1) {
        AppendExplainLines(keys[i], chunk, *collection);
      }
      AppendExplainOutput(values[i], split_lines, chunk, *collection);
    }
  } else {
    for (idx_t i = 0; i < keys.size(); i++) {
      chunk.data[0].SetValue(chunk.size(), Value(keys[i]));
      chunk.data[1].SetValue(chunk.size(), Value(values[i]));
      chunk.SetCardinalityUnsafe(chunk.size() + 1);
      if (chunk.size() == STANDARD_VECTOR_SIZE) {
        collection->Append(chunk);
        chunk.Reset();
      }
    }
  }
  collection->Append(chunk);

  // Output the result via a chunk scan.
  return Make<PhysicalColumnDataScan>(
    op.types, PhysicalOperatorType::COLUMN_DATA_SCAN, op.estimated_cardinality,
    std::move(collection));
}

}  // namespace duckdb
