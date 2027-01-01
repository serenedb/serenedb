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

#include "server/execution/result/collector.hpp"

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/runtime/config.hpp"
#include "server/execution/pipeline/meta_pipeline.hpp"
#include "server/execution/pipeline/pipeline.hpp"
#include "server/execution/plan/generator.hpp"
#include "server/execution/result/sink.hpp"
#include "server/session/prepared_statement_data.hpp"
#include "server/session/result/query_result.hpp"

namespace duckdb {

PhysicalResultCollector::PhysicalResultCollector(PhysicalPlan& physical_plan,
                                                 PreparedStatementData& data)
  : PhysicalOperator(physical_plan, PhysicalOperatorType::RESULT_COLLECTOR,
                     {LogicalType::BOOLEAN}, 0),
    statement_type(data.statement_type),
    properties(data.properties),
    plan(*data.physical_plan),
    names(data.names) {
  types = data.types;
}

std::unique_ptr<PhysicalOperator> PhysicalResultCollector::GetResultCollector(
  ClientContext& context, PreparedStatementData& data) {
  auto& physical_plan = *data.physical_plan;
  auto& root = physical_plan.Root();

  if (!PhysicalPlanGenerator::PreserveInsertionOrder(context, root)) {
    return std::make_unique<PhysicalResultSink>(physical_plan, data,
                                                ResultOrdering::UNORDERED);
  }
  if (!PhysicalPlanGenerator::UseBatchIndex(context, root)) {
    return std::make_unique<PhysicalResultSink>(physical_plan, data,
                                                ResultOrdering::SOURCE_ORDERED);
  }
  return std::make_unique<PhysicalResultSink>(
    physical_plan, data, ResultOrdering::BATCH_INDEX_ORDERED);
}

std::vector<std::reference_wrapper<const PhysicalOperator>>
PhysicalResultCollector::GetChildren() const {
  return {plan.Root()};
}

void PhysicalResultCollector::BuildPipelines(Pipeline& current,
                                             MetaPipeline& meta_pipeline) {
  // operator is a sink, build a pipeline
  sink_state.reset();

  D_ASSERT(children.empty());

  // single operator: the operator becomes the data source of the current
  // pipeline
  auto& state = meta_pipeline.GetState();
  state.SetPipelineSource(current, *this);

  // we create a new pipeline starting from the child
  auto& child_meta_pipeline =
    meta_pipeline.CreateChildMetaPipeline(current, *this);
  child_meta_pipeline.Build(plan.Root());
}

void PhysicalResultCollector::ClearStates() {
  PhysicalOperator::ClearStates();
  plan.ClearStates();
}

}  // namespace duckdb
