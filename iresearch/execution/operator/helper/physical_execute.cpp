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

#include "iresearch/execution/operator/helper/physical_execute.hpp"

#include "iresearch/execution/physical_plan_generator.hpp"
#include "iresearch/parallel/meta_pipeline.hpp"

namespace duckdb {

PhysicalExecute::PhysicalExecute(
  PhysicalPlan& physical_plan, PhysicalOperator& plan,
  std::shared_ptr<PreparedStatementData> prepared,
  PreparedStatementEntry& statement, bool custom_plan)
  : PhysicalOperator(physical_plan, PhysicalOperatorType::EXECUTE, plan.types,
                     idx_t(-1)),
    plan(plan),
    prepared(std::move(prepared)),
    statement(statement),
    custom_plan(custom_plan) {
  if (this->prepared->physical_plan) {
    physical_plan.AddSamplesOf(*this->prepared->physical_plan);
  }
}

std::vector<std::reference_wrapper<const PhysicalOperator>>
PhysicalExecute::GetChildren() const {
  return {plan};
}

void PhysicalExecute::CountExecution() const {
  statement.CountExecution(custom_plan);
}

void PhysicalExecute::BuildPipelines(Pipeline& current,
                                     MetaPipeline& meta_pipeline) {
  CountExecution();
  // EXECUTE statement: build pipeline on child
  meta_pipeline.Build(plan);
}

void PhysicalExecute::ClearStates() {
  if (prepared->physical_plan) {
    prepared->physical_plan->ClearStates();
  }
}

}  // namespace duckdb
