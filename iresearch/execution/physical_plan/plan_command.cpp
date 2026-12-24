////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
///
/// Licensed under the Apache License, Version 2.0 (the "License");
/// you may not use this file except in compliance with the License.
/// You may obtain a copy of the License at
///
///     http://www.apache.org/licenses/LICENSE-2.0
///
/// Unless required by applicable law or agreed to in writing, software
/// distributed under the License is distributed on an "AS IS" BASIS,
/// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
/// See the License for the specific language governing permissions and
/// limitations under the License.
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#include <utility>

#include "connector/build_index.hpp"
#include "connector/fill_table.hpp"
#include "iresearch/execution/operator/helper/physical_command.hpp"
#include "iresearch/execution/physical_plan_generator.hpp"
#include "iresearch/planner/operator/logical_build_index.hpp"
#include "iresearch/planner/operator/logical_command.hpp"
#include "iresearch/planner/operator/logical_fill_table.hpp"

namespace duckdb {

PhysicalOperator& PhysicalPlanGenerator::CreatePlan(LogicalCommand& op) {
  auto& command = Make<PhysicalCommand>(std::move(op.command));
  if (!op.children.empty()) {
    command.children.push_back(CreatePlan(*op.children[0]));
  }
  return command;
}

PhysicalOperator& PhysicalPlanGenerator::CreatePlan(LogicalFillTable& op) {
  auto& rows = CreatePlan(*op.children[0]);
  return sdb::connector::PlanFillTable(context, *this, op, rows);
}

PhysicalOperator& PhysicalPlanGenerator::CreatePlan(LogicalBuildIndex& op) {
  auto& rows = CreatePlan(*op.children[0]);
  return sdb::connector::PlanBuildIndex(context, *this, op, rows);
}

}  // namespace duckdb
