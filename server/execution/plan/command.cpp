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

#include "server/execution/command/command.hpp"

#include <utility>

#include "server/execution/dml/fill_table.hpp"
#include "server/execution/index/build_index.hpp"
#include "server/execution/plan/generator.hpp"
#include "server/planner/operator/build_index.hpp"
#include "server/planner/operator/command.hpp"
#include "server/planner/operator/fill_table.hpp"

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
  return sdb::connector::PlanBuildIndex(*this, op, rows);
}

}  // namespace duckdb
