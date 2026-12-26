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

#include "iresearch/execution/operator/join/physical_lookup_join.hpp"
#include "iresearch/execution/physical_plan_generator.hpp"
#include "iresearch/planner/expression/bound_reference_expression.hpp"
#include "iresearch/planner/operator/logical_lookup_join.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

PhysicalOperator& PhysicalPlanGenerator::CreatePlan(LogicalLookupJoin& op) {
  D_ASSERT(op.children.size() == 2);
  auto& ids = CreatePlan(*op.children[0]);
  auto& get = op.GetSource();
  auto lookup = get.function.get_lookup_function(context, get);
  auto& source_scan = downCast<PhysicalTableScan>(CreatePlan(*op.children[1]));
  source_scan.estimated_cardinality = op.estimated_cardinality;
  if (lookup.to_string) {
    source_scan.function.to_string = lookup.to_string;
  }
  if (lookup.to_string_value) {
    source_scan.function.to_string_value = lookup.to_string_value;
  }
  std::vector<idx_t> row_id_columns;
  std::vector<std::string> key_names;
  for (auto& expr : op.expressions) {
    row_id_columns.push_back(downCast<BoundReferenceExpression>(*expr).Index());
    key_names.push_back(expr->ToString());
  }
  return Make<PhysicalLookupJoin>(
    op.types, ids, source_scan, std::move(lookup), std::move(row_id_columns),
    std::move(key_names), PreserveInsertionOrder(ids),
    op.estimated_cardinality);
}

}  // namespace duckdb
