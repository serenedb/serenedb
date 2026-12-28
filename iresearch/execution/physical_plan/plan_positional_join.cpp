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

#include "iresearch/execution/operator/join/physical_positional_join.hpp"
#include "iresearch/execution/operator/scan/physical_positional_scan.hpp"
#include "iresearch/execution/physical_plan_generator.hpp"
#include "iresearch/planner/operator/logical_positional_join.hpp"

namespace duckdb {

PhysicalOperator& PhysicalPlanGenerator::CreatePlan(LogicalPositionalJoin& op) {
  D_ASSERT(op.children.size() == 2);

  auto& left = CreatePlan(*op.children[0]);
  auto& right = CreatePlan(*op.children[1]);
  switch (left.type) {
    case PhysicalOperatorType::TABLE_SCAN:
    case PhysicalOperatorType::POSITIONAL_SCAN:
      switch (right.type) {
        case PhysicalOperatorType::TABLE_SCAN:
        case PhysicalOperatorType::POSITIONAL_SCAN:
          return Make<PhysicalPositionalScan>(op.types, left, right);
        default:
          break;
      }
      break;
    default:
      break;
  }
  return Make<PhysicalPositionalJoin>(op.types, left, right,
                                      op.estimated_cardinality);
}

}  // namespace duckdb
