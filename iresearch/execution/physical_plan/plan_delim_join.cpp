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

#include "iresearch/execution/operator/aggregate/physical_hash_aggregate.hpp"
#include "iresearch/execution/operator/join/physical_hash_join.hpp"
#include "iresearch/execution/operator/join/physical_left_delim_join.hpp"
#include "iresearch/execution/operator/join/physical_right_delim_join.hpp"
#include "iresearch/execution/operator/projection/physical_projection.hpp"
#include "iresearch/execution/operator/scan/physical_column_data_scan.hpp"
#include "iresearch/execution/physical_plan_generator.hpp"
#include "iresearch/planner/expression/bound_reference_expression.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

static void GatherDelimScans(
  PhysicalOperator& op,
  std::vector<std::reference_wrapper<const PhysicalOperator>>& delim_scans,
  idx_t delim_index) {
  if (op.type == PhysicalOperatorType::DELIM_SCAN) {
    auto& scan = downCast<PhysicalColumnDataScan>(op);
    scan.delim_index = optional_idx(delim_index);
    delim_scans.push_back(op);
  }
  for (auto& child : op.children) {
    GatherDelimScans(child, delim_scans, delim_index);
  }
}

PhysicalOperator& PhysicalPlanGenerator::PlanDelimJoin(
  LogicalComparisonJoin& op) {
  // first create the underlying join
  auto& plan = PlanComparisonJoin(op);
  // this should create a join, not a cross product
  D_ASSERT(plan.type != PhysicalOperatorType::CROSS_PRODUCT);
  // duplicate eliminated join
  // first gather the scans on the duplicate eliminated data set from the delim
  // side
  const idx_t delim_idx = op.delim_flipped ? 0 : 1;
  std::vector<std::reference_wrapper<const PhysicalOperator>> delim_scans;
  GatherDelimScans(plan.children[delim_idx], delim_scans, ++this->delim_index);
  if (delim_scans.empty()) {
    // no duplicate eliminated scans in the delim side!
    // in this case we don't need to create a delim join
    // just push the normal join
    return plan;
  }
  std::vector<LogicalType> delim_types;
  std::vector<std::unique_ptr<Expression>> distinct_groups,
    distinct_expressions;
  for (auto& delim_expr : op.duplicate_eliminated_columns) {
    D_ASSERT(delim_expr->GetExpressionType() == ExpressionType::BOUND_REF);
    auto& bound_ref = downCast<BoundReferenceExpression>(*delim_expr);
    delim_types.push_back(bound_ref.GetReturnType());
    distinct_groups.push_back(std::make_unique<BoundReferenceExpression>(
      bound_ref.GetReturnType(), bound_ref.Index()));
  }

  // we still have to create the DISTINCT clause that is used to generate the
  // duplicate eliminated chunk
  auto& distinct = Make<PhysicalHashAggregate>(
    context, delim_types, std::move(distinct_expressions),
    std::move(distinct_groups), delim_scans[0].get().estimated_cardinality);

  // Create the duplicate eliminated join.
  if (op.delim_flipped) {
    return Make<PhysicalRightDelimJoin>(*this, op.types, plan, distinct,
                                        delim_scans, op.estimated_cardinality,
                                        optional_idx(this->delim_index));
  }
  return Make<PhysicalLeftDelimJoin>(*this, op.types, plan, distinct,
                                     delim_scans, op.estimated_cardinality,
                                     optional_idx(this->delim_index));
}

}  // namespace duckdb
