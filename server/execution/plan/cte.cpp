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

#include "server/execution/cte/cte.hpp"

#include <absl/algorithm/container.h>

#include "iresearch/utils/meta/down_cast.hpp"
#include "server/execution/collection/column_data_collection.hpp"
#include "server/execution/pipeline/broadcast_exchange.hpp"
#include "server/execution/plan/generator.hpp"
#include "server/execution/scan/column_data_scan.hpp"
#include "server/planner/operator/materialized_cte.hpp"
#include "server/planner/operator/row_id_handling.hpp"
#include "server/planner/operator/write.hpp"

namespace duckdb {

#ifdef D_ASSERT_IS_ENABLED
static bool ContainsRecursiveCTE(const LogicalOperator& op) {
  if (op.type == LogicalOperatorType::LOGICAL_RECURSIVE_CTE) {
    return true;
  }
  for (auto& child : op.children) {
    if (ContainsRecursiveCTE(*child)) {
      return true;
    }
  }
  return false;
}
#endif

struct SubtreeShape {
  bool has_side_effects = false;
  bool shares_rows = false;
  bool contains_recursive_cte = false;
};

static bool SharesRows(const LogicalOperator& op) {
  switch (op.type) {
    case LogicalOperatorType::LOGICAL_INSERT:
    case LogicalOperatorType::LOGICAL_UPDATE:
    case LogicalOperatorType::LOGICAL_DELETE:
    case LogicalOperatorType::LOGICAL_MERGE_INTO:
      return static_cast<const LogicalWrite&>(op).row_id_handling ==
             RowIdHandling::KEEP_FIRST_OF_STATEMENT;
    default:
      return false;
  }
}

template<typename SHAPES>
static SubtreeShape GetSubtreeShape(const LogicalOperator& op, SHAPES& shapes) {
  SubtreeShape result;
  result.has_side_effects = op.HasOwnSideEffects();
  result.shares_rows = SharesRows(op);
  result.contains_recursive_cte =
    op.type == LogicalOperatorType::LOGICAL_RECURSIVE_CTE;
  SubtreeShape first_child;
  for (idx_t child_idx = 0; child_idx < op.children.size(); child_idx++) {
    auto child_shape = GetSubtreeShape(*op.children[child_idx], shapes);
    if (child_idx == 0) {
      first_child = child_shape;
    }
    result.has_side_effects |= child_shape.has_side_effects;
    result.shares_rows |= child_shape.shares_rows;
    result.contains_recursive_cte |= child_shape.contains_recursive_cte;
  }
  if (op.type == LogicalOperatorType::LOGICAL_MATERIALIZED_CTE) {
    shapes[downCast<LogicalMaterializedCTE>(op).table_index] = {
      first_child.has_side_effects, first_child.shares_rows,
      result.contains_recursive_cte};
  }
  return result;
}

PhysicalOperator& PhysicalPlanGenerator::CreatePlan(
  LogicalMaterializedCTE& op) {
  D_ASSERT(op.children.size() == 2);

  auto shape = materialized_cte_shapes.find(op.table_index);
  if (shape == materialized_cte_shapes.end()) {
    GetSubtreeShape(op, materialized_cte_shapes);
    shape = materialized_cte_shapes.find(op.table_index);
  }
  D_ASSERT_V(shape->second.definition_has_side_effects ==
             op.children[0]->HasSideEffects());
  D_ASSERT_V(shape->second.contains_recursive_cte ==
             (ContainsRecursiveCTE(*op.children[0]) ||
              ContainsRecursiveCTE(*op.children[1])));
  auto cte_body_has_side_effects = shape->second.definition_has_side_effects;
  auto use_exchange = planning_recursive_cte_depth == 0 &&
                      !shape->second.contains_recursive_cte &&
                      !shape->second.definition_shares_rows;

  // Create the working_table that the PhysicalCTE will use for evaluation.
  auto working_table =
    std::make_shared<ColumnDataCollection>(context, op.children[0]->types);

  // Add the ColumnDataCollection to the context of this PhysicalPlanGenerator
  recursive_cte_tables[op.table_index] = working_table;
  materialized_ctes[op.table_index] =
    std::vector<std::reference_wrapper<const PhysicalOperator>>();

  // Create the plan for the left side. This is the materialization.
  auto& left = CreatePlan(*op.children[0]);
  const auto cte_body_order = OrderPreservationRecursive(left);
  const auto preserve_cte_order = PreserveInsertionOrder(left);
  const auto use_batch_index = preserve_cte_order && UseBatchIndex(left);
  const auto source_order =
    preserve_cte_order ? cte_body_order : OrderPreservationType::NO_ORDER;
  materialized_cte_orders[op.table_index] = source_order;

  std::shared_ptr<PipelineBroadcastExchange> exchange;
  if (use_exchange) {
    auto completion_mode =
      cte_body_has_side_effects
        ? PipelineBroadcastExchangeCompletionMode::RUN_TO_COMPLETION
        : PipelineBroadcastExchangeCompletionMode::STOP_WHEN_UNCONSUMED;
    exchange = std::make_shared<PipelineBroadcastExchange>(
      context, op.children[0]->types, completion_mode, source_order,
      use_batch_index);
    materialized_cte_exchanges[op.table_index] = exchange;
  }

  // Initialize an empty vector to collect the scan operators.
  auto& right = CreatePlan(*op.children[1]);

  auto& cte = Make<PhysicalCTE>(op.ctename, op.table_index, right.types, left,
                                right, op.estimated_cardinality);
  auto& cast_cte = downCast<PhysicalCTE>(cte);
  cast_cte.working_table = working_table;
  cast_cte.exchange = exchange;
  cast_cte.cte_scans = materialized_ctes[op.table_index];
  cast_cte.cte_body_has_side_effects = cte_body_has_side_effects;
  cast_cte.order = source_order;
  cast_cte.use_batch_index = use_batch_index;
  cast_cte.parallel = !preserve_cte_order || use_batch_index;
  if (source_order == OrderPreservationType::INSERTION_ORDER) {
    insertion_ordered_ctes.push_back(cast_cte);
  }
  return cte;
}

class CTEOrderUse {
 public:
  void Visit(const PhysicalOperator& op, bool in_order) {
    if (op.type == PhysicalOperatorType::CTE) {
      const auto& cte = downCast<PhysicalCTE>(op);
      Visit(cte.children[1], in_order);
      Visit(cte.children[0], NeedsOrder(cte));
      return;
    }
    if (op.type == PhysicalOperatorType::CTE_SCAN) {
      scans_in_order[op] |= in_order;
    }
    const bool children_in_order =
      op.SinksInOrder() ||
      (!op.IsSource() &&
       (in_order || op.OperatorOrder() == OrderPreservationType::FIXED_ORDER));
    for (const PhysicalOperator& child : op.GetChildren()) {
      Visit(child, children_in_order);
    }
  }

  bool NeedsOrder(const PhysicalCTE& cte) const {
    return cte.order == OrderPreservationType::FIXED_ORDER ||
           (cte.order == OrderPreservationType::INSERTION_ORDER &&
            absl::c_any_of(cte.cte_scans, [&](const PhysicalOperator& scan) {
              const auto it = scans_in_order.find(scan);
              return it == scans_in_order.end() || it->second;
            }));
  }

 private:
  reference_map_t<const PhysicalOperator, bool> scans_in_order;
};

void PhysicalPlanGenerator::DropUnusedCTEOrders() {
  if (insertion_ordered_ctes.empty()) {
    return;
  }
  CTEOrderUse use;
  use.Visit(physical_plan->Root(), true);
  for (PhysicalCTE& cte : insertion_ordered_ctes) {
    if (!use.NeedsOrder(cte)) {
      cte.DropOrder();
    }
  }
}

}  // namespace duckdb
