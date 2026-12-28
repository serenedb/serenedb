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

#include "iresearch/spatial/operators/spatial_join_optimizer.hpp"

#include <absl/algorithm/container.h>

#include <iterator>
#include <string_view>

#include "iresearch/execution/operator/join/join_filter_pushdown.hpp"
#include "iresearch/function/builtin_function_lookup.hpp"
#include "iresearch/optimizer/join_filter_pushdown_optimizer.hpp"
#include "iresearch/optimizer/optimizer_pass.hpp"
#include "iresearch/planner/expression/bound_cast_expression.hpp"
#include "iresearch/planner/expression/bound_columnref_expression.hpp"
#include "iresearch/planner/expression/bound_comparison_expression.hpp"
#include "iresearch/planner/expression/bound_function_expression.hpp"
#include "iresearch/planner/operator/logical_any_join.hpp"
#include "iresearch/planner/operator/logical_comparison_join.hpp"
#include "iresearch/planner/operator/logical_filter.hpp"
#include "iresearch/planner/operator/logical_get.hpp"
#include "iresearch/planner/table_filter.hpp"
#include "iresearch/spatial/operators/spatial_join_logical.hpp"
#include "iresearch/spatial/spatial_types.hpp"
#include "iresearch/spatial/util/distance_extract.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

struct SpatialPredicate {
  std::string_view name;
  std::string_view inverse;
};

static constexpr SpatialPredicate SPATIAL_PREDICATES[] = {
  {"&&", "&&"},
  {"st_intersects_extent", "st_intersects_extent"},
  {"st_equals", "st_equals"},
  {"st_intersects", "st_intersects"},
  {"st_touches", "st_touches"},
  {"st_crosses", "st_crosses"},
  {"st_within", "st_contains"},
  {"st_contains", "st_within"},
  {"st_overlaps", "st_overlaps"},
  {"st_covers", "st_coveredby"},
  {"st_coveredby", "st_covers"},
  {"st_withinproperly", "st_containsproperly"},
  {"st_containsproperly", "st_withinproperly"},
  {"st_dwithin", "st_dwithin"},  // Symmetric (when distance is constant)
};

static const SpatialPredicate* FindSpatialPredicate(
  const BoundFunctionExpression& call) {
  const std::string_view name = call.Function().GetName();
  const auto* predicate = absl::c_find_if(
    SPATIAL_PREDICATES,
    [&](const SpatialPredicate& each) { return each.name == name; });
  return predicate == std::end(SPATIAL_PREDICATES) ? nullptr : predicate;
}

static std::unique_ptr<Expression> GetInversePredicate(
  ClientContext& context, std::unique_ptr<Expression> expr) {
  auto& func = downCast<BoundFunctionExpression>(*expr);
  const auto* predicate = FindSpatialPredicate(func);
  D_ASSERT(predicate);

  // Swap the arguments
  auto& children = func.GetChildrenMutable();
  std::swap(children[0], children[1]);
  if (predicate->name == predicate->inverse) {
    // We've already swapped the child, so just return the expression
    return expr;
  }
  return GetBuiltinScalarFunction(
           context, predicate->inverse,
           {children[0]->GetReturnType(), children[1]->GetReturnType()})
    ->Bind(context, std::move(children));
}

static bool IsSpatialJoinPredicate(
  const std::unique_ptr<Expression>& expr,
  const irs::containers::FlatHashSet<TableIndex>& left_bindings,
  const irs::containers::FlatHashSet<TableIndex>& right_bindings,
  bool& needs_flipping) {
  const auto total_side =
    JoinSide::GetJoinSide(*expr, left_bindings, right_bindings);

  if (total_side != JoinSide::BOTH) {
    return false;
  }

  // Check if the expression is a spatial predicate
  if (expr->GetExpressionType() != ExpressionType::BOUND_FUNCTION) {
    return false;
  }

  auto& func = downCast<BoundFunctionExpression>(*expr);

  if (func.GetChildren().size() != 2) {
    double distance;
    if (func.GetChildren().size() != 3 ||
        func.Function().GetName() != "st_dwithin" ||
        !ST_DWithinHelper::TryGetConstDistance(func.BindInfo(), distance)) {
      return false;
    }
  }

  // The function must return a boolean
  if (func.GetReturnType() != LogicalType::BOOLEAN) {
    return false;
  }

  // The function must be a recognized spatial predicate
  if (!FindSpatialPredicate(func)) {
    return false;
  }

  // The function's operands must be GEOMETRY
  if (func.GetChildren()[0]->GetReturnType().id() != LogicalTypeId::GEOMETRY ||
      func.GetChildren()[1]->GetReturnType().id() != LogicalTypeId::GEOMETRY) {
    return false;
  }

  const auto left_side = JoinSide::GetJoinSide(*func.GetChildren()[0],
                                               left_bindings, right_bindings);
  const auto right_side = JoinSide::GetJoinSide(*func.GetChildren()[1],
                                                left_bindings, right_bindings);

  // Can the condition can be cleanly split into two sides?
  if (left_side == JoinSide::BOTH || right_side == JoinSide::BOTH) {
    return false;
  }

  needs_flipping = left_side == JoinSide::RIGHT;
  return true;
}

// Look through GEOMETRY->GEOMETRY casts down to a plain column reference
static bool TryGetProbeColumnBinding(const Expression& expr,
                                     ColumnBinding& binding) {
  std::reference_wrapper<const Expression> current = expr;
  while (BoundCastExpression::IsCast(current.get())) {
    auto& child = BoundCastExpression::Child(
      downCast<BoundFunctionExpression>(current.get()));
    if (child.GetReturnType().id() != LogicalTypeId::GEOMETRY) {
      return false;
    }
    current = child;
  }
  if (current.get().GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF) {
    return false;
  }
  binding = downCast<BoundColumnRefExpression>(current.get()).Binding();
  return true;
}

// Set up a bbox filter pushdown into the probe-side scan(s), mirroring the hash
// join's JoinFilterPushdownOptimizer. The build-side R-tree's bounding box is
// computed at runtime (in the physical operator's Finalize) and pushed as an
// ST_Intersects_Extent expression filter, which the geometry zonemap can use to
// prune row groups on the probe side.
static void SetupFilterPushdown(LogicalSpatialJoin& join) {
  // We can only filter the probe (left) side when unmatched probe rows are
  // dropped, i.e. for INNER and RIGHT joins. LEFT/OUTER must emit every probe
  // row.
  if (join.join_type != JoinType::INNER && join.join_type != JoinType::RIGHT) {
    return;
  }

  auto& pred = downCast<BoundFunctionExpression>(*join.spatial_predicate);

  // The probe side is always children[0] of the (possibly flipped) predicate.
  ColumnBinding probe_binding;
  if (!TryGetProbeColumnBinding(*pred.GetChildren()[0], probe_binding)) {
    // Probe key is not a plain geometry column reference, cannot push down
    return;
  }

  // Reuse the core traversal to find the LogicalGet(s) the probe column maps to
  // (through projections, filters, etc.)
  for (auto& target : JoinFilterPushdownOptimizer::GetPushdownFilterTargets(
         *join.children[0], probe_binding)) {
    auto& get = target.get;
    for (auto& col : target.columns) {
      // The geometry zonemap pruning only applies to GEOMETRY columns
      if (col.storage_type.id() != LogicalTypeId::GEOMETRY) {
        continue;
      }
      if (!get.dynamic_filters) {
        get.dynamic_filters = std::make_shared<DynamicTableFilterSet>();
      }
      SpatialJoinPushdownTarget pushdown_target;
      pushdown_target.dynamic_filters = get.dynamic_filters;
      pushdown_target.probe_column_index = col.probe_column_index.column_index;
      pushdown_target.column_type = col.storage_type;
      join.filter_pushdown_targets.push_back(std::move(pushdown_target));
    }
  }
}

static bool TrySwapComparisonJoin(OptimizerPassInput& input,
                                  std::unique_ptr<LogicalOperator>& plan) {
  auto& op = *plan;

  if (op.type != LogicalOperatorType::LOGICAL_FILTER) {
    return false;
  }

  auto& filter = downCast<LogicalFilter>(op);
  if (filter.expressions.size() != 1) {
    return false;
  }

  // TODO: This is rarely the case, because there might be projections
  // inbetween.
  // TODO: Handle projections between filter and join
  auto& child = *op.children[0];
  if (child.type != LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
    return false;
  }

  // Can only do this safely for INNER joins
  auto& cmp_join = downCast<LogicalComparisonJoin>(child);
  if (cmp_join.join_type != JoinType::INNER) {
    return false;
  }

  if (cmp_join.HasProjectionMap() || filter.HasProjectionMap()) {
    // We can't handle this right now.
    // We need to recompute the projection maps, but it's a pain.
    return false;
  }

  // Get the table indexes that are reachable from the left and right children
  const auto& left_child = cmp_join.children[0];
  const auto& right_child = cmp_join.children[1];
  irs::containers::FlatHashSet<TableIndex> left_bindings;
  irs::containers::FlatHashSet<TableIndex> right_bindings;
  LogicalJoin::GetTableReferences(*left_child, left_bindings);
  LogicalJoin::GetTableReferences(*right_child, right_bindings);

  // Check if the filter expression contains a spatial predicate
  auto expr = filter.expressions[0]->Copy();
  bool needs_flipping = false;
  if (!IsSpatialJoinPredicate(expr, left_bindings, right_bindings,
                              needs_flipping)) {
    return false;
  }

  if (needs_flipping) {
    expr = GetInversePredicate(input.context, std::move(expr));
  }

  // Cool. Now pull up the join condition into a filter, and create a spatial
  // join
  auto spatial_join = std::make_unique<LogicalSpatialJoin>(cmp_join.join_type);
  spatial_join->spatial_predicate = std::move(expr);
  spatial_join->children = std::move(cmp_join.children);
  spatial_join->expressions = std::move(cmp_join.expressions);
  spatial_join->types = std::move(cmp_join.types);
  spatial_join->left_projection_map = std::move(cmp_join.left_projection_map);
  spatial_join->right_projection_map = std::move(cmp_join.right_projection_map);
  spatial_join->mark_index = cmp_join.mark_index;
  spatial_join->has_estimated_cardinality = cmp_join.has_estimated_cardinality;
  spatial_join->estimated_cardinality = cmp_join.estimated_cardinality;

  // If this is ST_DWithin, try to extract the constant distance value
  const auto& pred_func =
    downCast<BoundFunctionExpression>(*spatial_join->spatial_predicate);
  if (pred_func.Function().GetName() == "st_dwithin") {
    // Try to get the constant distance value from the bind data;
    spatial_join->has_const_distance = ST_DWithinHelper::TryGetConstDistance(
      pred_func.BindInfo(), spatial_join->const_distance);
  }

  // Try to set up bounding-box filter pushdown into the probe-side scan(s)
  SetupFilterPushdown(*spatial_join);

  // Also take all the conditions from the comparison join and add them as
  // filters
  filter.expressions.clear();
  filter.expressions.push_back(
    JoinCondition::CreateExpression(std::move(cmp_join.conditions)));
  filter.children[0] = std::move(spatial_join);

  return true;
}

static void TrySwapAnyJoin(OptimizerPassInput& input,
                           std::unique_ptr<LogicalOperator>& plan) {
  auto& op = *plan;

  // We only care about ANY_JOIN operators
  if (op.type != LogicalOperatorType::LOGICAL_ANY_JOIN) {
    return;
  }

  auto& any_join = downCast<LogicalAnyJoin>(op);

  // We also only support simple join types
  auto join_supported = false;
  switch (any_join.join_type) {
    case JoinType::INNER:
    case JoinType::LEFT:
    case JoinType::RIGHT:
    case JoinType::OUTER:
      join_supported = true;
      break;
    default:
      break;
  }
  if (!join_supported) {
    return;
  }

  // Inspect the join condition
  std::vector<std::unique_ptr<Expression>> expressions;
  expressions.push_back(
    any_join.condition->Copy());  // TODO: Maybe move instead of copy

  // Split by AND
  LogicalFilter::SplitPredicates(expressions);

  // Get the table indexes that are reachable from the left and right children
  auto& left_child = any_join.children[0];
  auto& right_child = any_join.children[1];
  irs::containers::FlatHashSet<TableIndex> left_bindings;
  irs::containers::FlatHashSet<TableIndex> right_bindings;
  LogicalJoin::GetTableReferences(*left_child, left_bindings);
  LogicalJoin::GetTableReferences(*right_child, right_bindings);

  // The spatial join condition
  std::unique_ptr<Expression> spatial_pred_expr = nullptr;

  // Extra predicates that are not spatial predicates
  std::vector<std::unique_ptr<Expression>> extra_predicates;

  // Now, check each expression to see if it contains a spatial predicate
  for (auto& expr : expressions) {
    // This is a valid spatial predicate, and we haven't found a spatial
    // predicate yet.
    bool needs_flipping = false;
    if (IsSpatialJoinPredicate(expr, left_bindings, right_bindings,
                               needs_flipping) &&
        !spatial_pred_expr) {
      if (needs_flipping) {
        expr = GetInversePredicate(input.context, std::move(expr));
      }

      spatial_pred_expr = std::move(expr);
      continue;
    }

    extra_predicates.push_back(std::move(expr));
  }

  // Nope! No spatial predicate found
  if (!spatial_pred_expr) {
    return;
  }

  // If, and only if this is INNER join, we can push the extra predicates as
  // filters
  if (any_join.join_type != JoinType::INNER && !extra_predicates.empty()) {
    return;
  }

  // Cool, now we have spatial join conditions. Proceed to create a new
  // LogicalSpatialJoin operator
  auto spatial_join = std::make_unique<LogicalSpatialJoin>(any_join.join_type);

  // Steal the properties from the any-join
  spatial_join->spatial_predicate = std::move(spatial_pred_expr);
  // spatial_join->extra_conditions = std::move(extra_predicates);
  spatial_join->children = std::move(any_join.children);
  spatial_join->expressions = std::move(any_join.expressions);
  spatial_join->types = std::move(any_join.types);
  spatial_join->left_projection_map = std::move(any_join.left_projection_map);
  spatial_join->right_projection_map = std::move(any_join.right_projection_map);
  spatial_join->mark_index = any_join.mark_index;
  spatial_join->has_estimated_cardinality = any_join.has_estimated_cardinality;
  spatial_join->estimated_cardinality = any_join.estimated_cardinality;

  // If this is ST_DWithin, try to extract the constant distance value
  const auto& pred_func =
    downCast<BoundFunctionExpression>(*spatial_join->spatial_predicate);
  if (pred_func.Function().GetName() == "st_dwithin") {
    // Try to get the constant distance value from the bind data;
    spatial_join->has_const_distance = ST_DWithinHelper::TryGetConstDistance(
      pred_func.BindInfo(), spatial_join->const_distance);
  }

  // Try to set up bounding-box filter pushdown into the probe-side scan(s)
  SetupFilterPushdown(*spatial_join);

  if (spatial_join->join_type == JoinType::INNER && !extra_predicates.empty()) {
    // Create a filter on top of the spatial join for the extra predicates
    auto filter = std::make_unique<LogicalFilter>();
    filter->expressions = std::move(extra_predicates);
    filter->children.push_back(std::move(spatial_join));

    // Replace the operator
    plan = std::move(filter);
    return;
  }

  // Replace the operator
  plan = std::move(spatial_join);
}

static void InsertSpatialJoin(OptimizerPassInput& input,
                              std::unique_ptr<LogicalOperator>& plan) {
  if (TrySwapComparisonJoin(input, plan)) {
    return;
  }

  TrySwapAnyJoin(input, plan);
}

void SpatialJoinOptimizer::Optimize(OptimizerPassInput& input,
                                    std::unique_ptr<LogicalOperator>& plan) {
  InsertSpatialJoin(input, plan);
  for (auto& child : plan->children) {
    Optimize(input, child);
  }
}

}  // namespace duckdb
