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

#include "iresearch/optimizer/topn_optimizer.hpp"

#include <absl/algorithm/container.h>

#include "iresearch/common/operator/add.hpp"
#include "iresearch/common/optional_ptr.hpp"
#include "iresearch/execution/operator/aggregate/grouped_aggregate_data.hpp"
#include "iresearch/execution/operator/join/join_filter_pushdown.hpp"
#include "iresearch/optimizer/join_filter_pushdown_optimizer.hpp"
#include "iresearch/optimizer/row_group_pruner.hpp"
#include "iresearch/planner/column_binding_map.hpp"
#include "iresearch/planner/expression/bound_columnref_expression.hpp"
#include "iresearch/planner/expression/bound_conjunction_expression.hpp"
#include "iresearch/planner/expression/bound_function_expression.hpp"
#include "iresearch/planner/expression_iterator.hpp"
#include "iresearch/planner/filter/expression_filter.hpp"
#include "iresearch/planner/filter/table_filter_functions.hpp"
#include "iresearch/planner/operator/logical_aggregate.hpp"
#include "iresearch/planner/operator/logical_distinct.hpp"
#include "iresearch/planner/operator/logical_get.hpp"
#include "iresearch/planner/operator/logical_limit.hpp"
#include "iresearch/planner/operator/logical_order.hpp"
#include "iresearch/planner/operator/logical_projection.hpp"
#include "iresearch/planner/operator/logical_top_n.hpp"
#include "iresearch/storage/table/scan_state.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

TopN::TopN(ClientContext& context_p) : context(context_p) {}

bool TopN::CanOptimize(LogicalOperator& op,
                       optional_ptr<ClientContext> context) {
  if (op.type == LogicalOperatorType::LOGICAL_LIMIT) {
    auto& limit = downCast<LogicalLimit>(op);

    if (limit.limit_val.Type() != LimitNodeType::CONSTANT_VALUE) {
      // we need LIMIT to be present AND be a constant value for us to be able
      // to use Top-N
      return false;
    }
    if (limit.offset_val.Type() == LimitNodeType::EXPRESSION_VALUE) {
      // we need offset to be either not set (i.e. limit without offset) OR have
      // offset be
      return false;
    }

    auto child_op = op.children[0].get();
    if (context) {
      // estimate child cardinality if the context is available
      child_op->EstimateCardinality(*context);
    }

    if (child_op->has_estimated_cardinality) {
      // only check if we should switch to full sorting if we have estimated
      // cardinality
      auto constant_limit =
        static_cast<double>(limit.limit_val.GetConstantValue());
      if (limit.offset_val.Type() == LimitNodeType::CONSTANT_VALUE) {
        constant_limit +=
          static_cast<double>(limit.offset_val.GetConstantValue());
      }
      auto child_card = static_cast<double>(child_op->estimated_cardinality);

      // if the limit is > 0.7% of the child cardinality, sorting the whole
      // table is faster
      bool limit_is_large = constant_limit > 5000;
      if (constant_limit > child_card * 0.007 && limit_is_large) {
        return false;
      }
    }

    while (child_op->type == LogicalOperatorType::LOGICAL_PROJECTION) {
      D_ASSERT(!child_op->children.empty());
      child_op = child_op->children[0].get();
    }

    return child_op->type == LogicalOperatorType::LOGICAL_ORDER_BY;
  }
  return false;
}

SortKeySource TopN::FindSortKeySource(ClientContext& context,
                                      LogicalOperator& child,
                                      ColumnBinding key) {
  auto binding = key;
  for (auto op = &child; op->type == LogicalOperatorType::LOGICAL_PROJECTION;
       op = op->children[0].get()) {
    auto& projection = downCast<LogicalProjection>(*op);
    if (binding.table_index != projection.table_index) {
      break;
    }
    const auto& expr = *projection.expressions[binding.column_index];
    if (expr.GetExpressionType() == ExpressionType::BOUND_COLUMN_REF) {
      binding = downCast<BoundColumnRefExpression>(expr).Binding();
      continue;
    }
    if (expr.GetExpressionClass() != ExpressionClass::BOUND_FUNCTION ||
        expr.GetReturnType().id() != LogicalTypeId::TIMESTAMP) {
      break;
    }
    const auto& function = downCast<BoundFunctionExpression>(expr);
    if (!function.Function().HasBucketRewriteCallback()) {
      break;
    }
    const auto rewrite =
      function.Function().GetBucketRewriteCallback()(context, function);
    if (!rewrite) {
      break;
    }
    const auto grid = rewrite->Grid();
    const auto& input = *function.GetChildren()[rewrite->InputIndex()];
    if (grid.family != BucketGrid::Family::NAIVE || grid.variant != 0 ||
        grid.width <= 0 ||
        input.GetReturnType().id() != LogicalTypeId::TIMESTAMP ||
        input.GetExpressionType() != ExpressionType::BOUND_COLUMN_REF) {
      break;
    }
    return {*op->children[0],
            downCast<BoundColumnRefExpression>(input).Binding(),
            grid.width - 1};
  }
  return {child, key};
}

void TopN::PushdownDynamicFilters(LogicalTopN& op) {
  // pushdown dynamic filters through the Top-N operator
  bool nulls_first = op.orders[0].null_order == OrderByNullType::NULLS_FIRST;
  auto& type = op.orders[0].expression->GetReturnType();
  if (!TypeIsNumeric(type.InternalType()) &&
      type.id() != LogicalTypeId::VARCHAR) {
    // only supported for numeric and varchar types
    return;
  }
  if (op.orders[0].expression->GetExpressionType() !=
      ExpressionType::BOUND_COLUMN_REF) {
    // we can only pushdown on ORDER BY [col] currently
    return;
  }
  if (op.dynamic_filter) {
    // dynamic filter is already set
    return;
  }
  auto& colref = downCast<BoundColumnRefExpression>(*op.orders[0].expression);
  const auto source =
    FindSortKeySource(context, *op.children[0], colref.Binding());
  const bool strict = op.orders.size() == 1 && source.slack == 0;
  ExpressionType comparison_type;
  if (op.orders[0].type == OrderType::ASCENDING) {
    // for ascending order, we want the lowest N elements, so we filter on C <=
    // [boundary] if we only have a single order clause, we can filter on C <
    // boundary
    comparison_type = strict ? ExpressionType::COMPARE_LESSTHAN
                             : ExpressionType::COMPARE_LESSTHANOREQUALTO;
  } else {
    // for descending order, we want the highest N elements, so we filter on C
    // >= [boundary] if we only have a single order clause, we can filter on C >
    // boundary
    comparison_type = strict ? ExpressionType::COMPARE_GREATERTHAN
                             : ExpressionType::COMPARE_GREATERTHANOREQUALTO;
  }
  // put the filter into the Top-N clause
  const auto scans = JoinFilterPushdownOptimizer::GetPushdownFilterTargets(
    source.op, source.binding);
  op.dynamic_filter =
    PushDynamicFilterIntoScans(scans, type, nulls_first, comparison_type);
  if (op.dynamic_filter && op.orders[0].type == OrderType::ASCENDING) {
    op.dynamic_filter->slack = source.slack;
  }
}

static optional_ptr<LogicalAggregate> GroupLimitAggregate(LogicalOperator& op) {
  auto child = op.children[0].get();
  while (child->type == LogicalOperatorType::LOGICAL_PROJECTION) {
    child = child->children[0].get();
  }
  if (child->type != LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY) {
    return nullptr;
  }
  auto& aggregate = downCast<LogicalAggregate>(*child);
  D_ASSERT(!aggregate.group_limit.limit.IsValid());
  if (!GroupedAggregateData::CanLimitGroups(
        aggregate.groups, aggregate.expressions, aggregate.grouping_sets,
        !aggregate.grouping_functions.empty()) ||
      !GroupedAggregateData::SortKeysMatchValues(aggregate.groups)) {
    return nullptr;
  }
  return aggregate;
}

static optional_idx OrderColumn(LogicalOperator& op, const Expression& expr,
                                const LogicalAggregate& aggregate) {
  if (expr.GetExpressionType() != ExpressionType::BOUND_COLUMN_REF) {
    return optional_idx();
  }
  auto binding = downCast<BoundColumnRefExpression>(expr).Binding();
  for (auto child = op.children[0].get();
       child->type == LogicalOperatorType::LOGICAL_PROJECTION;
       child = child->children[0].get()) {
    auto& projection = downCast<LogicalProjection>(*child);
    if (binding.table_index != projection.table_index) {
      return optional_idx();
    }
    auto& projected = *projection.expressions[binding.column_index];
    if (projected.GetExpressionType() != ExpressionType::BOUND_COLUMN_REF) {
      return optional_idx();
    }
    binding = downCast<BoundColumnRefExpression>(projected).Binding();
  }
  if (binding.table_index == aggregate.group_index) {
    return optional_idx(binding.column_index.GetIndex());
  }
  if (binding.table_index == aggregate.aggregate_index) {
    return optional_idx(aggregate.groups.size() +
                        binding.column_index.GetIndex());
  }
  return optional_idx();
}

static ExpressionType BoundComparison(OrderType order_type) {
  return order_type == OrderType::DESCENDING
           ? ExpressionType::COMPARE_GREATERTHANOREQUALTO
           : ExpressionType::COMPARE_LESSTHANOREQUALTO;
}

static BoundColumnRefExpression GroupReference(
  const LogicalAggregate& aggregate, idx_t group) {
  return BoundColumnRefExpression(
    aggregate.groups[group]->GetReturnType(),
    ColumnBinding(aggregate.group_index, ProjectionIndex(group)));
}

static std::shared_ptr<DynamicFilterData> PushGroupFilter(
  LogicalOperator& op, ColumnBinding binding, const LogicalType& type,
  ExpressionType comparison_type, bool nulls_first) {
  if (!TypeIsNumeric(type.InternalType()) &&
      type.id() != LogicalTypeId::VARCHAR) {
    return nullptr;
  }
  return TopN::PushDynamicFilterIntoScans(
    JoinFilterPushdownOptimizer::GetBoundFilterTargets(op, binding), type,
    nulls_first, comparison_type);
}

static std::shared_ptr<DynamicFilterData> PushGroupFilter(
  LogicalAggregate& aggregate, idx_t group, ExpressionType comparison_type,
  bool nulls_first) {
  return PushGroupFilter(
    aggregate, ColumnBinding(aggregate.group_index, ProjectionIndex(group)),
    aggregate.groups[group]->GetReturnType(), comparison_type, nulls_first);
}

void TopN::PushdownGroupLimitFilter(LogicalLimit& limit) {
  if (limit.limit_val.Type() != LimitNodeType::CONSTANT_VALUE ||
      (limit.offset_val.Type() != LimitNodeType::CONSTANT_VALUE &&
       limit.offset_val.Type() != LimitNodeType::UNSET)) {
    return;
  }
  idx_t total = limit.limit_val.GetConstantValue();
  if (limit.offset_val.Type() == LimitNodeType::CONSTANT_VALUE &&
      !TryAddOperator::Operation(total, limit.offset_val.GetConstantValue(),
                                 total)) {
    return;
  }
  auto aggregate = GroupLimitAggregate(limit);
  if (total == 0 || !aggregate || aggregate->expressions.empty() ||
      !GroupedAggregateData::LimitCutsGroups(
        context, total, aggregate->EstimateCardinality(context))) {
    return;
  }
  auto& group_limit = aggregate->group_limit;
  group_limit.limit = total;
  const auto key = GroupReference(*aggregate, 0);
  const auto end = RowGroupPruner::GroupLimitEnd(context, *aggregate, key);
  group_limit.order = {OrderModifiers(end, OrderByNullType::NULLS_LAST)};
  group_limit.filter =
    PushGroupFilter(*aggregate, 0, BoundComparison(end), false);
  if (group_limit.filter) {
    RowGroupPruner::OrderScan(context, *aggregate, key, end,
                              OrderByNullType::NULLS_LAST);
  }
}

bool TopN::PushdownDistinctOrderBound(LogicalTopN& op) {
  if (op.children[0]->type != LogicalOperatorType::LOGICAL_DISTINCT) {
    return false;
  }
  auto& distinct = downCast<LogicalDistinct>(*op.children[0]);
  if (distinct.distinct_type != DistinctType::DISTINCT ||
      !GroupedAggregateData::SortKeysMatchValues(distinct.distinct_targets)) {
    return false;
  }
  auto& targets = distinct.distinct_targets;
  optional_idx leading;
  for (auto& node : op.orders) {
    if (node.expression->GetExpressionType() !=
        ExpressionType::BOUND_COLUMN_REF) {
      return false;
    }
    const auto binding =
      downCast<BoundColumnRefExpression>(*node.expression).Binding();
    const auto target =
      absl::c_find_if(targets, [&](const std::unique_ptr<Expression>& expr) {
        return expr->GetExpressionType() == ExpressionType::BOUND_COLUMN_REF &&
               downCast<BoundColumnRefExpression>(*expr).Binding() == binding;
      });
    if (target == targets.end()) {
      return false;
    }
    if (!leading.IsValid()) {
      leading = NumericCast<idx_t>(target - targets.begin());
    }
  }
  auto& first = op.orders[0];
  auto& group_limit = distinct.group_limit;
  group_limit.filter_column = leading.GetIndex();
  group_limit.filter = PushGroupFilter(
    distinct, downCast<BoundColumnRefExpression>(*first.expression).Binding(),
    first.expression->GetReturnType(), BoundComparison(first.type),
    first.null_order == OrderByNullType::NULLS_FIRST);
  return true;
}

bool TopN::PushdownGroupOrderBound(LogicalTopN& op) {
  auto aggregate = GroupLimitAggregate(op);
  if (!aggregate) {
    return PushdownDistinctOrderBound(op);
  }
  optional_idx leading;
  for (auto& node : op.orders) {
    const auto column = OrderColumn(op, *node.expression, *aggregate);
    if (!column.IsValid() || !GroupedAggregateData::SortKeysMatchValues(
                               node.expression->GetReturnType())) {
      return false;
    }
    if (!leading.IsValid()) {
      leading = column;
    }
  }
  const auto group = leading.GetIndex();
  if (group < aggregate->groups.size()) {
    auto& first = op.orders[0];
    auto& group_limit = aggregate->group_limit;
    group_limit.filter_column = group;
    group_limit.filter =
      PushGroupFilter(*aggregate, group, BoundComparison(first.type),
                      first.null_order == OrderByNullType::NULLS_FIRST);
  }
  return true;
}

std::shared_ptr<DynamicFilterData> TopN::PushDynamicFilterIntoScans(
  const std::vector<PushdownFilterTarget>& scans, const LogicalType& type,
  bool nulls_first, ExpressionType comparison_type) {
  if (scans.empty()) {
    // no pushdown targets
    return nullptr;
  }
  for (auto& target : scans) {
    auto& pushed_column = target.columns[0];
    if (pushed_column.mode != JoinFilterPushdownMode::RECONSTRUCT_EXPRESSION ||
        RuntimeFilterCastUtil::RuntimeFilterUsesTryCast(pushed_column) ||
        RuntimeFilterCastUtil::GetRuntimeFilterInputType(pushed_column, type) !=
          type) {
      // the pushed expression cannot be reconstructed on top of the raw scan
      // value in the sort key's type (e.g. a non-integral cast or a VARIANT in
      // between), or the cast chain is not order-preserving (an explicit
      // TRY_CAST, or a cast that can throw) - bail out
      return nullptr;
    }
  }
  // found pushdown targets! generate dynamic filters
  Value minimum_value = type.InternalType() == PhysicalType::VARCHAR
                          ? Value("")
                          : Value::MinimumValue(type);
  auto filter_data = std::make_shared<DynamicFilterData>(
    comparison_type, std::move(minimum_value));

  for (auto& target : scans) {
    auto& get = target.get;
    D_ASSERT(target.columns.size() == 1);
    auto& pushed_column = target.columns[0];
    auto col_binding = pushed_column.probe_column_index;

    // reconstruct the sort key on top of the raw scan column (an
    // order-preserving cast chain, possibly empty), and evaluate the dynamic
    // filter on the reconstructed value so the boundary constant - which is
    // built in the sort key's type - is compared against values in that same
    // type
    bool preserves_cast_errors = false;
    auto filter_input =
      RuntimeFilterCastUtil::CreateRuntimeFilterInputExpression(
        pushed_column, preserves_cast_errors);
    D_ASSERT(filter_input->GetReturnType() == type);
    D_ASSERT(!preserves_cast_errors);

    // create the actual dynamic filter
    auto pushed_expr =
      CreateDynamicFilterExpression(filter_data, type, filter_input->Copy());
    if (nulls_first) {
      // rows whose sort key evaluates to NULL must not be dropped by the
      // filter: with NULLS FIRST they can be part of the top-N
      auto or_filter = std::make_unique<BoundConjunctionExpression>(
        ExpressionType::CONJUNCTION_OR);
      auto is_null = ExpressionFilter::CreateNullCheckExpression(
        std::move(filter_input), ExpressionType::OPERATOR_IS_NULL);
      or_filter->GetChildrenMutable().push_back(std::move(is_null));
      or_filter->GetChildrenMutable().push_back(std::move(pushed_expr));
      pushed_expr = std::move(or_filter);
    }

    // push the filter into the table scan
    get.table_filters.PushFilter(
      col_binding.column_index,
      std::make_unique<ExpressionFilter>(CreateOptionalFilterExpression(
        std::move(pushed_expr), pushed_column.storage_type)));
  }
  return filter_data;
}

// Lift the TopN's child projection above the TopN so its computed expressions
// run on the K survivors instead of every input row. Only fires when every sort
// key is a plain passthrough (col-ref) output of the projection, so the TopN
// can sort the projection's child directly. The projection is handed to
// `projections` so the reconstruction loop rebuilds it above the TopN,
// alongside the ones it collected from between LIMIT and ORDER BY. Returns true
// if it lifted.
static bool LiftProjectionThroughTopN(
  LogicalTopN& topn,
  std::vector<std::unique_ptr<LogicalOperator>>& projections) {
  auto& proj = downCast<LogicalProjection>(*topn.children[0]);

  for (auto& order : topn.orders) {
    if (order.expression->GetExpressionType() !=
        ExpressionType::BOUND_COLUMN_REF) {
      return false;  // compound sort key -- cannot rebind onto the child
    }
    auto col = downCast<BoundColumnRefExpression>(*order.expression).Binding();
    if (col.table_index != proj.table_index ||
        proj.expressions[col.column_index]->GetExpressionType() !=
          ExpressionType::BOUND_COLUMN_REF) {
      return false;  // computed sort-key output -- would need to split the
                     // projection (#910)
    }
  }

  bool has_computed = false;
  for (auto& expr : proj.expressions) {
    if (expr->IsVolatile()) {
      return false;  // a volatile expr must not be evaluated fewer times
    }
    has_computed |=
      expr->GetExpressionType() != ExpressionType::BOUND_COLUMN_REF;
  }
  if (!has_computed) {
    return false;  // nothing to defer past the limit
  }

  // Sort on the projection's inputs directly (the col-refs the keys passed
  // through).
  for (auto& order : topn.orders) {
    auto col = downCast<BoundColumnRefExpression>(*order.expression)
                 .Binding()
                 .column_index;
    order.expression = proj.expressions[col]->Copy();
  }

  // The TopN's incoming projection_map (from the ORDER BY) lists the outputs
  // actually needed above it; trailing outputs it omits are the sort-only
  // passthroughs the binder appended for the ORDER BY (e.g. the raw score),
  // vestigial now that the sort reads the child directly. Drop them so no dead
  // column is materialized.
  if (!topn.projection_map.empty()) {
    idx_t keep = 0;
    for (auto& pi : topn.projection_map) {
      if (pi.GetIndex() + 1 > keep) {
        keep = pi.GetIndex() + 1;
      }
    }
    while (proj.expressions.size() > keep) {
      proj.expressions.pop_back();
    }
  }

  // projection_map forwards exactly the child columns the projection still
  // reads (the raw score stays here -- pos = score > 0 needs it as an input).
  auto child_bindings = proj.children[0]->GetColumnBindings();
  column_binding_set_t needed;
  for (auto& e : proj.expressions) {
    ExpressionIterator::VisitExpression<BoundColumnRefExpression>(
      *e,
      [&](const BoundColumnRefExpression& r) { needed.insert(r.Binding()); });
  }
  std::vector<ProjectionIndex> projection_map;
  for (idx_t i = 0; i < child_bindings.size(); i++) {
    if (needed.contains(child_bindings[i])) {
      projection_map.emplace_back(i);
    }
  }
  topn.projection_map = std::move(projection_map);

  // Detach the projection and let the reconstruction loop lift it above the
  // TopN.
  auto projection = std::move(topn.children[0]);
  topn.children[0] =
    std::move(projection->children[0]);  // TopN now reads the scan directly
  projections.push_back(std::move(projection));
  return true;
}

std::unique_ptr<LogicalOperator> TopN::Optimize(
  std::unique_ptr<LogicalOperator> op) {
  if (CanOptimize(*op, &context)) {
    std::vector<std::unique_ptr<LogicalOperator>> projections;

    // traverse operator tree and collect all projection nodes until we reach
    // the order by operator

    auto child = std::move(op->children[0]);
    // collect all projections until we get to the order by
    while (child->type == LogicalOperatorType::LOGICAL_PROJECTION) {
      D_ASSERT(!child->children.empty());
      auto tmp = std::move(child->children[0]);
      projections.push_back(std::move(child));
      child = std::move(tmp);
    }
    D_ASSERT(child->type == LogicalOperatorType::LOGICAL_ORDER_BY);
    auto& order_by = downCast<LogicalOrder>(*child);

    // Move order by operator into children of limit operator
    op->children[0] = std::move(child);

    auto& limit = downCast<LogicalLimit>(*op);
    auto limit_val = limit.limit_val.GetConstantValue();
    idx_t offset_val = 0;
    if (limit.offset_val.Type() == LimitNodeType::CONSTANT_VALUE) {
      offset_val = limit.offset_val.GetConstantValue();
    }
    auto topn = std::make_unique<LogicalTopN>(std::move(order_by.orders),
                                              limit_val, offset_val);
    topn->unpruned_offset = limit.unpruned_offset;
    topn->projection_map = std::move(order_by.projection_map);
    topn->AddChild(std::move(order_by.children[0]));
    auto cardinality = limit_val;
    if (topn->children[0]->has_estimated_cardinality &&
        topn->children[0]->estimated_cardinality < limit_val) {
      cardinality = topn->children[0]->estimated_cardinality;
    }
    topn->SetEstimatedCardinality(cardinality);
    op = std::move(topn);

    // Lift the TopN's child projection above it so its computed expressions
    // run on the K survivors, not every input row (the ORDER BY + LIMIT case
    // of what LimitPushdown already does for a bare LIMIT). It joins the
    // collected projections and is rebuilt above the TopN by the loop below.
    if (op->children[0]->type == LogicalOperatorType::LOGICAL_PROJECTION) {
      LiftProjectionThroughTopN(downCast<LogicalTopN>(*op), projections);
    }

    // reconstruct all projection nodes above limit operator
    while (!projections.empty()) {
      auto node = std::move(projections.back());
      node->children[0] = std::move(op);
      op = std::move(node);
      projections.pop_back();
    }
  }
  if (op->type == LogicalOperatorType::LOGICAL_TOP_N &&
      !PushdownGroupOrderBound(downCast<LogicalTopN>(*op))) {
    PushdownDynamicFilters(downCast<LogicalTopN>(*op));
  }
  if (op->type == LogicalOperatorType::LOGICAL_LIMIT) {
    PushdownGroupLimitFilter(downCast<LogicalLimit>(*op));
  }

  for (auto& child : op->children) {
    child = Optimize(std::move(child));
  }
  return op;
}

}  // namespace duckdb
