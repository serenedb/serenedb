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

#include "iresearch/optimizer/topn_window_elimination.hpp"

#include <absl/algorithm/container.h>
#include <absl/container/btree_set.h>
#include <absl/strings/str_cat.h>

#include <memory>

#include "iresearch/common/assert.hpp"
#include "iresearch/common/enums/expression_type.hpp"
#include "iresearch/common/enums/order_type.hpp"
#include "iresearch/common/helper.hpp"
#include "iresearch/common/stack_depth.hpp"
#include "iresearch/function/aggregate/minmax_n_helpers.hpp"
#include "iresearch/function/builtin_function_lookup.hpp"
#include "iresearch/function/function_binder.hpp"
#include "iresearch/optimizer/late_materialization_helper.hpp"
#include "iresearch/optimizer/optimizer.hpp"
#include "iresearch/planner/binder.hpp"
#include "iresearch/planner/expression/bound_aggregate_expression.hpp"
#include "iresearch/planner/expression/bound_cast_expression.hpp"
#include "iresearch/planner/expression/bound_comparison_expression.hpp"
#include "iresearch/planner/expression/bound_constant_expression.hpp"
#include "iresearch/planner/expression/bound_unnest_expression.hpp"
#include "iresearch/planner/expression/bound_window_expression.hpp"
#include "iresearch/planner/expression_nullability.hpp"
#include "iresearch/planner/logical_operator_repeatability.hpp"
#include "iresearch/planner/operator/logical_aggregate.hpp"
#include "iresearch/planner/operator/logical_comparison_join.hpp"
#include "iresearch/planner/operator/logical_filter.hpp"
#include "iresearch/planner/operator/logical_get.hpp"
#include "iresearch/planner/operator/logical_projection.hpp"
#include "iresearch/planner/operator/logical_unnest.hpp"
#include "iresearch/planner/operator/logical_window.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {
namespace {

TableIndex GetGroupIdx(const std::unique_ptr<LogicalOperator>& op) {
  if (op->type == LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY) {
    return downCast<LogicalAggregate>(*op).group_index;
  }
  if (op->type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
    return op->children[0]->GetTableIndex()[0];
  }
  return op->GetTableIndex()[0];
}

TableIndex GetAggregateIdx(const std::unique_ptr<LogicalOperator>& op) {
  if (op->type == LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY) {
    return downCast<LogicalAggregate>(*op).aggregate_index;
  }
  if (op->type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
    return op->children[0]->GetTableIndex()[0];
  }
  return op->GetTableIndex()[0];
}

LogicalType GetAggregateType(const std::unique_ptr<LogicalOperator>& op) {
  switch (op->type) {
    case LogicalOperatorType::LOGICAL_UNNEST: {
      const auto& logical_unnest = downCast<LogicalUnnest>(*op);
      const idx_t unnest_offset = logical_unnest.children[0]->types.size();
      return logical_unnest.types[unnest_offset];
    }
    case LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY: {
      const auto& logical_aggregate = downCast<LogicalAggregate>(*op);
      const idx_t aggregate_column_idx = logical_aggregate.groups.size();
      return logical_aggregate.types[aggregate_column_idx];
    }
    default: {
      throw InternalException(
        "Unnest or aggregate expected to extract aggregate type.");
    }
  }
}

std::vector<LogicalType> ExtractReturnTypes(
  const std::vector<std::unique_ptr<Expression>>& exprs) {
  std::vector<LogicalType> types;
  types.reserve(exprs.size());
  for (const auto& expr : exprs) {
    types.push_back(expr->GetReturnType());
  }
  return types;
}

bool BindingsReferenceRowNumber(const std::vector<ColumnBinding>& bindings,
                                const LogicalWindow& window) {
  for (const auto& binding : bindings) {
    if (binding.table_index == window.window_index) {
      return true;
    }
  }
  return false;
}

bool HasProjectionMaps(const LogicalOperator& op) {
  if (op.HasProjectionMap()) {
    return true;
  }
  for (const auto& child : op.children) {
    if (HasProjectionMaps(*child)) {
      return true;
    }
  }
  return false;
}

ColumnBinding GetRowNumberColumnBinding(
  const std::unique_ptr<LogicalOperator>& op) {
  switch (op->type) {
    case LogicalOperatorType::LOGICAL_UNNEST: {
      const auto column_bindings = op->GetColumnBindings();
      const idx_t row_number_offset = op->children[0]->types.size() + 1;
      D_ASSERT(op->types.size() == row_number_offset + 1);
      return column_bindings[row_number_offset];
    }
    case LogicalOperatorType::LOGICAL_PROJECTION: {
      const auto& projection = downCast<LogicalProjection>(*op);
      return {projection.table_index,
              ProjectionIndex(projection.types.size() - 1)};
    }
    case LogicalOperatorType::LOGICAL_COMPARISON_JOIN: {
      D_ASSERT(
        !downCast<LogicalComparisonJoin>(*op).right_projection_map.empty());
      const auto child_bindings = op->GetColumnBindings();
      return child_bindings[child_bindings.size() - 1];
    }
    default: {
      throw InternalException("Operator type not supported.");
    }
  }
}

struct LHSColumnInfo {
  std::string name;
  LogicalType type;
  ColumnBinding binding;
};

LHSColumnInfo GetLHSColumnInfo(const std::unique_ptr<LogicalOperator>& op,
                               idx_t column_id) {
  D_ASSERT(column_id < op->types.size());
  const auto bindings = op->GetColumnBindings();
  D_ASSERT(column_id < bindings.size());

  LHSColumnInfo result;
  result.type = op->types[column_id];
  result.binding = bindings[column_id];

  std::reference_wrapper<LogicalOperator> current_op = *op;
  auto get_binding = result.binding;

  if (op.get()->type != LogicalOperatorType::LOGICAL_GET) {
    D_ASSERT(op.get()->type == LogicalOperatorType::LOGICAL_PROJECTION);
    D_ASSERT(op.get()->expressions.size() > column_id &&
             op.get()->expressions[column_id]->GetExpressionType() ==
               ExpressionType::BOUND_COLUMN_REF);
    const auto& colref =
      downCast<BoundColumnRefExpression>(*op.get()->expressions[column_id]);
    get_binding = colref.Binding();
    current_op = *op.get()->children[0];
  }

  const auto& logical_get = downCast<LogicalGet>(current_op.get());
  D_ASSERT(get_binding.table_index == logical_get.table_index);
  D_ASSERT(get_binding.column_index < logical_get.GetColumnIds().size());
  const auto column_index =
    logical_get.GetColumnIds()[get_binding.column_index];
  result.name = logical_get.GetColumnName(column_index).GetIdentifierName();
  return result;
}

//! Late materialization recreates a payload by re-scanning the base table
//! column and re-applying a single default (strict) cast at the topmost
//! projection. That only reproduces the original value when the projection
//! expression is a plain column reference, optionally wrapped in a single
//! non-try cast. A value-transforming expression (e.g. parse_filename(col))
//! cannot be rebuilt that way. A try cast would be reconstructed as a strict
//! cast (losing its NULL semantics), and a deeper cast chain would lose its
//! intermediate conversions, so none of those shapes are eligible for late
//! materialization.
bool IsRecreatableByLateMaterialization(const Expression& expr) {
  if (expr.GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF) {
    return true;
  }
  if (BoundCastExpression::IsCast(expr) &&
      !BoundCastExpression::IsTryCast(
        downCast<BoundFunctionExpression>(expr))) {
    return BoundCastExpression::Child(downCast<BoundFunctionExpression>(expr))
             .GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF;
  }
  return false;
}

}  // namespace

TopNWindowElimination::TopNWindowElimination(
  ClientContext& context_p, Optimizer& optimizer,
  optional_ptr<column_binding_map_t<std::unique_ptr<BaseStatistics>>> stats_p)
  : context(context_p), optimizer(optimizer), stats(stats_p) {
  D_ASSERT(stats);
}

std::unique_ptr<LogicalOperator> TopNWindowElimination::Optimize(
  std::unique_ptr<LogicalOperator> op) {
  ColumnBindingReplacer replacer;
  op = OptimizeInternal(std::move(op), replacer);
  if (!replacer.replacement_bindings.empty()) {
    replacer.VisitOperator(*op);
  }
  return op;
}

std::unique_ptr<LogicalOperator> TopNWindowElimination::OptimizeInternal(
  std::unique_ptr<LogicalOperator> op, ColumnBindingReplacer& replacer) {
  StackDepth::Check();
  SplitLimitFilter(*op);
  if (!CanOptimize(*op)) {
    // Traverse through query plan to find grouped top-n pattern
    if (op->children.size() > 1) {
      // If an operator has multiple children, we do not want them to overwrite
      // each other's stop operator. Thus, first update only the column binding
      // in op, then set op as the new stop operator.
      for (idx_t i = 0; i < op->children.size(); i++) {
        ColumnBindingReplacer r2;
        LogicalOperatorVisitor::RewriteChild(
          *op, i, [&](std::unique_ptr<LogicalOperator>& child) {
            child = OptimizeInternal(std::move(child), r2);
          });

        if (!r2.replacement_bindings.empty()) {
          r2.VisitOperator(*op);
          replacer.replacement_bindings.insert(
            replacer.replacement_bindings.end(),
            r2.replacement_bindings.begin(), r2.replacement_bindings.end());
          replacer.stop_operator = op;
        }
      }
    } else if (!op->children.empty()) {
      LogicalOperatorVisitor::RewriteChild(
        *op, 0, [&](std::unique_ptr<LogicalOperator>& child) {
          child = OptimizeInternal(std::move(child), replacer);
        });
    }

    return op;
  }
  // We have made sure that this is an operator sequence of filter -> N optional
  // projections -> window
  auto& filter = downCast<LogicalFilter>(*op);
  std::reference_wrapper<LogicalOperator> child = *filter.children[0];
  while (child.get().type == LogicalOperatorType::LOGICAL_PROJECTION) {
    child = *child.get().children[0];
  }
  D_ASSERT(child.get().type == LogicalOperatorType::LOGICAL_WINDOW);
  auto& window = downCast<LogicalWindow>(child.get());

  // Optimize window children and propagate any changed bindings through the
  // owning plan
  ColumnBindingReplacer child_replacer;
  window.children[0] =
    OptimizeInternal(std::move(window.children[0]), child_replacer);
  if (!child_replacer.replacement_bindings.empty()) {
    child_replacer.VisitOperator(*op);
    replacer.replacement_bindings.insert(
      replacer.replacement_bindings.end(),
      child_replacer.replacement_bindings.begin(),
      child_replacer.replacement_bindings.end());
  }
  child = *filter.children[0];

  // Get bindings and types from filter to use in top-most operator later
  const auto topmost_bindings = filter.GetColumnBindings();
  const auto topmost_types = filter.types;
  std::vector<ColumnBinding> new_bindings;
  if (!TraverseProjectionBindings(topmost_bindings, child, new_bindings)) {
    return op;
  }

  D_ASSERT(child.get().type == LogicalOperatorType::LOGICAL_WINDOW);
  const TableIndex window_idx = window.window_index;

  // Map the input column offsets of the group columns to the output offset if
  // there are projections on the group We use an ordered map here because we
  // need to iterate over them in order later
  std::map<idx_t, idx_t> group_projection_idxs;
  auto aggregate_payload =
    GenerateAggregatePayload(new_bindings, window, group_projection_idxs);
  auto params =
    ExtractOptimizerParameters(window, filter, new_bindings, aggregate_payload);

  std::unique_ptr<LogicalOperator> late_mat_lhs = nullptr;
  if (params.payload_type == TopNPayloadType::STRUCT_PACK) {
    // Try circumventing struct-packing with late materialization
    late_mat_lhs =
      TryPrepareLateMaterialization(window, aggregate_payload, params);
    if (late_mat_lhs && aggregate_payload.size() == 1) {
      params.payload_type = TopNPayloadType::SINGLE_COLUMN;
    }
  }
  const bool used_late_materialization = late_mat_lhs != nullptr;

  op = CreateAggregateOperator(window, std::move(aggregate_payload), params);
  op = TryCreateUnnestOperator(std::move(op), params);
  op = CreateProjectionOperator(std::move(op), params, group_projection_idxs);

  D_ASSERT(op->type != LogicalOperatorType::LOGICAL_UNNEST);

  if (used_late_materialization) {
    op = ConstructJoin(std::move(late_mat_lhs), std::move(op),
                       group_projection_idxs.size(), params);
  }

  op = UpdateTopmostBindings(window_idx, std::move(op), topmost_types,
                             group_projection_idxs, topmost_bindings,
                             new_bindings, replacer, params);

  replacer.stop_operator = op.get();

  // Preserve the post-rewrite pruning used before late-materialized INNER
  // reconstruction was introduced. A plan with active positional projection
  // maps cannot safely be pruned a second time if a selected binding
  // disappears.
  if (!used_late_materialization && !HasExternalCTEReferences(*op) &&
      !HasProjectionMaps(*op)) {
    RemoveUnusedColumns unused_optimizer(optimizer);
    unused_optimizer.VisitOperator(op);
  }

  return std::unique_ptr<LogicalOperator>(std::move(op));
}

std::unique_ptr<Expression> TopNWindowElimination::CreateAggregateExpression(
  std::vector<std::unique_ptr<Expression>> aggregate_params,
  const bool requires_arg,
  const TopNWindowEliminationParameters& params) const {
  FunctionBinder function_binder(context);

  // If the value column can be null, we must use the nulls_last function to
  // follow null ordering semantics
  const bool change_to_arg =
    !requires_arg && params.can_be_null && params.limit > 1;
  if (change_to_arg) {
    // Copy value as argument
    aggregate_params.insert(aggregate_params.begin() + 1,
                            aggregate_params[0]->Copy());
  }

  D_ASSERT(params.order_type == OrderType::ASCENDING ||
           params.order_type == OrderType::DESCENDING);
  const bool uses_arg = requires_arg || change_to_arg;
  const Identifier fun_name(
    absl::StrCat(uses_arg ? "arg_" : "",
                 params.order_type == OrderType::ASCENDING ? "min" : "max",
                 params.can_be_null && uses_arg ? "_nulls_last" : ""));

  auto fun = GetBuiltinAggregateFunction(context, fun_name,
                                         ExtractReturnTypes(aggregate_params));
  return function_binder.BindAggregateFunction(std::move(fun),
                                               std::move(aggregate_params));
}

std::unique_ptr<LogicalOperator> TopNWindowElimination::CreateAggregateOperator(
  LogicalWindow& window, std::vector<std::unique_ptr<Expression>> args,
  const TopNWindowEliminationParameters& params) const {
  auto& window_expr = downCast<BoundWindowExpression>(*window.expressions[0]);
  D_ASSERT(window_expr.OrderBy().size() == 1);

  std::vector<std::unique_ptr<Expression>> aggregate_params;
  aggregate_params.reserve(3);

  const bool use_arg = !args.empty();
  if (args.size() == 1) {
    aggregate_params.push_back(std::move(args[0]));
  } else if (args.size() > 1) {
    // For more than one arg, we must use struct pack
    aggregate_params.push_back(
      BindBuiltinScalarFunction(context, "struct_pack", std::move(args)));
  }

  aggregate_params.push_back(
    std::move(window_expr.OrderByMutable()[0].expression));
  if (params.limit > 1) {
    aggregate_params.push_back(std::move(
      std::make_unique<BoundConstantExpression>(Value::BIGINT(params.limit))));
  }

  auto aggregate_expr =
    CreateAggregateExpression(std::move(aggregate_params), use_arg, params);

  std::vector<std::unique_ptr<Expression>> select_list;
  select_list.push_back(std::move(aggregate_expr));

  auto aggregate = std::make_unique<LogicalAggregate>(
    optimizer.binder.GenerateTableIndex(),
    optimizer.binder.GenerateTableIndex(), std::move(select_list));
  aggregate->groupings_index = optimizer.binder.GenerateTableIndex();
  aggregate->groups = std::move(window_expr.PartitionsMutable());
  if (aggregate->groups.empty() && params.limit == 1) {
    // A constant group preserves the window's empty-input behavior.
    aggregate->groups.push_back(
      std::make_unique<BoundConstantExpression>(Value::BOOLEAN(true)));
  }
  aggregate->children.push_back(std::move(window.children[0]));
  aggregate->ResolveOperatorTypes();

  // Add group statistics to allow for perfect hash aggregation if applicable.
  // The partition statistics describe the window input, i.e. exactly what this
  // aggregate reads. The global statistics map cannot be used here: its entries
  // are narrowed by operators above the window.
  auto& partitions_stats = window_expr.PartitionsStats();
  aggregate->group_stats.resize(aggregate->groups.size());
  for (idx_t i = 0;
       i < std::min<idx_t>(aggregate->groups.size(), partitions_stats.size());
       i++) {
    if (!partitions_stats[i]) {
      continue;
    }
    aggregate->group_stats[i] = partitions_stats[i]->ToUnique();
  }

  return std::unique_ptr<LogicalOperator>(std::move(aggregate));
}

std::unique_ptr<Expression> TopNWindowElimination::CreateRowNumberGenerator(
  std::unique_ptr<Expression> aggregate_column_ref) const {
  // Create unnest(generate_series(1, array_length(column_ref, 1))) function to
  // generate row ids array_length
  std::vector<std::unique_ptr<Expression>> array_length_exprs;
  array_length_exprs.push_back(std::move(aggregate_column_ref));
  array_length_exprs.push_back(std::make_unique<BoundConstantExpression>(1));
  auto bound_array_length_fun = BindBuiltinScalarFunction(
    context, "array_length", std::move(array_length_exprs));

  // generate_series
  std::vector<std::unique_ptr<Expression>> generate_series_exprs;
  generate_series_exprs.push_back(std::make_unique<BoundConstantExpression>(1));
  generate_series_exprs.push_back(std::move(bound_array_length_fun));
  auto bound_generate_series_fun = BindBuiltinScalarFunction(
    context, "generate_series", std::move(generate_series_exprs));

  // unnest
  auto unnest_row_number_expr =
    std::make_unique<BoundUnnestExpression>(LogicalType::BIGINT);
  unnest_row_number_expr->SetAlias("row_number");
  unnest_row_number_expr->ChildMutable() = std::move(bound_generate_series_fun);

  return std::unique_ptr<Expression>(std::move(unnest_row_number_expr));
}

std::unique_ptr<LogicalOperator> TopNWindowElimination::TryCreateUnnestOperator(
  std::unique_ptr<LogicalOperator> op,
  const TopNWindowEliminationParameters& params) const {
  D_ASSERT(op->type == LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY);

  auto& logical_aggregate = downCast<LogicalAggregate>(*op);
  const idx_t aggregate_column_idx = logical_aggregate.groups.size();
  LogicalType aggregate_type = logical_aggregate.types[aggregate_column_idx];

  if (params.limit <= 1) {
    // LIMIT 1 -> we do not need to unnest
    return op;
  }

  // Create unnest expression for aggregate args
  const auto aggregate_bindings = logical_aggregate.GetColumnBindings();
  auto aggregate_column_ref = std::make_unique<BoundColumnRefExpression>(
    aggregate_type, aggregate_bindings[aggregate_column_idx]);

  std::vector<std::unique_ptr<Expression>> unnest_exprs;

  auto unnest_aggregate = std::make_unique<BoundUnnestExpression>(
    ListType::GetChildType(aggregate_type));
  unnest_aggregate->ChildMutable() = aggregate_column_ref->Copy();
  unnest_exprs.push_back(std::move(unnest_aggregate));

  if (params.include_row_number) {
    // Create row number expression
    unnest_exprs.push_back(
      CreateRowNumberGenerator(std::move(aggregate_column_ref)));
  }

  auto unnest =
    std::make_unique<LogicalUnnest>(optimizer.binder.GenerateTableIndex());
  unnest->expressions = std::move(unnest_exprs);
  unnest->children.push_back(std::move(op));
  unnest->ResolveOperatorTypes();

  return std::unique_ptr<LogicalOperator>(std::move(unnest));
}

void TopNWindowElimination::AddStructExtractExprs(
  std::vector<std::unique_ptr<Expression>>& exprs,
  const LogicalType& struct_type,
  const std::unique_ptr<BoundColumnRefExpression>& aggregate_column_ref) const {
  FunctionBinder function_binder(context);
  // resolved once - the same overload binds for every field of the struct
  auto struct_extract_fun = GetBuiltinScalarFunction(
    context, "struct_extract", {struct_type, LogicalType::VARCHAR});

  const auto& child_types = StructType::GetChildTypes(struct_type);
  for (idx_t i = 0; i < child_types.size(); i++) {
    const auto& alias = child_types[i].first;

    std::vector<std::unique_ptr<Expression>> fun_args(2);
    fun_args[0] = aggregate_column_ref->Copy();
    fun_args[1] = std::make_unique<BoundConstantExpression>(alias);

    auto bound_function = function_binder.BindScalarFunction(
      struct_extract_fun, std::move(fun_args));
    bound_function->SetAlias(alias);
    exprs.push_back(std::move(bound_function));
  }
}

std::unique_ptr<LogicalOperator>
TopNWindowElimination::CreateProjectionOperator(
  std::unique_ptr<LogicalOperator> op,
  const TopNWindowEliminationParameters& params,
  const std::map<idx_t, idx_t>& group_idxs) const {
  const auto aggregate_type = GetAggregateType(op);
  const TableIndex aggregate_table_idx = GetAggregateIdx(op);
  const auto op_column_bindings = op->GetColumnBindings();

  std::vector<std::unique_ptr<Expression>> proj_exprs;
  // Only project necessary group columns, but in the same order as they appear
  // in the aggregate operator. For that, we need the group_idxs ordered by
  // value.
  absl::btree_set<idx_t> ordered_group_projection_idxs;
  for (const auto& group_idx : group_idxs) {
    ordered_group_projection_idxs.insert(group_idx.second);
  }

  for (const idx_t group_projection_idx : ordered_group_projection_idxs) {
    proj_exprs.push_back(std::make_unique<BoundColumnRefExpression>(
      op->types[group_projection_idx],
      op_column_bindings[group_projection_idx]));
  }

  auto aggregate_column_ref = std::make_unique<BoundColumnRefExpression>(
    aggregate_type, ColumnBinding(aggregate_table_idx, ProjectionIndex(0)));

  if (params.payload_type == TopNPayloadType::STRUCT_PACK) {
    AddStructExtractExprs(proj_exprs, aggregate_type, aggregate_column_ref);
  } else {
    // No need for struct_unpack! Just reference the aggregate column
    proj_exprs.push_back(std::move(aggregate_column_ref));
  }

  if (params.include_row_number) {
    // If aggregate (i.e., limit 1): constant, if unnest: expect there to be a
    // second column
    if (op->type == LogicalOperatorType::LOGICAL_UNNEST) {
      auto row_number_column_binding = GetRowNumberColumnBinding(op);
      proj_exprs.push_back(std::make_unique<BoundColumnRefExpression>(
        "row_number", LogicalType::BIGINT, row_number_column_binding));
    } else {
      proj_exprs.push_back(
        std::make_unique<BoundConstantExpression>(Value::BIGINT(1)));
    }
  }

  auto logical_projection = std::make_unique<LogicalProjection>(
    optimizer.binder.GenerateTableIndex(), std::move(proj_exprs));
  logical_projection->children.push_back(std::move(op));
  logical_projection->ResolveOperatorTypes();

  return std::unique_ptr<LogicalOperator>(std::move(logical_projection));
}

void TopNWindowElimination::SplitLimitFilter(LogicalOperator& op) {
  if (op.type != LogicalOperatorType::LOGICAL_FILTER) {
    return;
  }
  auto& input = op.children[0];
  while (input->type == LogicalOperatorType::LOGICAL_FILTER &&
         input->expressions.empty() && !input->HasProjectionMap()) {
    input = std::move(input->children[0]);
  }
  downCast<LogicalFilter>(op).SplitPredicates();
  if (op.expressions.size() < 2) {
    return;
  }
  auto limit = std::make_unique<LogicalFilter>();
  limit->children.push_back(std::move(op.children[0]));
  const auto bound =
    absl::c_find_if(op.expressions, [&](std::unique_ptr<Expression>& expr) {
      limit->expressions.clear();
      limit->expressions.push_back(std::move(expr));
      const bool is_bound = CanOptimize(*limit);
      if (!is_bound) {
        expr = std::move(limit->expressions[0]);
      }
      return is_bound;
    });
  if (bound == op.expressions.end()) {
    op.children[0] = std::move(limit->children[0]);
    return;
  }
  op.expressions.erase(bound);
  limit->ResolveOperatorTypes();
  op.children[0] = std::move(limit);
}

bool TopNWindowElimination::CanOptimize(LogicalOperator& op) {
  if (op.type != LogicalOperatorType::LOGICAL_FILTER) {
    return false;
  }

  const auto& filter = downCast<LogicalFilter>(op);
  if (filter.expressions.size() != 1) {
    return false;
  }

  const auto comparison = filter.expressions[0]->GetExpressionType();
  switch (comparison) {
    case ExpressionType::COMPARE_LESSTHANOREQUALTO:
    case ExpressionType::COMPARE_LESSTHAN:
    case ExpressionType::COMPARE_EQUAL:
      break;
    default:
      return false;
  }

  auto& filter_comparison =
    downCast<BoundFunctionExpression>(*filter.expressions[0]);
  auto& right = BoundComparisonExpression::Right(filter_comparison);
  if (right.GetExpressionType() != ExpressionType::VALUE_CONSTANT) {
    return false;
  }
  auto& filter_value = downCast<BoundConstantExpression>(right);
  if (filter_value.GetValue().type() != LogicalType::BIGINT) {
    return false;
  }
  if (filter_value.GetValue().IsNull()) {
    return false;
  }

  const auto bigint_value = filter_value.GetValue().GetValue<int64_t>();
  switch (comparison) {
    case ExpressionType::COMPARE_LESSTHANOREQUALTO:
      if (bigint_value < 1) {
        return false;
      }
      if (bigint_value >= MIN_MAX_N_MAX_VALUE) {
        // The rewrite passes the limit as the n value to the
        // min/max/arg_min/arg_max "n" aggregates, which require n <
        // MIN_MAX_N_MAX_VALUE. Fall back to the regular window plan for larger
        // limits.
        return false;
      }
      break;
    case ExpressionType::COMPARE_LESSTHAN:
      if (bigint_value < 2) {
        return false;
      }
      if (bigint_value - 1 >= MIN_MAX_N_MAX_VALUE) {
        return false;
      }
      break;
    case ExpressionType::COMPARE_EQUAL:
      // TODO: Handle other values
      if (bigint_value != 1) {
        return false;
      }
      break;
    default:
      return false;
  }

  auto& left = BoundComparisonExpression::LeftMutable(filter_comparison);
  if (left->GetExpressionType() != ExpressionType::BOUND_COLUMN_REF) {
    return false;
  }
  VisitExpression(&left);

  std::reference_wrapper<LogicalOperator> child = *filter.children[0];
  while (child.get().type == LogicalOperatorType::LOGICAL_PROJECTION) {
    auto& projection = downCast<LogicalProjection>(child.get());
    if (column_references.size() != 1) {
      column_references.clear();
      return false;
    }

    const auto current_column_ref = column_references.begin()->first;
    column_references.clear();
    D_ASSERT(current_column_ref.table_index == projection.table_index);
    VisitExpression(&projection.expressions[current_column_ref.column_index]);

    child = *child.get().children[0];
  }

  if (column_references.size() != 1) {
    column_references.clear();
    return false;
  }
  const auto filter_col_idx = column_references.begin()->first.table_index;
  column_references.clear();

  if (child.get().type != LogicalOperatorType::LOGICAL_WINDOW) {
    return false;
  }
  const auto& window = downCast<LogicalWindow>(child.get());
  if (window.window_index != filter_col_idx) {
    return false;
  }
  const auto& first_window_expr =
    downCast<BoundWindowExpression>(*window.expressions[0]);
  for (auto& partition : first_window_expr.Partitions()) {
    if (partition->GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF) {
      return false;
    }
  }
  if (window.expressions.size() != 1) {
    for (idx_t i = 1; i < window.expressions.size(); ++i) {
      if (!window.expressions[i]->Equals(first_window_expr)) {
        return false;
      }
    }
  }
  if (window.expressions[0]->GetExpressionType() !=
      ExpressionType::WINDOW_ROW_NUMBER) {
    return false;
  }
  auto& window_expr = downCast<BoundWindowExpression>(*window.expressions[0]);

  if (!window_expr.ArgOrders().empty()) {
    return false;
  }
  if (window_expr.OrderBy().size() != 1) {
    return false;
  }
  if (window_expr.OrderBy()[0].type != OrderType::DESCENDING &&
      window_expr.OrderBy()[0].type != OrderType::ASCENDING) {
    return false;
  }
  if (window_expr.OrderBy()[0].null_order != OrderByNullType::NULLS_LAST) {
    return false;
  }

  // We have found a grouped top-n window construct!
  return true;
}

std::vector<std::unique_ptr<Expression>>
TopNWindowElimination::GenerateAggregatePayload(
  const std::vector<ColumnBinding>& bindings, const LogicalWindow& window,
  std::map<idx_t, idx_t>& group_idxs) {
  std::vector<std::unique_ptr<Expression>> aggregate_args;
  aggregate_args.reserve(bindings.size());

  window.children[0]->ResolveOperatorTypes();
  const auto& window_child_types = window.children[0]->types;
  const auto window_child_bindings = window.children[0]->GetColumnBindings();
  auto& window_expr = downCast<BoundWindowExpression>(*window.expressions[0]);

  // Remember order of group columns to recreate that order in new bindings
  // later
  column_binding_map_t<idx_t> group_bindings;
  for (idx_t i = 0; i < window_expr.PartitionsMutable().size(); i++) {
    auto& expr = window_expr.PartitionsMutable()[i];
    VisitExpression(&expr);
    group_bindings[column_references.begin()->first] = i;
    column_references.clear();
  }

  for (idx_t i = 0; i < bindings.size(); i++) {
    const auto& binding = bindings[i];
    const auto group_binding = group_bindings.find(binding);
    if (group_binding != group_bindings.end()) {
      group_idxs[i] = group_binding->second;
      continue;
    }
    if (binding.table_index == window.window_index) {
      continue;
    }

    auto column_id = binding.ToString();
    if (window.children[0]->type == LogicalOperatorType::LOGICAL_PROJECTION) {
      // The column index points to the correct column binding
      aggregate_args.push_back(std::make_unique<BoundColumnRefExpression>(
        Identifier(column_id), window_child_types[binding.column_index],
        binding));
    } else {
      // The child operator could have multiple or no table indexes. Therefore,
      // we must find the right type first
      const auto child_column_idx =
        static_cast<idx_t>(absl::c_find(window_child_bindings, binding) -
                           window_child_bindings.begin());
      aggregate_args.push_back(std::make_unique<BoundColumnRefExpression>(
        Identifier(column_id), window_child_types[child_column_idx], binding));
    }
  }

  if (aggregate_args.size() == 1) {
    // If we only project the aggregate value itself, we do not need it as an
    // arg
    VisitExpression(&window_expr.OrderByMutable()[0].expression);
    if (column_references.size() != 1) {
      column_references.clear();
      return aggregate_args;
    }
    const auto aggregate_value_binding = column_references.begin()->first;
    column_references.clear();

    if (window_expr.OrderBy()[0].expression->GetExpressionType() ==
          ExpressionType::BOUND_COLUMN_REF &&
        downCast<BoundColumnRefExpression>(*aggregate_args[0]).Binding() ==
          aggregate_value_binding) {
      return {};
    }
  }

  return aggregate_args;
}

bool TopNWindowElimination::TraverseProjectionBindings(
  const std::vector<ColumnBinding>& old_bindings,
  std::reference_wrapper<LogicalOperator>& op,
  std::vector<ColumnBinding>& new_bindings) {
  new_bindings = old_bindings;

  // Traverse child projections to retrieve projections on window output
  while (op.get().type == LogicalOperatorType::LOGICAL_PROJECTION) {
    auto& projection = downCast<LogicalProjection>(op.get());

    for (idx_t i = 0; i < new_bindings.size(); i++) {
      auto& new_binding = new_bindings[i];
      D_ASSERT(new_binding.table_index == projection.table_index);
      VisitExpression(&projection.expressions[new_binding.column_index]);
      if (column_references.size() != 1) {
        column_references.clear();
        return false;
      }
      new_binding = column_references.begin()->first;
      column_references.clear();
    }
    op = *op.get().children[0];
  }

  return true;
}

class ColumnBindingTyper : public LogicalOperatorVisitor {
 public:
  explicit ColumnBindingTyper(const std::vector<ColumnBinding>& bindings)
    : bindings(bindings) {
    types.resize(bindings.size());
  }

  void VisitOperator(LogicalOperator& op) override {
    for (const auto& table_index : op.GetTableIndex()) {
      for (idx_t i = 0; i < bindings.size(); ++i) {
        const auto& binding = bindings[i];
        if (binding.table_index == table_index) {
          types[i] = op.types[binding.column_index];
        }
      }
    }

    LogicalOperatorVisitor::VisitOperator(op);
  }

  const std::vector<ColumnBinding>& bindings;
  std::vector<LogicalType> types;
};

std::unique_ptr<LogicalOperator> TopNWindowElimination::UpdateTopmostBindings(
  TableIndex window_idx, std::unique_ptr<LogicalOperator> op,
  const std::vector<LogicalType>& types,
  const std::map<idx_t, idx_t>& group_idxs,
  const std::vector<ColumnBinding>& topmost_bindings,
  std::vector<ColumnBinding>& new_bindings, ColumnBindingReplacer& replacer,
  const TopNWindowEliminationParameters& params) {
  // The top-most operator's column order is:
  // [projected groups][aggregate args/value][row number]
  // Now set the new bindings according to this order and remember replacements
  // in replacer
  D_ASSERT(topmost_bindings.size() == new_bindings.size());
  std::set<idx_t> row_id_binding_idxs;

  const TableIndex group_table_idx = GetGroupIdx(op);
  const TableIndex aggregate_table_idx = GetAggregateIdx(op);

  // Project the group columns
  const auto compact_group_columns = group_table_idx == aggregate_table_idx;
  std::map<idx_t, idx_t> compact_group_projection_idxs;
  if (compact_group_columns) {
    absl::btree_set<idx_t> ordered_group_projection_idxs;
    for (const auto& group_idx : group_idxs) {
      ordered_group_projection_idxs.insert(group_idx.second);
    }
    idx_t compact_idx = 0;
    for (const auto group_projection_idx : ordered_group_projection_idxs) {
      compact_group_projection_idxs[group_projection_idx] = compact_idx++;
    }
  }
  idx_t current_column_idx = 0;
  for (auto group_idx : group_idxs) {
    const auto group_referencing_idx = group_idx.first;
    const auto column_idx =
      (compact_group_columns &&
       op->type != LogicalOperatorType::LOGICAL_COMPARISON_JOIN)
        ? compact_group_projection_idxs[group_idx.second]
        : group_idx.second;
    new_bindings[group_referencing_idx].table_index = group_table_idx;
    new_bindings[group_referencing_idx].column_index =
      ProjectionIndex(column_idx);

    current_column_idx++;
  }

  if (!compact_group_columns) {
    // If the topmost operator is an aggregate, the table indexes are different,
    // and we start back from 0
    current_column_idx = 0;
  }
  if (op->type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
    // The late-materialized LHS contains the semantic partitions, not synthetic
    // aggregate groups.
    current_column_idx = params.partition_count;
  }

  // Project the args/value
  for (idx_t i = 0; i < new_bindings.size(); i++) {
    auto& binding = new_bindings[i];
    if (group_idxs.find(i) != group_idxs.end()) {
      continue;
    }
    if (binding.table_index == window_idx) {
      row_id_binding_idxs.insert(i);
      continue;
    }
    binding.column_index = ProjectionIndex(current_column_idx++);
    binding.table_index = aggregate_table_idx;
  }

  // Project the row number
  for (const auto row_id_binding_idx : row_id_binding_idxs) {
    // Let all projections on row id point to the last output column
    auto& binding = new_bindings[row_id_binding_idx];
    binding = GetRowNumberColumnBinding(op);
  }

  // If we are inside a SET operator, then replacing bindings is insufficient
  // because the set operators assume that all the inputs have the same schema.
  // To fix this, we have to inject another projection using the new bindings.
  replacer.replacement_bindings.reserve(new_bindings.size());
  ColumnBindingTyper original(new_bindings);
  original.VisitOperator(*op);
  const auto proj_table = optimizer.binder.GenerateTableIndex();
  std::vector<std::unique_ptr<Expression>> proj_exprs;
  for (idx_t i = 0; i < topmost_bindings.size(); ++i) {
    auto& new_binding = new_bindings[i];
    std::unique_ptr<Expression> proj_expr =
      std::make_unique<BoundColumnRefExpression>(original.types[i],
                                                 new_binding);
    if (original.types[i] != types[i]) {
      proj_expr = BoundCastExpression::AddDefaultCastToType(
        std::move(proj_expr), types[i]);
    }
    proj_exprs.emplace_back(std::move(proj_expr));
    new_binding.table_index = proj_table;
    new_binding.column_index = ProjectionIndex(i);
    replacer.replacement_bindings.emplace_back(topmost_bindings[i],
                                               new_binding);
  }

  auto set_projection =
    std::make_unique<LogicalProjection>(proj_table, std::move(proj_exprs));
  set_projection->children.push_back(std::move(op));
  set_projection->ResolveOperatorTypes();

  return std::unique_ptr<LogicalOperator>(std::move(set_projection));
}

TopNWindowEliminationParameters
TopNWindowElimination::ExtractOptimizerParameters(
  const LogicalWindow& window, const LogicalFilter& filter,
  const std::vector<ColumnBinding>& bindings,
  std::vector<std::unique_ptr<Expression>>& aggregate_payload) {
  TopNWindowEliminationParameters params;

  auto& filter_expr = downCast<BoundFunctionExpression>(*filter.expressions[0]);
  auto& limit_expr = BoundComparisonExpression::Right(filter_expr);
  params.limit = downCast<BoundConstantExpression>(limit_expr)
                   .GetValue()
                   .GetValue<int64_t>();
  if (filter_expr.GetExpressionType() == ExpressionType::COMPARE_LESSTHAN) {
    --params.limit;
  }
  params.include_row_number = BindingsReferenceRowNumber(bindings, window);
  params.payload_type = aggregate_payload.size() > 1
                          ? TopNPayloadType::STRUCT_PACK
                          : TopNPayloadType::SINGLE_COLUMN;
  auto& window_expr = downCast<BoundWindowExpression>(*window.expressions[0]);
  params.partition_count = window_expr.Partitions().size();
  params.order_type = window_expr.OrderBy()[0].type;

  VisitExpression(&window_expr.OrderByMutable()[0].expression);
  if (params.payload_type == TopNPayloadType::SINGLE_COLUMN &&
      !aggregate_payload.empty()) {
    VisitExpression(&aggregate_payload[0]);
  }
  NotNullExpressionAnalyzer analyzer(context);
  for (const auto& column_ref : column_references) {
    const auto& column_stats = stats->find(column_ref.first);
    if ((column_stats == stats->end() || column_stats->second->CanHaveNull()) &&
        (column_ref.second.bindings.empty() ||
         !analyzer.IsNotNull(*window.children[0],
                             column_ref.second.bindings.front()))) {
      params.can_be_null = true;
      break;
    }
  }
  // A compound ORDER BY expression (NULLIF, arithmetic, cast, ...) can produce
  // NULLs even when its input columns are non-null. Only a direct column
  // reference inherits the column's known nullability, so treat a
  // non-column-reference as potentially null to keep the nulls-last aggregate
  // variant.
  if (window_expr.OrderBy()[0].expression->GetExpressionType() !=
      ExpressionType::BOUND_COLUMN_REF) {
    params.can_be_null = true;
  }
  column_references.clear();

  return params;
}

bool TopNWindowElimination::ExtractSingleBinding(
  std::unique_ptr<Expression>* expr, ColumnBinding& binding,
  const bool require_direct_column_ref) {
  if (require_direct_column_ref &&
      expr->get()->GetExpressionType() != ExpressionType::BOUND_COLUMN_REF) {
    return false;
  }
  VisitExpression(expr);
  if (column_references.size() != 1) {
    column_references.clear();
    return false;
  }
  binding = column_references.begin()->first;
  column_references.clear();
  return true;
}

bool TopNWindowElimination::CanUseLateMaterialization(
  const LogicalWindow& window, std::vector<std::unique_ptr<Expression>>& args,
  std::vector<ProjectionIndex>& lhs_projections,
  std::vector<std::reference_wrapper<LogicalOperator>>& stack,
  TopNWindowEliminationParameters& params) {
  auto& window_expr = downCast<BoundWindowExpression>(*window.expressions[0]);
  std::vector<ColumnBinding> projections(window_expr.Partitions().size() +
                                         args.size());

  // Build a projection list for an LHS table scan to recreate the column order
  // of an aggregate with struct packing
  for (idx_t i = 0; i < window_expr.PartitionsMutable().size(); i++) {
    auto& partition = window_expr.PartitionsMutable()[i];
    if (!ExtractSingleBinding(&partition, projections[i])) {
      return false;
    }
  }
  for (idx_t i = 0; i < args.size(); i++) {
    auto& arg = args[i];
    if (!ExtractSingleBinding(
          &arg, projections[window_expr.Partitions().size() + i])) {
      return false;
    }
  }

  std::reference_wrapper<LogicalOperator> op = *window.children[0];

  // Traverse projections to a single table scan
  while (!op.get().children.empty()) {
    stack.push_back(op);
    switch (op.get().type) {
      case LogicalOperatorType::LOGICAL_PROJECTION: {
        auto& projection = downCast<LogicalProjection>(op.get());
        for (idx_t i = 0; i < projections.size(); i++) {
          if (projection.table_index != projections[i].table_index) {
            return false;
          }
          const idx_t projection_idx = projections[i].column_index;
          if (projection_idx >= projection.expressions.size()) {
            return false;
          }
          if (!IsRecreatableByLateMaterialization(
                *projection.expressions[projection_idx])) {
            // The projected value is derived through a value-transforming
            // expression that the rowid semi-join cannot reconstruct. Fall back
            // to carrying the computed value through the aggregate instead.
            return false;
          }
          if (!ExtractSingleBinding(&projection.expressions[projection_idx],
                                    projections[i])) {
            return false;
          }
        }
        op = *op.get().children[0];
        break;
      }
      case LogicalOperatorType::LOGICAL_FILTER: {
        op = *op.get().children[0];
        break;
      }
      case LogicalOperatorType::LOGICAL_COMPARISON_JOIN: {
        auto& join = downCast<LogicalComparisonJoin>(op.get());
        if (join.join_type != JoinType::INNER &&
            join.join_type != JoinType::SEMI &&
            join.join_type != JoinType::ANTI) {
          return false;
        }
        if (join.join_type == JoinType::INNER) {
          // An inner join can produce the same base-table row more than once.
          // The selected row IDs must then be joined back using an inner join
          // to preserve their multiplicity.
          params.row_ids_may_have_duplicates = true;
        }

        // If there is a join, we only allow late materialization if the
        // projected output stems from a single table. However, we allow
        // replacing references to join columns as they are equal to the other
        // side by condition.
        column_binding_map_t<ColumnBinding> replaceable_bindings;
        for (auto& condition : join.conditions) {
          // A condition that is not a left/right comparison has no bindings to
          // replace
          if (!condition.IsComparison()) {
            continue;
          }
          if (condition.GetComparisonType() != ExpressionType::COMPARE_EQUAL) {
            return false;
          }
          ColumnBinding left_binding;
          if (!ExtractSingleBinding(&condition.LeftReference(), left_binding,
                                    true)) {
            return false;
          }
          ColumnBinding right_binding;
          if (!ExtractSingleBinding(&condition.RightReference(), right_binding,
                                    true)) {
            return false;
          }

          replaceable_bindings[left_binding] = right_binding;
          replaceable_bindings[right_binding] = left_binding;
        }

        auto left_column_bindings = join.children[0]->GetColumnBindings();
        auto right_column_bindings = join.children[1]->GetColumnBindings();
        auto lidxs = join.children[0]->GetTableIndex();
        auto ridxs = join.children[1]->GetTableIndex();
        if (lidxs.size() != 1 || ridxs.size() != 1) {
          return false;
        }
        auto left_idx = lidxs[0];
        auto right_idx = ridxs[0];

        bool all_left_replaceable = true;
        bool all_right_replaceable = true;
        for (idx_t i = 0; i < projections.size(); i++) {
          const auto& projection = projections[i];
          if (projection.table_index != left_idx &&
              projection.table_index != right_idx) {
            return false;
          }
          if (projection.table_index == left_idx &&
              projection.column_index >= left_column_bindings.size()) {
            return false;
          }
          if (projection.table_index == right_idx &&
              projection.column_index >= right_column_bindings.size()) {
            return false;
          }
          auto& column_binding =
            projection.table_index == left_idx
              ? left_column_bindings[projection.column_index]
              : right_column_bindings[projection.column_index];
          if (replaceable_bindings.find(column_binding) ==
              replaceable_bindings.end()) {
            if (column_binding.table_index == left_idx) {
              all_left_replaceable = false;
            } else {
              all_right_replaceable = false;
            }
          }
        }

        if (!all_left_replaceable && !all_right_replaceable) {
          // We cannot use late materialization by scanning a single table.
          return false;
        }

        TableIndex replace_table_idx =
          all_right_replaceable ? right_idx : left_idx;
        for (idx_t i = 0; i < projections.size(); i++) {
          const auto projection_idx = projections[i];
          if (projection_idx.table_index != left_idx &&
              projection_idx.table_index != right_idx) {
            return false;
          }
          if (projection_idx.table_index == left_idx &&
              projection_idx.column_index >= left_column_bindings.size()) {
            return false;
          }
          if (projection_idx.table_index == right_idx &&
              projection_idx.column_index >= right_column_bindings.size()) {
            return false;
          }
          auto& column_binding =
            projection_idx.table_index == left_idx
              ? left_column_bindings[projection_idx.column_index]
              : right_column_bindings[projection_idx.column_index];
          if (column_binding.table_index == replace_table_idx) {
            projections[i] = replaceable_bindings[column_binding];
          }
        }

        if (all_right_replaceable) {
          op = *op.get().children[0];
        } else {
          op = *op.get().children[1];
        }
        break;
      }
      default: {
        return false;
      }
    }
  }
  stack.push_back(op);

  if (op.get().type != LogicalOperatorType::LOGICAL_GET) {
    // Alternative verification can produce leaf operators without children that
    // are not logical gets. In that case, late materialization is not
    // applicable and we should gracefully fall back.
    return false;
  }
  auto& logical_get = downCast<LogicalGet>(op.get());
  if (!logical_get.function.late_materialization ||
      !logical_get.function.get_row_id_columns) {
    return false;
  }

  const auto rowid_column_idxs = logical_get.function.get_row_id_columns(
    context, logical_get.bind_data.get());
  for (const auto& col_idx : rowid_column_idxs) {
    auto entry = logical_get.virtual_columns.find(col_idx);
    if (entry == logical_get.virtual_columns.end()) {
      return false;
    }
  }
  // Check if we need the projection map
  for (idx_t i = 0; i < projections.size(); i++) {
    if (projections[i].column_index != i) {
      for (auto& proj : projections) {
        lhs_projections.push_back(proj.column_index);
      }
      break;
    }
  }
  return true;
}

std::unique_ptr<LogicalOperator>
TopNWindowElimination::TryPrepareLateMaterialization(
  const LogicalWindow& window, std::vector<std::unique_ptr<Expression>>& args,
  TopNWindowEliminationParameters& params) {
  std::vector<ProjectionIndex> lhs_projections;
  std::vector<std::reference_wrapper<LogicalOperator>> stack;
  bool use_late_materialization =
    CanUseLateMaterialization(window, args, lhs_projections, stack, params);
  if (!use_late_materialization) {
    return nullptr;
  }

  D_ASSERT(stack.back().get().type == LogicalOperatorType::LOGICAL_GET);
  auto& rhs_get = downCast<LogicalGet>(stack.back().get());
  auto lhs = ConstructLHS(rhs_get, lhs_projections);

  const auto rhs_rowid_column_idxs =
    rhs_get.function.get_row_id_columns(context, rhs_get.bind_data.get());
  if (rhs_rowid_column_idxs.size() >= args.size()) {
    // Only use late materializtion if we can reduce the number of args
    return nullptr;
  }

  std::vector<TableColumn> rhs_rowid_columns;
  for (const auto& col_idx : rhs_rowid_column_idxs) {
    rhs_rowid_columns.push_back(rhs_get.virtual_columns[col_idx]);
  }
  auto rhs_rowid_idxs = LateMaterializationHelper::GetOrInsertRowIds(
    rhs_get, rhs_rowid_column_idxs, rhs_rowid_columns);
  std::vector<ColumnBinding> rhs_rowid_bindings;
  rhs_rowid_bindings.reserve(rhs_rowid_idxs.size());
  for (const auto rowid_idx : rhs_rowid_idxs) {
    rhs_rowid_bindings.emplace_back(rhs_get.table_index, rowid_idx);
  }

  // Add rowid projections to the query tree on the right-hand side
  for (auto stack_it = std::next(stack.rbegin()); stack_it != stack.rend();
       ++stack_it) {
    auto& op = stack_it->get();

    switch (op.type) {
      case LogicalOperatorType::LOGICAL_PROJECTION: {
        for (idx_t i = 0; i < rhs_rowid_columns.size(); i++) {
          auto& rowid_column = rhs_rowid_columns[i];
          op.expressions.push_back(std::make_unique<BoundColumnRefExpression>(
            rowid_column.name, rowid_column.type, rhs_rowid_bindings[i]));
          rhs_rowid_bindings[i] = {op.GetTableIndex()[0],
                                   ProjectionIndex(op.expressions.size() - 1)};
        }
        break;
      }
      case LogicalOperatorType::LOGICAL_FILTER: {
        if (op.HasProjectionMap()) {
          auto& filter = downCast<LogicalFilter>(op);
          const auto child_bindings = op.children[0]->GetColumnBindings();
          for (const auto& rowid_binding : rhs_rowid_bindings) {
            auto entry = absl::c_find(child_bindings, rowid_binding);
            D_ASSERT(entry != child_bindings.end());
            const ProjectionIndex projection_idx(
              NumericCast<idx_t>(entry - child_bindings.begin()));
            if (!absl::c_linear_search(filter.projection_map, projection_idx)) {
              filter.projection_map.push_back(projection_idx);
            }
          }
        }
        break;
      }
      case LogicalOperatorType::LOGICAL_COMPARISON_JOIN: {
        if (op.HasProjectionMap()) {
          auto& join = downCast<LogicalComparisonJoin>(op);
          auto& op_child = std::prev(stack_it)->get();

          auto& projection_map = RefersToSameObject(op_child, *join.children[0])
                                   ? join.left_projection_map
                                   : join.right_projection_map;
          // An empty map already projects every column, including the newly
          // added row ID.
          if (!projection_map.empty()) {
            const auto child_bindings = op_child.GetColumnBindings();
            for (const auto& rowid_binding : rhs_rowid_bindings) {
              auto entry = absl::c_find(child_bindings, rowid_binding);
              D_ASSERT(entry != child_bindings.end());
              const ProjectionIndex projection_idx(
                NumericCast<idx_t>(entry - child_bindings.begin()));
              if (!absl::c_linear_search(projection_map, projection_idx)) {
                projection_map.push_back(projection_idx);
              }
            }
          }
        }
        break;
      }
      default:
        throw InternalException(
          "Unsupported operator in late materialization right-hand side.");
    }
  }

  // Change args to project rowid
  args.clear();
  for (idx_t i = 0; i < rhs_rowid_columns.size(); i++) {
    args.push_back(std::make_unique<BoundColumnRefExpression>(
      rhs_rowid_columns[i].name, rhs_rowid_columns[i].type,
      rhs_rowid_bindings[i]));
  }

  return lhs;
}

std::unique_ptr<LogicalOperator> TopNWindowElimination::ConstructLHS(
  LogicalGet& rhs, std::vector<ProjectionIndex>& projections) const {
  auto lhs_get = LateMaterializationHelper::CreateLHSGet(rhs, optimizer.binder);
  const auto lhs_rowid_column_idxs =
    lhs_get->function.get_row_id_columns(context, lhs_get->bind_data.get());
  std::vector<TableColumn> lhs_rowid_columns;
  for (const auto& col_idx : lhs_rowid_column_idxs) {
    lhs_rowid_columns.push_back(rhs.virtual_columns[col_idx]);
  }

  const auto lhs_rowid_idxs = LateMaterializationHelper::GetOrInsertRowIds(
    *lhs_get, lhs_rowid_column_idxs, lhs_rowid_columns);

  if (!projections.empty()) {
    for (auto rowid_idx : lhs_rowid_idxs) {
      projections.push_back(rowid_idx);
    }
    lhs_get->ResolveOperatorTypes();

    std::vector<std::unique_ptr<Expression>> projs;
    projs.reserve(projections.size());
    const auto& column_ids = lhs_get->GetColumnIds();
    for (auto column_idx : projections) {
      D_ASSERT(column_idx < column_ids.size());
      const auto& column_type = lhs_get->GetColumnType(column_ids[column_idx]);
      projs.push_back(std::make_unique<BoundColumnRefExpression>(
        column_type, ColumnBinding{lhs_get->table_index, column_idx}));
    }
    auto projection = std::make_unique<LogicalProjection>(
      optimizer.binder.GenerateTableIndex(), std::move(projs));
    projection->children.push_back(std::move(lhs_get));
    return std::unique_ptr<LogicalOperator>(std::move(projection));
  }
  return std::unique_ptr<LogicalOperator>(std::move(lhs_get));
}

std::unique_ptr<LogicalOperator> TopNWindowElimination::ConstructJoin(
  std::unique_ptr<LogicalOperator> lhs, std::unique_ptr<LogicalOperator> rhs,
  const idx_t aggregate_offset, const TopNWindowEliminationParameters& params) {
  lhs->ResolveOperatorTypes();
  rhs->ResolveOperatorTypes();

  const idx_t rowid_column_count =
    params.include_row_number ? rhs->types.size() - (aggregate_offset + 1)
                              : rhs->types.size() - aggregate_offset;

  const auto rhs_bindings = rhs->GetColumnBindings();
  const bool use_inner_reconstruction =
    params.row_ids_may_have_duplicates || params.include_row_number;

  auto join = std::make_unique<LogicalComparisonJoin>(
    use_inner_reconstruction ? JoinType::INNER : JoinType::SEMI);
  for (idx_t i = 0; i < rowid_column_count; i++) {
    const idx_t lhs_rowid_idx = lhs->types.size() - (rowid_column_count - i);
    const idx_t rhs_rowid_idx = aggregate_offset + i;
    const auto lhs_column = GetLHSColumnInfo(lhs, lhs_rowid_idx);

    auto lhs_expr = std::make_unique<BoundColumnRefExpression>(
      Identifier(lhs_column.name), lhs_column.type, lhs_column.binding);
    auto rhs_expr = std::make_unique<BoundColumnRefExpression>(
      Identifier(lhs_column.name), rhs->types[rhs_rowid_idx],
      rhs_bindings[rhs_rowid_idx]);
    join->conditions.push_back(JoinCondition(
      std::move(lhs_expr), std::move(rhs_expr), ExpressionType::COMPARE_EQUAL));
  }

  if (params.include_row_number) {
    // Add row_number to join result
    join->right_projection_map.push_back(
      ProjectionIndex(rhs->types.size() - 1));
  } else if (use_inner_reconstruction) {
    // An empty projection map exposes every RHS column for an inner join.
    // Project a narrow join key instead; UpdateTopmostBindings adds a
    // projection that removes it from the final result.
    join->right_projection_map.push_back(ProjectionIndex(aggregate_offset));
  }

  // Project the semantic LHS columns, excluding the row IDs used for
  // reconstruction.
  for (idx_t i = 0; i < lhs->types.size() - rowid_column_count; ++i) {
    join->left_projection_map.emplace_back(i);
  }

  join->children.push_back(std::move(lhs));
  join->children.push_back(std::move(rhs));

  return std::unique_ptr<LogicalOperator>(std::move(join));
}

}  // namespace duckdb
