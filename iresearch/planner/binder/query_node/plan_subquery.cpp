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

#include <absl/algorithm/container.h>

#include <algorithm>

#include "iresearch/common/enums/logical_operator_type.hpp"
#include "iresearch/common/stack_depth.hpp"
#include "iresearch/function/aggregate/distributive_function_utils.hpp"
#include "iresearch/function/aggregate/distributive_functions.hpp"
#include "iresearch/function/builtin_function_lookup.hpp"
#include "iresearch/function/function_binder.hpp"
#include "iresearch/function/scalar/generic_functions.hpp"
#include "iresearch/function/scalar/struct_functions.hpp"
#include "iresearch/main/client_config.hpp"
#include "iresearch/main/settings.hpp"
#include "iresearch/planner/binder.hpp"
#include "iresearch/planner/expression/bound_aggregate_expression.hpp"
#include "iresearch/planner/expression/bound_case_expression.hpp"
#include "iresearch/planner/expression/bound_cast_expression.hpp"
#include "iresearch/planner/expression/bound_columnref_expression.hpp"
#include "iresearch/planner/expression/bound_comparison_expression.hpp"
#include "iresearch/planner/expression/bound_constant_expression.hpp"
#include "iresearch/planner/expression/bound_function_expression.hpp"
#include "iresearch/planner/expression/bound_operator_expression.hpp"
#include "iresearch/planner/expression/bound_subquery_expression.hpp"
#include "iresearch/planner/expression/bound_window_expression.hpp"
#include "iresearch/planner/expression_iterator.hpp"
#include "iresearch/planner/joinside.hpp"
#include "iresearch/planner/logical_operator_visitor.hpp"
#include "iresearch/planner/operator/list.hpp"
#include "iresearch/planner/operator/logical_any_join.hpp"
#include "iresearch/planner/operator/logical_comparison_join.hpp"
#include "iresearch/planner/operator/logical_dependent_join.hpp"
#include "iresearch/planner/operator/logical_filter.hpp"
#include "iresearch/planner/operator/logical_window.hpp"
#include "iresearch/planner/subquery/flatten_dependent_join.hpp"
#include "iresearch/planner/subquery/recursive_dependent_join_planner.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

static bool PlanReturnsExactlyOneRow(const LogicalOperator& op) {
  switch (op.type) {
    case LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY: {
      auto& aggr = downCast<LogicalAggregate>(op);
      return aggr.groups.empty() && aggr.grouping_sets.empty() &&
             aggr.grouping_functions.empty();
    }
    case LogicalOperatorType::LOGICAL_DUMMY_SCAN:
      return true;
    case LogicalOperatorType::LOGICAL_LIMIT: {
      auto& limit = downCast<LogicalLimit>(op);
      if (limit.limit_val.Type() != LimitNodeType::CONSTANT_VALUE ||
          limit.limit_val.GetConstantValue() != 1) {
        return false;
      }
      if (limit.offset_val.Type() != LimitNodeType::UNSET &&
          (limit.offset_val.Type() != LimitNodeType::CONSTANT_VALUE ||
           limit.offset_val.GetConstantValue() != 0)) {
        return false;
      }
      return op.children.size() == 1 &&
             PlanReturnsExactlyOneRow(*op.children[0]);
    }
    case LogicalOperatorType::LOGICAL_PROJECTION:
      return op.children.size() == 1 &&
             PlanReturnsExactlyOneRow(*op.children[0]);
    default:
      return false;
  }
}

static bool IsExtremumRewriteValid(const BoundSubqueryExpression& expr) {
  // TODO/FIXME: Generalize this rewrite to multi-column subqueries
  if (expr.GetChildren().size() != 1 || expr.GetChildTypes().size() != 1 ||
      expr.GetChildTargets().size() != 1) {
    return false;
  }
  auto cmp_type = expr.ComparisonType();
  return cmp_type == ExpressionType::COMPARE_GREATERTHAN ||
         cmp_type == ExpressionType::COMPARE_GREATERTHANOREQUALTO ||
         cmp_type == ExpressionType::COMPARE_LESSTHAN ||
         cmp_type == ExpressionType::COMPARE_LESSTHANOREQUALTO;
}

static std::unique_ptr<Expression> PlanExtremumRewrite(
  Binder& binder, BoundSubqueryExpression& expr,
  std::unique_ptr<LogicalOperator>& plan) {
  auto& child_type = expr.GetChildTypes()[0];
  auto plan_columns = plan->GetColumnBindings();
  D_ASSERT(plan_columns.size() == 1);
  auto plan_column = plan_columns[0];

  std::vector<std::unique_ptr<Expression>> aggregate_list;

  auto bound_colref =
    std::make_unique<BoundColumnRefExpression>(child_type, plan_column);

  FunctionBinder function_binder(binder);
  // 1. MIN or MAX
  auto cmp_type = expr.ComparisonType();
  bool is_min = (cmp_type == ExpressionType::COMPARE_GREATERTHAN ||
                 cmp_type == ExpressionType::COMPARE_GREATERTHANOREQUALTO);

  auto& compare_type = expr.GetChildTargets()[0];
  auto child_key = BoundComparisonExpression::CastOperand(
    binder, bound_colref->Copy(), compare_type);
  const bool enum_order = child_type.id() != compare_type.id() &&
                          (child_type.id() == LogicalTypeId::ENUM ||
                           compare_type.id() == LogicalTypeId::ENUM);
  auto counted_child = enum_order ? child_key->Copy() : bound_colref->Copy();
  const bool compares_key =
    ExpressionBinder::PushCollation(binder.context, child_key, compare_type) ||
    enum_order;
  std::vector<std::unique_ptr<Expression>> min_max_children;
  min_max_children.push_back(compares_key ? std::move(child_key)
                                          : std::move(bound_colref));

  auto extremum_fun = GetBuiltinAggregateFunction(
    binder.context, is_min ? MinFun::Name : MaxFun::Name,
    {min_max_children[0]->GetReturnType()});
  auto extremum_aggr = function_binder.BindAggregateFunction(
    std::move(extremum_fun), std::move(min_max_children), nullptr,
    AggregateType::NON_DISTINCT);
  auto extremum_type = extremum_aggr->GetReturnType();
  aggregate_list.push_back(std::move(extremum_aggr));

  // 2. count_star = COUNT(*)
  auto count_star_aggr = function_binder.BindAggregateFunction(
    GetBuiltinAggregateFunction(binder.context, CountStarFun::Name, {}), {},
    nullptr, AggregateType::NON_DISTINCT);
  aggregate_list.push_back(std::move(count_star_aggr));

  // 3. count_child = COUNT(child)
  std::vector<std::unique_ptr<Expression>> count_child_children;
  count_child_children.push_back(std::move(counted_child));
  auto count_fun = GetBuiltinAggregateFunction(
    binder.context, CountFun::Name, {count_child_children[0]->GetReturnType()});
  auto count_child_aggr = function_binder.BindAggregateFunction(
    std::move(count_fun), std::move(count_child_children), nullptr,
    AggregateType::NON_DISTINCT);
  aggregate_list.push_back(std::move(count_child_aggr));

  auto aggr_index = binder.GenerateTableIndex();
  auto aggregate = std::make_unique<LogicalAggregate>(
    binder.GenerateTableIndex(), aggr_index, std::move(aggregate_list));
  aggregate->AddChild(std::move(plan));
  plan = std::move(aggregate);

  auto count_star_ref = std::make_unique<BoundColumnRefExpression>(
    LogicalType::BIGINT, ColumnBinding(aggr_index, ProjectionIndex(1)));
  auto count_child_ref = std::make_unique<BoundColumnRefExpression>(
    LogicalType::BIGINT, ColumnBinding(aggr_index, ProjectionIndex(2)));
  // reference the aggregate by the type it actually produces, not by the
  // subquery column type
  auto extremum_ref = std::make_unique<BoundColumnRefExpression>(
    extremum_type, ColumnBinding(aggr_index, ProjectionIndex(0)));

  auto& x_expr = *expr.GetChildrenMutable()[0];

  auto false_val =
    std::make_unique<BoundConstantExpression>(Value::BOOLEAN(false));
  auto null_val =
    std::make_unique<BoundConstantExpression>(Value(LogicalType::BOOLEAN));
  auto true_val =
    std::make_unique<BoundConstantExpression>(Value::BOOLEAN(true));

  // 5. ELSE FALSE
  std::unique_ptr<Expression> current_else = false_val->Copy();

  // 4. WHEN count_star > count_child THEN NULL
  std::unique_ptr<Expression> count_star_gt_count_child =
    BoundComparisonExpression::Create(ExpressionType::COMPARE_GREATERTHAN,
                                      count_star_ref->Copy(),
                                      count_child_ref->Copy());
  current_else = std::make_unique<BoundCaseExpression>(
    std::move(count_star_gt_count_child), null_val->Copy(),
    std::move(current_else));

  // 3. WHEN X > MIN(Y) THEN TRUE
  auto x_key =
    BoundComparisonExpression::CastOperand(binder, x_expr.Copy(), compare_type);
  std::unique_ptr<Expression> extremum_key = std::move(extremum_ref);
  if (compares_key) {
    ExpressionBinder::PushCollation(binder.context, x_key, compare_type);
  } else {
    extremum_key = BoundCastExpression::AddCastToType(
      binder, std::move(extremum_key), compare_type);
  }
  std::unique_ptr<Expression> x_op_min = BoundComparisonExpression::Create(
    cmp_type, std::move(x_key), std::move(extremum_key));

  current_else = std::make_unique<BoundCaseExpression>(
    std::move(x_op_min), true_val->Copy(), std::move(current_else));

  // 2. WHEN X IS NULL THEN NULL
  std::unique_ptr<Expression> x_is_null =
    std::make_unique<BoundOperatorExpression>(ExpressionType::OPERATOR_IS_NULL,
                                              LogicalType::BOOLEAN);
  downCast<BoundOperatorExpression>(*x_is_null)
    .GetChildrenMutable()
    .push_back(x_expr.Copy());
  current_else = std::make_unique<BoundCaseExpression>(
    std::move(x_is_null), null_val->Copy(), std::move(current_else));

  // 1. WHEN count_star == 0 THEN FALSE
  auto zero_val = std::make_unique<BoundConstantExpression>(Value::BIGINT(0));
  std::unique_ptr<Expression> count_star_is_zero =
    BoundComparisonExpression::Create(ExpressionType::COMPARE_EQUAL,
                                      count_star_ref->Copy(),
                                      std::move(zero_val));
  current_else = std::make_unique<BoundCaseExpression>(
    std::move(count_star_is_zero), false_val->Copy(), std::move(current_else));

  // 0. WHEN count_star IS NULL THEN FALSE (for correlated empty groups)
  std::unique_ptr<Expression> count_star_is_null =
    std::make_unique<BoundOperatorExpression>(ExpressionType::OPERATOR_IS_NULL,
                                              LogicalType::BOOLEAN);
  downCast<BoundOperatorExpression>(*count_star_is_null)
    .GetChildrenMutable()
    .push_back(count_star_ref->Copy());
  current_else = std::make_unique<BoundCaseExpression>(
    std::move(count_star_is_null), false_val->Copy(), std::move(current_else));

  return current_else;
}

static bool IsMultiColumnTuple(const LogicalType& type) {
  return type.id() == LogicalTypeId::TUPLE &&
         StructType::GetChildCount(type) > 1;
}

static bool IsMultiColumnComparison(const BoundSubqueryExpression& expr) {
  if (expr.GetChildren().size() > 1 || expr.GetChildTypes().size() > 1) {
    return true;
  }
  for (auto& child : expr.GetChildren()) {
    if (IsMultiColumnTuple(child->GetReturnType())) {
      return true;
    }
  }
  for (auto& child_type : expr.GetChildTypes()) {
    if (IsMultiColumnTuple(child_type)) {
      return true;
    }
  }
  return false;
}

static std::unique_ptr<Expression> PlanUncorrelatedSubquery(
  Binder& binder, BoundSubqueryExpression& expr,
  std::unique_ptr<LogicalOperator>& root,
  std::unique_ptr<LogicalOperator> plan) {
  D_ASSERT(!expr.IsCorrelated());
  switch (expr.GetSubqueryType()) {
    case SubqueryType::EXISTS: {
      // uncorrelated EXISTS
      // we only care about existence, hence we push a LIMIT 1 operator
      auto limit = std::make_unique<LogicalLimit>(
        BoundLimitNode::ConstantValue(1), BoundLimitNode());
      limit->AddChild(std::move(plan));
      plan = std::move(limit);

      // now we push a COUNT(*) aggregate onto the limit, this will be either 0
      // or 1 (EXISTS or NOT EXISTS)
      auto count_star_fun =
        GetBuiltinAggregateFunction(binder.context, CountStarFun::Name, {});

      FunctionBinder function_binder(binder);
      auto count_star = function_binder.BindAggregateFunction(
        std::move(count_star_fun), {}, nullptr, AggregateType::NON_DISTINCT);
      auto idx_type = count_star->GetReturnType();
      std::vector<std::unique_ptr<Expression>> aggregate_list;
      aggregate_list.push_back(std::move(count_star));
      auto aggregate_index = binder.GenerateTableIndex();
      auto aggregate = std::make_unique<LogicalAggregate>(
        binder.GenerateTableIndex(), aggregate_index,
        std::move(aggregate_list));
      aggregate->AddChild(std::move(plan));
      plan = std::move(aggregate);

      // now we push a projection with a comparison to 1
      auto left_child = std::make_unique<BoundColumnRefExpression>(
        idx_type, ColumnBinding(aggregate_index, ProjectionIndex(0)));
      auto right_child =
        std::make_unique<BoundConstantExpression>(Value::Numeric(idx_type, 1));
      auto comparison = BoundComparisonExpression::Create(
        ExpressionType::COMPARE_EQUAL, std::move(left_child),
        std::move(right_child));

      std::vector<std::unique_ptr<Expression>> projection_list;
      projection_list.push_back(std::move(comparison));
      auto projection_index = binder.GenerateTableIndex();
      auto projection = std::make_unique<LogicalProjection>(
        projection_index, std::move(projection_list));
      projection->AddChild(std::move(plan));
      plan = std::move(projection);

      // we add it to the main query by adding a cross product
      // FIXME: should use something else besides cross product as we always add
      // only one scalar constant
      root = LogicalCrossProduct::Create(std::move(root), std::move(plan));

      // we replace the original subquery with a ColumnRefExpression referring
      // to the result of the projection (either TRUE or FALSE)
      return std::make_unique<BoundColumnRefExpression>(
        Identifier(expr.GetName()), LogicalType::BOOLEAN,
        ColumnBinding(projection_index, ProjectionIndex(0)));
    }
    case SubqueryType::SCALAR: {
      // uncorrelated scalar, we want to return the first entry
      // figure out the table index of the bound table of the entry which we
      // want to return
      auto bindings = plan->GetColumnBindings();
      D_ASSERT(bindings.size() == 1);
      if (expr.GetReturnType().id() != LogicalTypeId::SQLNULL &&
          PlanReturnsExactlyOneRow(*plan)) {
        auto result = std::make_unique<BoundColumnRefExpression>(
          expr.GetName(), expr.GetReturnType(), bindings[0]);
        root = LogicalCrossProduct::Create(std::move(root), std::move(plan));
        return std::move(result);
      }
      auto table_idx = bindings[0].table_index;

      // we push an aggregate that returns the FIRST element
      std::vector<std::unique_ptr<Expression>> expressions;
      auto bound = std::make_unique<BoundColumnRefExpression>(
        expr.GetReturnType(), ColumnBinding(table_idx, ProjectionIndex(0)));
      std::vector<std::unique_ptr<Expression>> first_children;
      first_children.push_back(std::move(bound));

      FunctionBinder function_binder(binder);
      auto first_fun = GetBuiltinAggregateFunction(
        binder.context, FirstFun::Name, {expr.GetReturnType()});
      auto first_agg = function_binder.BindAggregateFunction(
        std::move(first_fun), std::move(first_children), nullptr,
        AggregateType::NON_DISTINCT);

      expressions.push_back(std::move(first_agg));
      std::vector<std::unique_ptr<Expression>> count_children;
      auto count_agg = function_binder.BindAggregateFunction(
        GetBuiltinAggregateFunction(binder.context, CountStarFun::Name, {}),
        std::move(count_children), nullptr, AggregateType::NON_DISTINCT);
      expressions.push_back(std::move(count_agg));
      auto aggr_index = binder.GenerateTableIndex();

      auto aggr = std::make_unique<LogicalAggregate>(
        binder.GenerateTableIndex(), aggr_index, std::move(expressions));
      aggr->AddChild(std::move(plan));
      plan = std::move(aggr);

      // CASE WHEN count > 1 THEN error('Scalar subquery can only return a
      // single row') ELSE first_agg END
      auto proj_index = binder.GenerateTableIndex();

      auto first_ref = std::make_unique<BoundColumnRefExpression>(
        plan->expressions[0]->GetReturnType(),
        ColumnBinding(aggr_index, ProjectionIndex(0)));
      auto count_ref = std::make_unique<BoundColumnRefExpression>(
        plan->expressions[1]->GetReturnType(),
        ColumnBinding(aggr_index, ProjectionIndex(1)));

      auto constant_one =
        std::make_unique<BoundConstantExpression>(Value::BIGINT(1));
      auto count_check = BoundComparisonExpression::Create(
        ExpressionType::COMPARE_GREATERTHAN, std::move(count_ref),
        std::move(constant_one));

      std::vector<std::unique_ptr<Expression>> error_children;
      error_children.push_back(std::make_unique<BoundConstantExpression>(
        Value("More than one row returned by a subquery used as an expression "
              "- scalar subqueries can only "
              "return a single row.")));
      auto error_expr = BindBuiltinScalarFunction(
        binder.context, ErrorFun::Name, std::move(error_children));
      error_expr->SetReturnType(first_ref->GetReturnType());
      auto case_expr = std::make_unique<BoundCaseExpression>(
        std::move(count_check), std::move(error_expr), std::move(first_ref));

      std::vector<std::unique_ptr<Expression>> proj_expressions;
      proj_expressions.push_back(std::move(case_expr));

      auto proj = std::make_unique<LogicalProjection>(
        proj_index, std::move(proj_expressions));
      proj->AddChild(std::move(plan));
      plan = std::move(proj);

      aggr_index = proj_index;

      // in the uncorrelated case, we add the value to the main query through a
      // cross product
      // FIXME: should use something else besides cross product as we always add
      // only one scalar constant and cross product is not optimized for this.
      D_ASSERT(root);
      root = LogicalCrossProduct::Create(std::move(root), std::move(plan));

      // we replace the original subquery with a BoundColumnRefExpression
      // referring to the first result of the aggregation
      return std::make_unique<BoundColumnRefExpression>(
        Identifier(expr.GetName()), expr.GetReturnType(),
        ColumnBinding(aggr_index, ProjectionIndex(0)));
    }
    default: {
      D_ASSERT(expr.GetSubqueryType() == SubqueryType::ANY);
      if (IsExtremumRewriteValid(expr)) {
        auto result = PlanExtremumRewrite(binder, expr, plan);
        root = LogicalCrossProduct::Create(std::move(root), std::move(plan));
        return result;
      }

      // we generate a MARK join that results in either (TRUE, FALSE or NULL)
      // subquery has NULL values -> result is (TRUE or NULL)
      // subquery has no NULL values -> result is (TRUE, FALSE or NULL [if input
      // is NULL]) fetch the column bindings
      auto plan_columns = plan->GetColumnBindings();

      // then we generate the MARK join with the subquery
      auto mark_index = binder.GenerateTableIndex();
      auto join = std::make_unique<LogicalComparisonJoin>(JoinType::MARK);
      join->mark_index = mark_index;
      join->AddChild(std::move(root));
      join->AddChild(std::move(plan));

      // create the JOIN condition
      // Special case: if we have a single struct child and multiple types,
      // this means we kept the struct intact for ordered comparison (e.g.,
      // (a,b) < ANY(...)) We need to construct a corresponding struct on the
      // RHS from the subquery columns
      if (expr.GetChildren().size() == 1 && expr.GetChildTypes().size() > 1) {
        // Construct a struct on the RHS from the subquery columns
        std::vector<std::unique_ptr<Expression>> struct_children;
        struct_children.reserve(expr.GetChildTypes().size());
        for (idx_t i = 0; i < expr.GetChildTypes().size(); i++) {
          auto& child_type = expr.GetChildTypes()[i];
          auto& compare_type = expr.GetChildTargets()[i];
          auto colref = BoundComparisonExpression::CastOperand(
            binder,
            std::make_unique<BoundColumnRefExpression>(child_type,
                                                       plan_columns[i]),
            compare_type);
          struct_children.push_back(std::move(colref));
        }

        // Create a struct expression from the subquery columns using the "row"
        // function
        FunctionBinder function_binder(binder);
        auto struct_expr = BindBuiltinScalarFunction(
          binder.context, RowFun::Name, std::move(struct_children));

        JoinCondition cond(std::move(expr.GetChildrenMutable()[0]),
                           std::move(struct_expr), expr.ComparisonType());

        // push collations
        const auto collation_type =
          ExpressionBinder::ComparisonCollationType(cond.GetComparisonType());
        ExpressionBinder::PushCollation(binder.context, cond.LeftReference(),
                                        cond.GetLHS().GetReturnType(),
                                        collation_type);
        ExpressionBinder::PushCollation(binder.context, cond.RightReference(),
                                        cond.GetRHS().GetReturnType(),
                                        collation_type);

        join->conditions.push_back(std::move(cond));
      } else {
        // Standard case: compare each child separately
        for (idx_t child_idx = 0; child_idx < expr.GetChildren().size();
             child_idx++) {
          auto& child_type = expr.GetChildTypes()[child_idx];
          auto& compare_type = expr.GetChildTargets()[child_idx];
          auto right_expr = BoundComparisonExpression::CastOperand(
            binder,
            std::make_unique<BoundColumnRefExpression>(child_type,
                                                       plan_columns[child_idx]),
            compare_type);
          JoinCondition cond(std::move(expr.GetChildrenMutable()[child_idx]),
                             std::move(right_expr), expr.ComparisonType());

          // push collations
          const auto collation_type =
            ExpressionBinder::ComparisonCollationType(cond.GetComparisonType());
          ExpressionBinder::PushCollation(binder.context, cond.LeftReference(),
                                          compare_type, collation_type);
          ExpressionBinder::PushCollation(binder.context, cond.RightReference(),
                                          compare_type, collation_type);

          join->conditions.push_back(std::move(cond));
        }
      }
      root = std::move(join);

      // we replace the original subquery with a BoundColumnRefExpression
      // referring to the mark column
      return std::make_unique<BoundColumnRefExpression>(
        Identifier(expr.GetName()), expr.GetReturnType(),
        ColumnBinding(mark_index, ProjectionIndex(0)));
    }
  }
}

static std::unique_ptr<LogicalDependentJoin> CreateDuplicateEliminatedJoin(
  const CorrelatedColumns& correlated_columns, JoinType join_type,
  std::unique_ptr<LogicalOperator> original_plan, bool perform_delim) {
  auto delim_join = std::make_unique<LogicalDependentJoin>(join_type);
  delim_join->correlated_columns = correlated_columns;
  delim_join->perform_delim = perform_delim;
  delim_join->join_type = join_type;
  delim_join->AddChild(std::move(original_plan));
  return delim_join;
}

static bool PerformDelimOnType(const LogicalType& type) {
  if (type.InternalType() == PhysicalType::LIST) {
    return false;
  }
  if (type.InternalType() == PhysicalType::STRUCT) {
    for (auto& entry : StructType::GetChildTypes(type)) {
      if (!PerformDelimOnType(entry.second)) {
        return false;
      }
    }
  }
  return true;
}

static bool PerformDuplicateElimination(Binder& binder,
                                        CorrelatedColumns& correlated_columns,
                                        bool dependent_plan_is_volatile) {
  bool perform_delim = !dependent_plan_is_volatile;
  if (perform_delim && !Settings::Get<EnableOptimizerSetting>(binder.context)) {
    // if optimizations are disabled we always do a delim join
    return true;
  }
  if (perform_delim) {
    for (auto& col : correlated_columns) {
      if (!PerformDelimOnType(col.type)) {
        perform_delim = false;
        break;
      }
    }
  }
  if (perform_delim) {
    return true;
  }
  auto binding = ColumnBinding(binder.GenerateTableIndex(), ProjectionIndex(0));
  auto type = LogicalType::BIGINT;
  auto name = "delim_index";
  CorrelatedColumnInfo info(binding, type, name, 0);
  correlated_columns.AddColumn(std::move(info));
  correlated_columns.SetDelimIndexToZero();
  return false;
}

static std::unique_ptr<Expression> PlanCorrelatedSubquery(
  Binder& binder, BoundSubqueryExpression& expr,
  std::unique_ptr<LogicalOperator>& root,
  std::unique_ptr<LogicalOperator> plan) {
  auto& correlated_columns = expr.GetBinder()->correlated_columns;
  // Preserve the existing duplicate-elimination path for deterministic ANY
  // queries. Volatile ANY queries require row identity for the same reason as
  // other correlated subqueries: sharing one result between equal outer values
  // changes their evaluation cardinality.
  const bool plan_is_volatile = plan->HasVolatileExpressions();
  bool perform_delim =
    expr.GetSubqueryType() == SubqueryType::ANY && !plan_is_volatile
      ? true
      : PerformDuplicateElimination(binder, correlated_columns,
                                    plan_is_volatile);
  D_ASSERT(expr.IsCorrelated());
  // correlated subquery
  // for a more in-depth explanation of this code, read the paper "Unnesting
  // Arbitrary Subqueries" also read "Improving Unnesting of Complex Queries" we
  // handle three types of correlated subqueries: Scalar, EXISTS and ANY all
  // three cases are very similar with some minor changes (mainly the type of
  // join performed at the end)
  switch (expr.GetSubqueryType()) {
    case SubqueryType::SCALAR: {
      // correlated SCALAR query
      // first push a DUPLICATE ELIMINATED join
      // a duplicate eliminated join creates a duplicate eliminated copy of the
      // LHS and pushes it into any DUPLICATE_ELIMINATED SCAN operators on the
      // RHS

      // in the SCALAR case, we create a SINGLE join (because we are only
      // interested in obtaining the value) NULL values are equal in this join
      // because we join on the correlated columns ONLY and e.g. in the query:
      // SELECT (SELECT 42 FROM integers WHERE i1.i IS NULL LIMIT 1) FROM
      // integers i1; the input value NULL will generate the value 42, and we
      // need to join NULL on the LHS with NULL on the RHS the left side is the
      // original plan this is the side that will be duplicate eliminated and
      // pushed into the RHS
      auto delim_join = CreateDuplicateEliminatedJoin(
        correlated_columns, JoinType::SINGLE, std::move(root), perform_delim);

      // We have to store all information required to perform UNNESTING later.
      delim_join->any_join = false;

      auto plan_column = plan->GetColumnBindings().back();
      delim_join->AddChild(std::move(plan));
      root = std::move(delim_join);
      // finally push the BoundColumnRefExpression referring to the data element
      // returned by the join
      return std::make_unique<BoundColumnRefExpression>(
        Identifier(expr.GetName()), expr.GetReturnType(), plan_column);
    }
    case SubqueryType::EXISTS: {
      // correlated EXISTS query
      // this query is similar to the correlated SCALAR query, except we use a
      // MARK join here
      auto mark_index = binder.GenerateTableIndex();
      auto delim_join = CreateDuplicateEliminatedJoin(
        correlated_columns, JoinType::MARK, std::move(root), perform_delim);

      delim_join->mark_index = mark_index;
      delim_join->any_join = true;
      delim_join->AddChild(std::move(plan));
      root = std::move(delim_join);
      // finally push the BoundColumnRefExpression referring to the marker
      return std::make_unique<BoundColumnRefExpression>(
        Identifier(expr.GetName()), expr.GetReturnType(),
        ColumnBinding(mark_index, ProjectionIndex(0)));
    }
    default: {
      D_ASSERT(expr.GetSubqueryType() == SubqueryType::ANY);

      if (IsExtremumRewriteValid(expr)) {
        auto result = PlanExtremumRewrite(binder, expr, plan);
        // For the extremum rewrite, we treat the correlated subquery just like
        // a SCALAR query. It produces a single aggregated result per RHS
        // execution.
        auto delim_join = CreateDuplicateEliminatedJoin(
          correlated_columns, JoinType::SINGLE, std::move(root), perform_delim);
        delim_join->any_join = false;
        delim_join->AddChild(std::move(plan));
        root = std::move(delim_join);
        return result;
      }

      // correlated ANY query
      // this query is similar to the correlated SCALAR query
      // however, in this case we push a correlated MARK join
      // note that in this join null values are NOT equal for ALL columns, but
      // ONLY for the correlated columns the correlated mark join handles this
      // case by itself as the MARK join has one extra join condition (the
      // original condition, of the ANY expression, e.g. [i=ANY(...)])
      auto mark_index = binder.GenerateTableIndex();
      auto delim_join = CreateDuplicateEliminatedJoin(
        correlated_columns, JoinType::MARK, std::move(root), perform_delim);

      delim_join->mark_index = mark_index;
      delim_join->any_join = true;
      auto& dependent_join = plan;

      if (IsMultiColumnComparison(expr)) {
        // FIXME: the code to generate the plan here is actually correct
        // the problem is in the hash join - specifically
        // PhysicalHashJoin::InitializeHashTable this contains code that is
        // hard-coded for a single comparison
        // -> (delim_types.size() + 1 == conditions.size())
        // this needs to be generalized to get this to work
        throw NotImplementedException(
          "Correlated IN/ANY/ALL with multiple columns not yet supported");
      }

      auto plan_columns = dependent_join->GetColumnBindings();
      D_ASSERT(expr.GetChildren().size() == 1);
      auto left_expr = std::move(expr.GetChildrenMutable()[0]);
      auto& child_type = expr.GetChildTypes()[0];
      auto& compare_type = expr.GetChildTargets()[0];
      auto right_expr = BoundComparisonExpression::CastOperand(
        binder,
        std::make_unique<BoundColumnRefExpression>(child_type, plan_columns[0]),
        compare_type);
      const auto collation_type =
        ExpressionBinder::ComparisonCollationType(expr.ComparisonType());
      ExpressionBinder::PushCollation(binder.context, left_expr, compare_type,
                                      collation_type);
      ExpressionBinder::PushCollation(binder.context, right_expr, compare_type,
                                      collation_type);
      delim_join->condition = BoundComparisonExpression::Create(
        expr.ComparisonType(), std::move(left_expr), std::move(right_expr));

      delim_join->AddChild(std::move(dependent_join));
      root = std::move(delim_join);
      // finally push the BoundColumnRefExpression referring to the marker
      return std::make_unique<BoundColumnRefExpression>(
        Identifier(expr.GetName()), expr.GetReturnType(),
        ColumnBinding(mark_index, ProjectionIndex(0)));
    }
  }
}

static JoinSide GetCurrentJoinSide(LogicalJoin& join, const Expression& expr) {
  irs::containers::NodeHashSet<TableIndex> left_bindings;
  irs::containers::NodeHashSet<TableIndex> right_bindings;
  LogicalJoin::GetTableReferences(*join.children[0], left_bindings);
  LogicalJoin::GetTableReferences(*join.children[1], right_bindings);
  return JoinSide::GetCurrentJoinSide(expr, left_bindings, right_bindings);
}

static std::unique_ptr<LogicalOperator>& GetJoinSideRoot(
  LogicalJoin& join, JoinSide side, JoinSide uncorrelated_side) {
  if (side == JoinSide::NONE) {
    side = uncorrelated_side;
  }
  if (side == JoinSide::LEFT) {
    return join.children[0];
  }
  if (side == JoinSide::RIGHT) {
    return join.children[1];
  }
  throw NotImplementedException(
    "Correlated subquery in a non-inner join condition cannot reference both "
    "sides of "
    "the join");
}

namespace {

class OutputValidation {
 public:
  explicit OutputValidation([[maybe_unused]] LogicalOperator& op) {
#ifdef D_ASSERT_IS_ENABLED
    old_output = op.GetColumnBindings();
#endif
  }

  void Validate(
    [[maybe_unused]] LogicalOperator& op,
    [[maybe_unused]] const BindingReplacementGraph& replacements) const {
#ifdef D_ASSERT_IS_ENABLED
    ColumnBindingRewrite::ValidateOutput(old_output, op.GetColumnBindings(),
                                         replacements);
#endif
  }

 private:
  std::vector<ColumnBinding> old_output;
};

template<typename PLAN_EXPRESSION>
bool PlanSubqueryConjunctsSeparately(LogicalFilter& filter,
                                     PLAN_EXPRESSION&& plan_expression) {
  if (!filter.projection_map.empty() ||
      absl::c_count_if(filter.expressions,
                       [](const std::unique_ptr<Expression>& expr) {
                         return expr->HasSubquery();
                       }) < 2) {
    return false;
  }
  auto child = std::move(filter.children[0]);
  const auto input_bindings = child->GetColumnBindings();
  std::vector<std::unique_ptr<Expression>> remaining;
  for (auto& expr : filter.expressions) {
    if (!expr->HasSubquery()) {
      remaining.push_back(std::move(expr));
      continue;
    }
    plan_expression(expr, child);
#ifdef D_ASSERT_IS_ENABLED
    const auto planned_bindings = child->GetColumnBindings();
    D_ASSERT(planned_bindings.size() >= input_bindings.size());
    D_ASSERT(std::ranges::starts_with(planned_bindings, input_bindings));
#endif
    auto conjunct_filter = std::make_unique<LogicalFilter>();
    conjunct_filter->projection_map.reserve(input_bindings.size());
    for (idx_t i = 0; i < input_bindings.size(); i++) {
      conjunct_filter->projection_map.emplace_back(i);
    }
    conjunct_filter->expressions.push_back(std::move(expr));
    conjunct_filter->children.push_back(std::move(child));
    child = std::move(conjunct_filter);
  }
  if (remaining.empty()) {
    auto& top = downCast<LogicalFilter>(*child);
    filter.expressions = std::move(top.expressions);
    filter.projection_map = std::move(top.projection_map);
    filter.children[0] = std::move(top.children[0]);
  } else {
    filter.expressions = std::move(remaining);
    filter.children[0] = std::move(child);
  }
  return true;
}

}  // namespace

static bool HasJoinConditionExpressions(LogicalOperatorType type) {
  switch (type) {
    case LogicalOperatorType::LOGICAL_ASOF_JOIN:
    case LogicalOperatorType::LOGICAL_COMPARISON_JOIN:
    case LogicalOperatorType::LOGICAL_ANY_JOIN:
      return true;
    default:
      return false;
  }
}

void RecursiveDependentJoinPlanner::PlanJoinSubqueries(
  LogicalJoin& join, std::unique_ptr<Expression>& expr,
  JoinSide uncorrelated_side) {
  if (!expr) {
    return;
  }
  ExpressionIterator::EnumerateChildren(
    *expr, [&](std::unique_ptr<Expression>& child) {
      PlanJoinSubqueries(join, child, uncorrelated_side);
    });
  if (expr->GetExpressionClass() != ExpressionClass::BOUND_SUBQUERY) {
    return;
  }

  auto side = GetCurrentJoinSide(join, *expr);
  auto& root = GetJoinSideRoot(join, side, uncorrelated_side);
  auto& subquery = downCast<BoundSubqueryExpression>(*expr);
  expr = binder.PlanSubquery(subquery, root);
}

void RecursiveDependentJoinPlanner::PlanJoinExpressions(LogicalOperator& op) {
  if (!HasJoinConditionExpressions(op.type)) {
    return;
  }
  switch (op.type) {
    case LogicalOperatorType::LOGICAL_ASOF_JOIN:
    case LogicalOperatorType::LOGICAL_COMPARISON_JOIN: {
      auto& join = downCast<LogicalComparisonJoin>(op);
      for (auto& cond : join.conditions) {
        if (cond.IsComparison()) {
          PlanJoinSubqueries(join, cond.LeftReference(), JoinSide::LEFT);
          PlanJoinSubqueries(join, cond.RightReference(), JoinSide::RIGHT);
        } else {
          PlanJoinSubqueries(join, cond.JoinExpressionReference(),
                             JoinSide::LEFT);
        }
      }
      break;
    }
    case LogicalOperatorType::LOGICAL_ANY_JOIN: {
      auto& join = downCast<LogicalAnyJoin>(op);
      PlanJoinSubqueries(join, join.condition, JoinSide::LEFT);
      break;
    }
    default:
      break;
  }
}

void RecursiveDependentJoinPlanner::PlanJoinChildFilters(LogicalOperator& op) {
  if (!HasJoinConditionExpressions(op.type)) {
    return;
  }

  auto& join = downCast<LogicalJoin>(op);
  for (auto& child : join.children) {
    if (child->type != LogicalOperatorType::LOGICAL_FILTER) {
      continue;
    }
    auto& filter = downCast<LogicalFilter>(*child);
    D_ASSERT(filter.children.size() == 1);
    if (PlanSubqueryConjunctsSeparately(
          filter, [&](std::unique_ptr<Expression>& expr,
                      std::unique_ptr<LogicalOperator>& filter_child) {
            binder.PlanSubqueries(expr, filter_child);
          })) {
      continue;
    }
    for (auto& expr : filter.expressions) {
      binder.PlanSubqueries(expr, filter.children[0]);
    }
  }
}

BindingReplacementGraph RecursiveDependentJoinPlanner::PlanOperator(
  std::unique_ptr<LogicalOperator>& op_ptr) {
  StackDepth::Check();
  PlanJoinChildFilters(*op_ptr);
  if (op_ptr->type == LogicalOperatorType::LOGICAL_ANY_JOIN &&
      downCast<LogicalAnyJoin>(*op_ptr).condition->HasSubquery()) {
    return PlanAnyJoinCondition(op_ptr);
  }
  const OutputValidation output_validation(*op_ptr);
  BindingReplacementGraph operator_replacements;
  if (!op_ptr->children.empty()) {
    // Collect all recursive CTEs during recursive descend
    if (op_ptr->type == LogicalOperatorType::LOGICAL_RECURSIVE_CTE ||
        op_ptr->type == LogicalOperatorType::LOGICAL_MATERIALIZED_CTE) {
      auto& rec_cte = downCast<LogicalCTE>(*op_ptr);
      binder.recursive_ctes[rec_cte.table_index] = op_ptr.get();
    }
    auto plan_conjunct = [&](std::unique_ptr<Expression>& expr,
                             std::unique_ptr<LogicalOperator>& filter_child) {
      root = std::move(filter_child);
      VisitExpression(&expr);
      filter_child = std::move(root);
    };
    if (HasJoinConditionExpressions(op_ptr->type)) {
      PlanJoinExpressions(*op_ptr);
    } else if (op_ptr->type != LogicalOperatorType::LOGICAL_FILTER ||
               !PlanSubqueryConjunctsSeparately(
                 downCast<LogicalFilter>(*op_ptr), plan_conjunct)) {
      for (idx_t i = 0; i < op_ptr->children.size(); i++) {
        root = std::move(op_ptr->children[i]);
        D_ASSERT(root);
        VisitOperatorExpressions(*op_ptr);
        op_ptr->children[i] = std::move(root);
      }
    }

    for (idx_t i = 0; i < op_ptr->children.size(); i++) {
      D_ASSERT(op_ptr->children[i]);
      if (!HasUnplannedSubqueries(*op_ptr->children[i])) {
        RegisterCTEs(*op_ptr->children[i]);
        continue;
      }
      ColumnBindingRewrite::RewriteChild(
        op_ptr, i,
        [&](std::unique_ptr<LogicalOperator>& child,
            BindingReplacementGraph& child_replacements) {
          child_replacements = PlanOperator(child);
          operator_replacements.Merge(child_replacements);
        });
    }
  }
  output_validation.Validate(*op_ptr, operator_replacements);
  return operator_replacements;
}

static bool OwnExpressionsHaveSubqueries(LogicalOperator& op) {
  bool result = false;
  LogicalOperatorVisitor::EnumerateExpressions(
    op, [&](std::unique_ptr<Expression>* expr) {
      result = result || (*expr)->HasSubquery();
    });
  return result;
}

#ifdef D_ASSERT_IS_ENABLED
static bool SubtreeHasSubqueries(LogicalOperator& op) {
  StackDepth::Check();
  return OwnExpressionsHaveSubqueries(op) ||
         absl::c_any_of(op.children,
                        [](const std::unique_ptr<LogicalOperator>& child) {
                          return SubtreeHasSubqueries(*child);
                        });
}
#endif

bool RecursiveDependentJoinPlanner::HasUnplannedSubqueries(
  LogicalOperator& op) {
  StackDepth::Check();
  auto entry = unplanned_subqueries.find(op);
  if (entry != unplanned_subqueries.end()) {
    D_ASSERT_V(entry->second || !SubtreeHasSubqueries(op));
    return entry->second;
  }
  bool result = OwnExpressionsHaveSubqueries(op);
  for (auto& child : op.children) {
    result = result || HasUnplannedSubqueries(*child);
  }
  unplanned_subqueries.emplace(op, result);
  return result;
}

void RecursiveDependentJoinPlanner::RegisterCTEs(LogicalOperator& op) {
  StackDepth::Check();
  if (op.type == LogicalOperatorType::LOGICAL_RECURSIVE_CTE ||
      op.type == LogicalOperatorType::LOGICAL_MATERIALIZED_CTE) {
    binder.recursive_ctes[downCast<LogicalCTE>(op).table_index] = &op;
  }
  for (auto& child : op.children) {
    RegisterCTEs(*child);
  }
}

BindingReplacementGraph RecursiveDependentJoinPlanner::PlanAnyJoinCondition(
  std::unique_ptr<LogicalOperator>& op_ptr) {
  const OutputValidation output_validation(*op_ptr);
  BindingReplacementGraph operator_replacements;

  for (idx_t child_index = 0; child_index < op_ptr->children.size();
       child_index++) {
    ColumnBindingRewrite::RewriteChild(
      op_ptr, child_index,
      [&](std::unique_ptr<LogicalOperator>& child,
          BindingReplacementGraph& child_replacements) {
        child_replacements = PlanOperator(child);
        operator_replacements.Merge(child_replacements);
      });
  }

  BindingReplacementGraph pair_replacements;
  if (TryRewritePairDependentJoinCondition(binder, op_ptr, pair_replacements)) {
    operator_replacements.Merge(pair_replacements);
    auto recursive_replacements = PlanOperator(op_ptr);
    operator_replacements.Merge(recursive_replacements);
    output_validation.Validate(*op_ptr, operator_replacements);
    return operator_replacements;
  }

  auto& join = downCast<LogicalAnyJoin>(*op_ptr);
  D_ASSERT(join.condition);
  PlanJoinSubqueries(join, join.condition, JoinSide::LEFT);
  for (idx_t child_index = 0; child_index < join.children.size();
       child_index++) {
    ColumnBindingRewrite::RewriteChild(
      op_ptr, child_index,
      [&](std::unique_ptr<LogicalOperator>& child,
          BindingReplacementGraph& child_replacements) {
        child_replacements = PlanOperator(child);
        operator_replacements.Merge(child_replacements);
      });
  }
  output_validation.Validate(*op_ptr, operator_replacements);
  return operator_replacements;
}

void RecursiveDependentJoinPlanner::Plan(Binder& binder,
                                         std::unique_ptr<LogicalOperator>& op) {
  RecursiveDependentJoinPlanner planner(binder);
  planner.PlanOperator(op);
}

std::unique_ptr<Expression> RecursiveDependentJoinPlanner::VisitReplace(
  BoundSubqueryExpression& expr, std::unique_ptr<Expression>* expr_ptr) {
  return binder.PlanSubquery(expr, root);
}

static bool ModifiesData(const LogicalOperator& op) {
  switch (op.type) {
    case LogicalOperatorType::LOGICAL_INSERT:
    case LogicalOperatorType::LOGICAL_UPDATE:
    case LogicalOperatorType::LOGICAL_DELETE:
    case LogicalOperatorType::LOGICAL_MERGE_INTO:
      return true;
    default:
      return absl::c_any_of(op.children,
                            [](const std::unique_ptr<LogicalOperator>& child) {
                              return ModifiesData(*child);
                            });
  }
}

static bool ReturnsOneRow(const LogicalOperator& op) {
  switch (op.type) {
    case LogicalOperatorType::LOGICAL_DUMMY_SCAN:
      return true;
    case LogicalOperatorType::LOGICAL_PROJECTION:
      return ReturnsOneRow(*op.children[0]);
    case LogicalOperatorType::LOGICAL_EXPRESSION_GET:
      return downCast<LogicalExpressionGet>(op).expressions.size() == 1 &&
             ReturnsOneRow(*op.children[0]);
    case LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY: {
      auto& aggregate = downCast<LogicalAggregate>(op);
      return aggregate.groups.empty() && aggregate.grouping_sets.size() <= 1;
    }
    default:
      return false;
  }
}

std::unique_ptr<Expression> Binder::PlanSubquery(
  BoundSubqueryExpression& expr, std::unique_ptr<LogicalOperator>& root) {
  D_ASSERT(root);
  // first we translate the QueryNode of the subquery into a logical plan
  auto subquery_root = std::move(expr.SubqueryMutable().plan);
  D_ASSERT(subquery_root);

  // now we actually flatten the subquery
  auto plan = std::move(subquery_root);
  const bool is_once = !expr.IsCorrelated() && ReturnsOneRow(*root);
  if (ModifiesData(*plan) && !is_once) {
    throw BinderException(
      "A function whose body modifies data cannot be called for each row of a "
      "query");
  }

  std::unique_ptr<Expression> result_expression;
  if (is_once || (!expr.IsCorrelated() &&
                  !(expr.IsPerCall() && plan->HasVolatileExpressions()))) {
    result_expression =
      PlanUncorrelatedSubquery(*this, expr, root, std::move(plan));
  } else {
    result_expression =
      PlanCorrelatedSubquery(*this, expr, root, std::move(plan));
  }
  return result_expression;
}

void Binder::PlanSubqueries(std::unique_ptr<Expression>& expr_ptr,
                            std::unique_ptr<LogicalOperator>& root) {
  if (!expr_ptr) {
    return;
  }
  auto& expr = *expr_ptr;
  // first visit the children of the node, if any
  ExpressionIterator::EnumerateChildren(
    expr,
    [&](std::unique_ptr<Expression>& expr) { PlanSubqueries(expr, root); });

  // check if this is a subquery node
  if (expr.GetExpressionClass() == ExpressionClass::BOUND_SUBQUERY) {
    auto& subquery = downCast<BoundSubqueryExpression>(expr);
    // subquery node! plan it
    expr_ptr = PlanSubquery(subquery, root);
  }
}

std::unique_ptr<LogicalOperator> Binder::PlanLateralJoin(
  std::unique_ptr<LogicalOperator> left, std::unique_ptr<LogicalOperator> right,
  CorrelatedColumns& correlated, JoinType join_type,
  std::unique_ptr<Expression> condition) {
  // scan the right operator for correlated columns
  // correlated LATERAL JOIN
  if (condition) {
    if (condition->HasSubquery()) {
      throw BinderException(
        *condition, "Subqueries are not supported in LATERAL join conditions");
    }
  }
  if (ModifiesData(*right)) {
    throw BinderException(
      "A function whose body modifies data cannot be called for each row of a "
      "query");
  }

  auto perform_delim = PerformDuplicateElimination(
    *this, correlated,
    right->HasVolatileExpressions() || (condition && condition->IsVolatile()));
  auto delim_join = CreateDuplicateEliminatedJoin(
    correlated, join_type, std::move(left), perform_delim);

  // Store all information required to perform UNNESTING later.
  delim_join->perform_delim = perform_delim;
  delim_join->any_join = false;
  delim_join->propagate_null_values = join_type != JoinType::INNER;
  delim_join->condition = std::move(condition);
  delim_join->AddChild(std::move(right));
  return std::move(delim_join);
}

}  // namespace duckdb
