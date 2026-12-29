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

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/execution/expression/executor.hpp"
#include "server/optimizer/optimizer.hpp"
#include "server/planner/binder.hpp"
#include "server/planner/expression/columnref.hpp"
#include "server/planner/expression/comparison.hpp"
#include "server/planner/expression/conjunction.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/expression/function.hpp"
#include "server/planner/expression/iterator.hpp"
#include "server/planner/expression_binder/lateral.hpp"
#include "server/planner/operator/any_join.hpp"
#include "server/planner/operator/comparison_join.hpp"
#include "server/planner/operator/cross_product.hpp"
#include "server/planner/operator/dependent_join.hpp"
#include "server/planner/operator/filter.hpp"
#include "server/planner/operator/positional_join.hpp"
#include "server/planner/tableref/join.hpp"

namespace duckdb {

//! Check if a filter can be safely pushed to the left child
//! This is used ONLY for join conditions in the ON clause, not for WHERE clause
//! filters. The logic determines whether a condition that references only the
//! left side can be pushed down as a filter on the left child operator.
static bool CanPushToLeftChild(JoinType type, JoinRefType ref_type) {
  // Unsupported arbitrary predicates for some ASOF types
  if (ref_type == JoinRefType::ASOF && type != JoinType::INNER &&
      type != JoinType::LEFT) {
    return false;
  }

  switch (type) {
    case JoinType::INNER:
    case JoinType::SEMI:
    case JoinType::RIGHT:
      return true;
    case JoinType::ANTI:
    case JoinType::LEFT:
    case JoinType::OUTER:
      return false;
    default:
      return false;
  }
}

//! Check if a filter can be safely pushed to the right child
//! This is used ONLY for join conditions in the ON clause, not for WHERE clause
//! filters. The logic determines whether a condition that references only the
//! right side can be pushed down as a filter on the right child operator.
static bool CanPushToRightChild(JoinType type, JoinRefType ref_type) {
  // Unsupported arbitrary predicates for some ASOF types
  if (ref_type == JoinRefType::ASOF && type != JoinType::INNER &&
      type != JoinType::LEFT) {
    return false;
  }

  switch (type) {
    case JoinType::INNER:
    case JoinType::SEMI:
    case JoinType::ANTI:
    case JoinType::LEFT:
      return true;
    case JoinType::RIGHT:
    case JoinType::OUTER:
      return false;
    default:
      return false;
  }
}

//! Push a filter expression to a child operator
static void PushFilterToChild(std::unique_ptr<LogicalOperator>& child,
                              std::unique_ptr<Expression>& expr) {
  if (child->type != LogicalOperatorType::LOGICAL_FILTER) {
    auto filter = std::make_unique<LogicalFilter>();
    filter->AddChild(std::move(child));
    child = std::move(filter);
  }

  auto& filter = downCast<LogicalFilter>(*child);
  filter.expressions.push_back(std::move(expr));
}

//! Check if a foldable expression evaluates to TRUE and can be eliminated
static bool CanEliminate(ClientContext& context, JoinType type,
                         std::unique_ptr<Expression>& expr) {
  if (!expr->IsFoldable()) {
    return false;
  }

  Value result;
  if (!ExpressionExecutor::TryEvaluateFoldable(context, *expr, result)) {
    return false;
  }

  if (result.IsNull()) {
    return false;
  }

  bool is_true = (result == Value(true));

  if (is_true) {
    switch (type) {
      case JoinType::INNER:
      case JoinType::LEFT:
      case JoinType::RIGHT:
      case JoinType::SEMI:
      case JoinType::ANTI:
      case JoinType::OUTER:
        return true;
      default:
        return false;
    }
  }

  return false;
}

//! Only use conditions that are valid for the join ref type
static bool IsJoinTypeCondition(const JoinRefType ref_type,
                                const ExpressionType expr_type) {
  switch (ref_type) {
    case JoinRefType::ASOF:
      switch (expr_type) {
        case ExpressionType::COMPARE_EQUAL:
        case ExpressionType::COMPARE_NOT_DISTINCT_FROM:
        case ExpressionType::COMPARE_GREATERTHANOREQUALTO:
        case ExpressionType::COMPARE_GREATERTHAN:
        case ExpressionType::COMPARE_LESSTHANOREQUALTO:
        case ExpressionType::COMPARE_LESSTHAN:
          return true;
        default:
          return false;
      }
    default:
      return true;
  }
}

//! Check an expression is a usable comparison expression
static bool IsComparisonExpression(const Expression& expr) {
  switch (expr.GetExpressionType()) {
    case ExpressionType::COMPARE_EQUAL:
    case ExpressionType::COMPARE_NOTEQUAL:
    case ExpressionType::COMPARE_LESSTHAN:
    case ExpressionType::COMPARE_GREATERTHAN:
    case ExpressionType::COMPARE_LESSTHANOREQUALTO:
    case ExpressionType::COMPARE_GREATERTHANOREQUALTO:
    case ExpressionType::COMPARE_NOT_DISTINCT_FROM:
    case ExpressionType::COMPARE_DISTINCT_FROM:
      return true;
    default:
      return false;
  }
}

//! Create a JoinCondition from a comparison
static bool CreateJoinCondition(
  Expression& expr,
  const irs::containers::FlatHashSet<TableIndex>& left_bindings,
  const irs::containers::FlatHashSet<TableIndex>& right_bindings,
  std::vector<JoinCondition>& conditions) {
  // comparison
  auto& comparison = downCast<BoundFunctionExpression>(expr);
  auto& left_expr = BoundComparisonExpression::Left(comparison);
  auto& right_expr = BoundComparisonExpression::Right(comparison);
  auto left_side =
    JoinSide::GetJoinSide(left_expr, left_bindings, right_bindings);
  auto right_side =
    JoinSide::GetJoinSide(right_expr, left_bindings, right_bindings);
  const bool normal =
    (left_side == JoinSide::LEFT || left_side == JoinSide::NONE) &&
    (right_side == JoinSide::RIGHT || right_side == JoinSide::NONE);
  const bool reversed =
    (left_side == JoinSide::RIGHT || left_side == JoinSide::NONE) &&
    (right_side == JoinSide::LEFT || right_side == JoinSide::NONE);
  if (normal || reversed) {
    // join condition can be divided in a left/right side
    auto comp_type = expr.GetExpressionType();
    auto left = std::move(BoundComparisonExpression::LeftMutable(comparison));
    auto right = std::move(BoundComparisonExpression::RightMutable(comparison));
    if (!normal) {
      // left = right, right = left, flip the comparison symbol and reverse
      // sides
      std::swap(left, right);
      comp_type = FlipComparisonExpression(comp_type);
    }
    conditions.push_back(
      JoinCondition(std::move(left), std::move(right), comp_type));
    return true;
  }
  return false;
}

//! Extract join conditions, pushing single-side filters to children when it's
//! safe
void LogicalComparisonJoin::ExtractJoinConditions(
  ClientContext& context, JoinType type, JoinRefType ref_type,
  std::unique_ptr<LogicalOperator>& left_child,
  std::unique_ptr<LogicalOperator>& right_child,
  const irs::containers::FlatHashSet<TableIndex>& left_bindings,
  const irs::containers::FlatHashSet<TableIndex>& right_bindings,
  std::vector<std::unique_ptr<Expression>>& expressions,
  std::vector<JoinCondition>& conditions) {
  for (auto& expr : expressions) {
    auto side = JoinSide::GetJoinSide(*expr, left_bindings, right_bindings);

    if (side == JoinSide::NONE) {
      if (CanEliminate(context, type, expr)) {
        continue;
      }
    } else if (side == JoinSide::LEFT) {
      if (CanPushToLeftChild(type, ref_type)) {
        PushFilterToChild(left_child, expr);
        continue;
      }
    } else if (side == JoinSide::RIGHT) {
      if (CanPushToRightChild(type, ref_type)) {
        PushFilterToChild(right_child, expr);
        continue;
      }
    }
    if (side == JoinSide::BOTH || type == JoinType::MARK) {
      if (IsComparisonExpression(*expr) &&
          IsJoinTypeCondition(ref_type, expr->GetExpressionType()) &&
          CreateJoinCondition(*expr, left_bindings, right_bindings,
                              conditions)) {
        continue;
      }
    }

    conditions.emplace_back(std::move(expr));
  }
}

void LogicalComparisonJoin::ExtractJoinConditions(
  ClientContext& context, JoinType type, JoinRefType ref_type,
  std::unique_ptr<LogicalOperator>& left_child,
  std::unique_ptr<LogicalOperator>& right_child,
  std::vector<std::unique_ptr<Expression>>& expressions,
  std::vector<JoinCondition>& conditions) {
  irs::containers::FlatHashSet<TableIndex> left_bindings, right_bindings;
  LogicalJoin::GetTableReferences(*left_child, left_bindings);
  LogicalJoin::GetTableReferences(*right_child, right_bindings);
  return ExtractJoinConditions(context, type, ref_type, left_child, right_child,
                               left_bindings, right_bindings, expressions,
                               conditions);
}

void LogicalComparisonJoin::ExtractJoinConditions(
  ClientContext& context, JoinType type, JoinRefType ref_type,
  std::unique_ptr<LogicalOperator>& left_child,
  std::unique_ptr<LogicalOperator>& right_child,
  std::unique_ptr<Expression> condition,
  std::vector<JoinCondition>& conditions) {
  // split the expressions by the AND clause
  std::vector<std::unique_ptr<Expression>> expressions;
  expressions.push_back(std::move(condition));
  LogicalFilter::SplitPredicates(expressions);
  return ExtractJoinConditions(context, type, ref_type, left_child, right_child,
                               expressions, conditions);
}

//! Create the join operator based on conditions and join type
std::unique_ptr<LogicalOperator> LogicalComparisonJoin::CreateJoin(
  JoinType type, JoinRefType ref_type,
  std::unique_ptr<LogicalOperator> left_child,
  std::unique_ptr<LogicalOperator> right_child,
  std::vector<JoinCondition> conditions) {
  // separate comparison and non-comparison conditions for validation
  std::vector<JoinCondition> comparison_conditions;
  std::vector<JoinCondition> non_comparison_conditions;
  for (auto& cond : conditions) {
    if (cond.IsComparison()) {
      comparison_conditions.push_back(std::move(cond));
    } else {
      non_comparison_conditions.push_back(std::move(cond));
    }
  }

  // validate ASOF join conditions
  auto is_asof = (ref_type == JoinRefType::ASOF);
  if (is_asof) {
    switch (type) {
      case JoinType::RIGHT:
      case JoinType::OUTER:
        // We can't (yet) support arbitrary predicates with some ASOF joins
        if (!non_comparison_conditions.empty()) {
          THROW_SQL_ERROR(
            ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
            ERR_MSG("Unsupported ASOF JOIN type (", magic_enum::enum_name(type),
                    ") with arbitrary predicate"));
        }
        break;
      case JoinType::SEMI:
      case JoinType::ANTI:
        // For these join types, we can use a regular join because the RHS match
        // is not important But we will verify the requirements of an ASOF.
        is_asof = false;
        ref_type = JoinRefType::REGULAR;
        break;
      default:
        break;
    }
    idx_t asof_idx = comparison_conditions.size();
    for (size_t c = 0; c < comparison_conditions.size(); ++c) {
      auto& cond = comparison_conditions[c];
      switch (cond.GetComparisonType()) {
        case ExpressionType::COMPARE_EQUAL:
        case ExpressionType::COMPARE_NOT_DISTINCT_FROM:
          break;
        case ExpressionType::COMPARE_GREATERTHANOREQUALTO:
        case ExpressionType::COMPARE_GREATERTHAN:
        case ExpressionType::COMPARE_LESSTHANOREQUALTO:
        case ExpressionType::COMPARE_LESSTHAN:
          if (asof_idx < comparison_conditions.size()) {
            THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                            ERR_MSG("Multiple ASOF JOIN inequalities"));
          }
          asof_idx = c;
          break;
        default:
          THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                          ERR_MSG("Invalid ASOF JOIN comparison"));
      }
    }
    if (asof_idx >= comparison_conditions.size()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                      ERR_MSG("Missing ASOF JOIN inequality"));
    }
  }

  // Reconstruct full conditions vector
  std::vector<JoinCondition> all_conditions;
  for (auto& cond : comparison_conditions) {
    all_conditions.push_back(std::move(cond));
  }
  for (auto& cond : non_comparison_conditions) {
    all_conditions.push_back(std::move(cond));
  }

  // what type of join to create now?
  // Case 1: ASOF join - use comparison join (all conditions already in vector)
  if (is_asof) {
    auto asof_join = std::make_unique<LogicalComparisonJoin>(
      type, LogicalOperatorType::LOGICAL_ASOF_JOIN);
    asof_join->conditions = std::move(all_conditions);
    asof_join->children.push_back(std::move(left_child));
    asof_join->children.push_back(std::move(right_child));
    return std::move(asof_join);
  }

  // Case 2: No comparison conditions - use any join
  if (comparison_conditions.empty()) {
    if (all_conditions.empty()) {
      all_conditions.emplace_back(
        std::make_unique<BoundConstantExpression>(Value::BOOLEAN(true)));
    }

    auto any_join = std::make_unique<LogicalAnyJoin>(type);
    any_join->children.push_back(std::move(left_child));
    any_join->children.push_back(std::move(right_child));
    any_join->condition =
      JoinCondition::CreateExpression(std::move(all_conditions));
    return std::move(any_join);
  }

  // Case 3: Has comparison conditions - Use comparison join
  auto comp_join = std::make_unique<LogicalComparisonJoin>(
    type, LogicalOperatorType::LOGICAL_COMPARISON_JOIN);
  comp_join->conditions = std::move(all_conditions);
  comp_join->children.push_back(std::move(left_child));
  comp_join->children.push_back(std::move(right_child));

  return std::move(comp_join);
}

static bool HasCorrelatedColumns(const Expression& root_expr) {
  bool has_correlated_columns = false;
  ExpressionIterator::VisitExpression<BoundColumnRefExpression>(
    root_expr, [&](const BoundColumnRefExpression& colref) {
      if (colref.Depth() > 0) {
        has_correlated_columns = true;
      }
    });
  return has_correlated_columns;
}

static bool IsDependentCondition(const Expression& expr) {
  return expr.HasSubquery() || HasCorrelatedColumns(expr);
}

//! Push the conjuncts of a non-inner join condition that reference a single
//! side into that child Returns the remaining conjuncts, which have to be
//! evaluated by the join
static std::unique_ptr<Expression> PushSingleSideConjuncts(
  JoinType type, JoinRefType ref_type,
  std::unique_ptr<LogicalOperator>& left_child,
  std::unique_ptr<LogicalOperator>& right_child,
  std::unique_ptr<Expression> condition) {
  irs::containers::FlatHashSet<TableIndex> left_bindings, right_bindings;
  LogicalJoin::GetTableReferences(*left_child, left_bindings);
  LogicalJoin::GetTableReferences(*right_child, right_bindings);

  std::vector<std::unique_ptr<Expression>> expressions;
  expressions.push_back(std::move(condition));
  LogicalFilter::SplitPredicates(expressions);
  std::vector<std::unique_ptr<Expression>> remaining;
  for (auto& expr : expressions) {
    auto side = JoinSide::GetJoinSide(*expr, left_bindings, right_bindings);
    if (side == JoinSide::LEFT && CanPushToLeftChild(type, ref_type)) {
      PushFilterToChild(left_child, expr);
    } else if (side == JoinSide::RIGHT && CanPushToRightChild(type, ref_type)) {
      PushFilterToChild(right_child, expr);
    } else {
      remaining.push_back(std::move(expr));
    }
  }
  if (remaining.empty()) {
    return std::make_unique<BoundConstantExpression>(Value::BOOLEAN(true));
  }
  return BoundConjunctionExpression::Create(ExpressionType::CONJUNCTION_AND,
                                            std::move(remaining));
}

std::unique_ptr<LogicalOperator> LogicalComparisonJoin::CreateJoin(
  ClientContext& context, JoinType type, JoinRefType reftype,
  std::unique_ptr<LogicalOperator> left_child,
  std::unique_ptr<LogicalOperator> right_child,
  std::unique_ptr<Expression> condition) {
  std::vector<JoinCondition> conditions;
  LogicalComparisonJoin::ExtractJoinConditions(
    context, type, reftype, left_child, right_child, std::move(condition),
    conditions);
  return LogicalComparisonJoin::CreateJoin(type, reftype, std::move(left_child),
                                           std::move(right_child),
                                           std::move(conditions));
}

static void PlanMarkJoin(LogicalOperator& op) {
  if (op.type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
    auto& join = downCast<LogicalComparisonJoin>(op);
    if (join.TryGetMarkJoinGroupTypes(join.mark_types)) {
      return;
    }
    bool all_equal = !join.conditions.empty();
    bool all_null_safe = all_equal;
    for (auto& condition : join.conditions) {
      if (!condition.IsComparison()) {
        all_equal = all_null_safe = false;
        break;
      }
      all_equal &=
        condition.GetComparisonType() == ExpressionType::COMPARE_EQUAL;
      all_null_safe &= condition.GetComparisonType() ==
                       ExpressionType::COMPARE_NOT_DISTINCT_FROM;
    }
    if (all_equal || all_null_safe ||
        (join.conditions.size() == 1 && join.conditions[0].IsComparison())) {
      return;
    }
  }
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                  ERR_MSG("Unsupported explicit MARK join conditions"));
}

std::unique_ptr<LogicalOperator> Binder::CreatePlan(BoundJoinRef& ref) {
  auto old_is_outside_flattened = is_outside_flattened;
  // Plan laterals from outermost to innermost
  if (ref.lateral) {
    // Set the flag to ensure that children do not flatten before the root
    is_outside_flattened = false;
  }
  auto left = std::move(ref.left.plan);
  auto right = std::move(ref.right.plan);
  is_outside_flattened = old_is_outside_flattened;

  // For joins, depth of the bindings will be one higher on the right because of
  // the lateral binder If the current join does not have correlations between
  // left and right, then the right bindings have depth 1 too high and can be
  // reduced by 1 throughout
  if (!ref.lateral && !ref.correlated_columns.empty()) {
    LateralBinder::ReduceExpressionDepth(*right, ref.correlated_columns);
  }

  if (ref.lateral) {
    if (ref.type == JoinType::MARK) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                      ERR_MSG("Unsupported explicit MARK join conditions"));
    }
    auto new_plan =
      PlanLateralJoin(std::move(left), std::move(right), ref.correlated_columns,
                      ref.type, std::move(ref.condition));
    downCast<LogicalDependentJoin>(*new_plan).left_per_outer_row =
      ref.left_per_outer_row;
    return new_plan;
  }
  switch (ref.ref_type) {
    case JoinRefType::CROSS:
      return LogicalCrossProduct::Create(std::move(left), std::move(right));
    case JoinRefType::POSITIONAL:
      return LogicalPositionalJoin::Create(std::move(left), std::move(right));
    default:
      break;
  }
  if (ref.type == JoinType::RIGHT_SEMI || ref.type == JoinType::RIGHT_ANTI) {
    ref.type = InverseJoinType(ref.type);
    std::swap(left, right);
  }
  auto has_dependent_condition = ref.ref_type == JoinRefType::REGULAR &&
                                 ref.type != JoinType::INNER &&
                                 IsDependentCondition(*ref.condition);
  if (has_dependent_condition) {
    // only the conjuncts that remain at the join need dependent join planning
    ref.condition = PushSingleSideConjuncts(ref.type, ref.ref_type, left, right,
                                            std::move(ref.condition));
    has_dependent_condition = IsDependentCondition(*ref.condition);
  }
  if (!has_dependent_condition && ref.type == JoinType::RIGHT &&
      ref.ref_type != JoinRefType::ASOF &&
      !Optimizer::OptimizerDisabled(context,
                                    OptimizerType::BUILD_SIDE_PROBE_SIDE)) {
    // Binding follows the syntactic order. Normalize finalized RIGHT joins only
    // after both sides and ON are bound.
    ref.type = JoinType::LEFT;
    std::swap(left, right);
  }
  if (ref.type == JoinType::INNER && IsDependentCondition(*ref.condition) &&
      ref.ref_type == JoinRefType::REGULAR) {
    // inner join, generate a cross product + filter
    // this will be later turned into a proper join by the join order optimizer
    auto root = LogicalCrossProduct::Create(std::move(left), std::move(right));

    auto filter = std::make_unique<LogicalFilter>(std::move(ref.condition));
    // visit the expressions in the filter
    for (auto& expression : filter->expressions) {
      PlanSubqueries(expression, root);
    }
    filter->AddChild(std::move(root));
    return std::move(filter);
  }
  if (has_dependent_condition) {
    if (ref.type == JoinType::MARK) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                      ERR_MSG("Unsupported explicit MARK join conditions"));
    }
    auto join = std::make_unique<LogicalAnyJoin>(ref.type);
    join->children.push_back(std::move(left));
    join->children.push_back(std::move(right));
    join->condition = std::move(ref.condition);
    join->mark_index = ref.mark_index;
    return std::move(join);
  }
  // now create the join operator from the join condition
  auto result = LogicalComparisonJoin::CreateJoin(
    context, ref.type, ref.ref_type, std::move(left), std::move(right),
    std::move(ref.condition));
  if (ref.type == JoinType::MARK) {
    downCast<LogicalJoin>(*result).mark_index = ref.mark_index;
    PlanMarkJoin(*result);
  }
  return result;
}

}  // namespace duckdb
