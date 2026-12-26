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

#include "iresearch/optimizer/cse_optimizer.hpp"

#include "iresearch/planner/binder.hpp"
#include "iresearch/planner/column_binding_map.hpp"
#include "iresearch/planner/expression/bound_columnref_expression.hpp"
#include "iresearch/planner/expression/bound_function_expression.hpp"
#include "iresearch/planner/expression_iterator.hpp"
#include "iresearch/planner/operator/logical_projection.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

//! The CSENode contains information about a common subexpression; how many
//! times it occurs, and the column index in the underlying projection
struct CSENode {
  idx_t count;
  ProjectionIndex column_index;

  CSENode() : count(1), column_index() {}
};

struct CSEExpressionInfo {
  hash_t hash;
  bool is_volatile;
};

//! The CSEReplacementState
struct CSEReplacementState {
  irs::containers::FlatHashMap<const Expression*, CSEExpressionInfo> infos;
  //! The projection index of the new projection
  TableIndex projection_index;
  //! Map of expression -> CSENode
  hashed_expression_map_t<Expression, CSENode> expression_count;
  //! Map of column bindings to column indexes in the projection expression list
  column_binding_map_t<ProjectionIndex> column_map;
  //! The set of expressions of the resulting projection
  std::vector<std::unique_ptr<Expression>> expressions;
  //! Cached expressions that are kept around so the expression_map always
  //! contains valid expressions
  std::vector<std::unique_ptr<Expression>> cached_expressions;
  //! Short circuit argument tracking
  bool short_circuited = false;
};

void CommonSubExpressionOptimizer::VisitOperator(LogicalOperator& op) {
  switch (op.type) {
    case LogicalOperatorType::LOGICAL_PROJECTION:
    case LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY:
      ExtractCommonSubExpressions(op);
      break;
    default:
      break;
  }
  LogicalOperatorVisitor::VisitOperator(op);
}

static CSEExpressionInfo GetExpressionInfo(const Expression& expr,
                                           CSEReplacementState& state) {
  auto entry = state.infos.find(&expr);
  if (entry != state.infos.end()) {
    return entry->second;
  }
  CSEExpressionInfo info;
  info.hash = expr.Hash([&](const Expression& child) {
    return GetExpressionInfo(child, state).hash;
  });
  info.is_volatile = expr.IsVolatile([&](const Expression& child) {
    return GetExpressionInfo(child, state).is_volatile;
  });
  state.infos.emplace(&expr, info);
  return info;
}

static bool ShortCircuits(const Expression& expr) {
  switch (expr.GetExpressionClass()) {
    case ExpressionClass::BOUND_CONJUNCTION:
    case ExpressionClass::BOUND_CASE:
      return true;
    default:
      return expr.GetExpressionType() == ExpressionType::OPERATOR_COALESCE;
  }
}

void CommonSubExpressionOptimizer::CountExpressions(
  Expression& expr, CSEReplacementState& state) {
  // we only consider expressions with children for CSE elimination
  switch (expr.GetExpressionClass()) {
    case ExpressionClass::BOUND_COLUMN_REF:
    case ExpressionClass::BOUND_CONSTANT:
    case ExpressionClass::BOUND_PARAMETER:
    // a lambda has no value of its own, so there is nothing to share between
    // two occurrences of it
    case ExpressionClass::BOUND_LAMBDA:
      return;
    default:
      break;
  }
  if (expr.GetExpressionClass() != ExpressionClass::BOUND_AGGREGATE) {
    // we can't move aggregates to a projection, so we only consider the
    // children of the aggregate
    auto info = GetExpressionInfo(expr, state);
    if (!info.is_volatile) {
      HashedExpression<Expression> key{expr, info.hash};
      auto node = state.expression_count.find(key);
      if (node == state.expression_count.end()) {
        // first time we encounter this expression, insert this node with [count
        // = 1] but only if it is not an interior argument of a short circuit
        // sensitive expression.
        if (!state.short_circuited) {
          state.expression_count.emplace(key, CSENode());
        }
      } else {
        // we encountered this expression before, increment the occurrence count
        node->second.count++;
      }
    }
  }

  // If we have a function that uses short circuiting, then we can only extract
  // CSEs from the leftmost side of the argument tree (child_no == 0)
  const auto save_short_circuit = state.short_circuited;
  if (expr.GetExpressionType() == ExpressionType::OPERATOR_TRY ||
      (expr.GetExpressionClass() == ExpressionClass::BOUND_FUNCTION &&
       downCast<BoundFunctionExpression>(expr).Function().GetLazyArguments())) {
    state.short_circuited = true;
  }
  if (ShortCircuits(expr)) {
    ExpressionIterator::EnumerateChildren(expr, [&](Expression& child) {
      CountExpressions(child, state);
      state.short_circuited = true;
    });
  } else {
    // recursively count the children
    ExpressionIterator::EnumerateChildren(
      expr, [&](Expression& child) { CountExpressions(child, state); });
  }
  state.short_circuited = save_short_circuit;
}

void CommonSubExpressionOptimizer::PerformCSEReplacement(
  std::unique_ptr<Expression>& expr_ptr, CSEReplacementState& state) {
  Expression& expr = *expr_ptr;
  if (expr.GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF) {
    auto& bound_column_ref = downCast<BoundColumnRefExpression>(expr);
    // bound column ref, check if this one has already been recorded in the
    // expression list
    auto column_entry = state.column_map.find(bound_column_ref.Binding());
    if (column_entry == state.column_map.end()) {
      // not there yet: push the expression
      auto new_col_ref = std::make_unique<BoundColumnRefExpression>(
        bound_column_ref.GetAlias(), bound_column_ref.GetReturnType(),
        bound_column_ref.Binding());
      auto new_column_index = ColumnBinding::PushExpression(
        state.expressions, std::move(new_col_ref));
      state.column_map[bound_column_ref.Binding()] = new_column_index;
      bound_column_ref.BindingMutable() =
        ColumnBinding(state.projection_index, new_column_index);
    } else {
      // else: just update the column binding!
      bound_column_ref.BindingMutable() =
        ColumnBinding(state.projection_index, column_entry->second);
    }
    return;
  }
  // check if this child is eligible for CSE elimination
  auto info = state.infos.find(&expr);
  auto entry = info == state.infos.end()
                 ? state.expression_count.end()
                 : state.expression_count.find(
                     HashedExpression<Expression>{expr, info->second.hash});
  if (entry != state.expression_count.end()) {
    auto& node = entry->second;
    if (node.count > 1) {
      // this expression occurs more than once! push it into the projection
      // check if it has already been pushed into the projection
      auto alias = expr.GetAlias();
      auto type = expr.GetReturnType();
      if (!node.column_index.IsValid()) {
        // has not been pushed yet: push it
        node.column_index =
          ColumnBinding::PushExpression(state.expressions, std::move(expr_ptr));
      } else {
        state.cached_expressions.push_back(std::move(expr_ptr));
      }
      // replace the original expression with a bound column ref
      expr_ptr = std::make_unique<BoundColumnRefExpression>(
        alias, type, ColumnBinding(state.projection_index, node.column_index));
      return;
    }
  }
  // this expression only occurs once, we can't perform CSE elimination
  // look into the children to see if we can replace them
  ExpressionIterator::EnumerateChildren(
    expr, [&](std::unique_ptr<Expression>& child) {
      PerformCSEReplacement(child, state);
    });
}

void CommonSubExpressionOptimizer::ExtractCommonSubExpressions(
  LogicalOperator& op) {
  D_ASSERT(op.children.size() == 1);

  // first we count for each expression with children how many types it occurs
  CSEReplacementState state;
  LogicalOperatorVisitor::EnumerateExpressions(
    op, [&](std::unique_ptr<Expression>* child) {
      CountExpressions(**child, state);
    });
  // check if there are any expressions to extract
  bool perform_replacement = false;
  for (auto& expr : state.expression_count) {
    if (expr.second.count > 1) {
      perform_replacement = true;
      break;
    }
  }
  if (!perform_replacement) {
    // no CSEs to extract
    return;
  }
  state.projection_index = binder.GenerateTableIndex();
  // we found common subexpressions to extract
  // now we iterate over all the expressions and perform the actual CSE
  // elimination

  LogicalOperatorVisitor::EnumerateExpressions(
    op, [&](std::unique_ptr<Expression>* child) {
      PerformCSEReplacement(*child, state);
    });
  D_ASSERT(state.expressions.size() > 0);
  // create a projection node as the child of this node
  auto projection = std::make_unique<LogicalProjection>(
    state.projection_index, std::move(state.expressions));
  if (op.children[0]->has_estimated_cardinality) {
    projection->SetEstimatedCardinality(op.children[0]->estimated_cardinality);
  }
  projection->children.push_back(std::move(op.children[0]));
  op.children[0] = std::move(projection);
}

}  // namespace duckdb
