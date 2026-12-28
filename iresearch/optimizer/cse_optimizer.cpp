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

namespace duckdb {

//! The CSENode contains information about a common subexpression; how many
//! times it occurs, and the column index in the underlying projection
struct CSENode {
  idx_t count;
  ProjectionIndex column_index;

  CSENode() : count(1), column_index() {}
};

struct CSENodeInfo {
  hash_t hash;
  idx_t subtree_end;
  bool is_volatile;
};

struct ConditionalExpression {
  std::reference_wrapper<const Expression> expr;
  idx_t position;
};

//! The CSEReplacementState
struct CSEReplacementState {
  std::vector<CSENodeInfo> nodes;
  std::vector<ConditionalExpression> conditional_expressions;
  //! The projection index of the new projection
  TableIndex projection_index;
  //! Map of expression -> CSENode
  expression_map_t<CSENode> expression_count;
  //! Map of column bindings to column indexes in the projection expression list
  column_binding_map_t<ProjectionIndex> column_map;
  //! The set of expressions of the resulting projection
  std::vector<std::unique_ptr<Expression>> expressions;
  //! Cached expressions that are kept around so the expression_map always
  //! contains valid expressions
  std::vector<std::unique_ptr<Expression>> cached_expressions;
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

static hash_t AddNodes(const Expression& expr,
                       std::vector<CSENodeInfo>& nodes) {
  const auto position = nodes.size();
  nodes.emplace_back();
  bool is_volatile = expr.IsNodeVolatile();
  const auto hash = expr.Hash([&](const Expression& child) {
    const auto child_position = nodes.size();
    const auto child_hash = AddNodes(child, nodes);
    is_volatile |= nodes[child_position].is_volatile;
    return child_hash;
  });
  nodes[position] = {hash, nodes.size(), is_volatile};
  return hash;
}

template<typename T, typename F>
static void VisitChildNodes(T& expr, const idx_t position,
                            const std::vector<CSENodeInfo>& nodes, F&& visit) {
  auto child_position = position + 1;
  ExpressionIterator::EnumerateChildren(expr, [&](auto& child) {
    visit(child, child_position);
    child_position = nodes[child_position].subtree_end;
  });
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
  const Expression& expr, const idx_t position, const bool conditional,
  CSEReplacementState& state) {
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
    const auto& info = state.nodes[position];
    if (!info.is_volatile) {
      const ExpressionKey key(expr, info.hash);
      // first time we encounter this expression, insert this node with [count =
      // 1] but only if it is not an interior argument of a short circuit
      // sensitive expression.
      const auto [node, inserted] =
        conditional ? std::pair(state.expression_count.find(key), false)
                    : state.expression_count.try_emplace(key);
      if (!inserted && node != state.expression_count.end()) {
        // we encountered this expression before, increment the occurrence count
        node->second.count++;
        return;
      }
    }
  }

  // If we have a function that uses short circuiting, then we can only extract
  // CSEs from the leftmost side of the argument tree (child_no == 0)
  const bool short_circuits = ShortCircuits(expr);
  bool short_circuited =
    expr.GetExpressionType() == ExpressionType::OPERATOR_TRY ||
    (expr.GetExpressionClass() == ExpressionClass::BOUND_FUNCTION &&
     expr.Cast<BoundFunctionExpression>().Function().GetLazyArguments());
  VisitChildNodes(
    expr, position, state.nodes,
    [&](const Expression& child, const idx_t child_position) {
      if (short_circuited && !conditional) {
        state.conditional_expressions.emplace_back(child, child_position);
      } else {
        CountExpressions(child, child_position, conditional, state);
      }
      short_circuited |= short_circuits;
    });
}

void CommonSubExpressionOptimizer::PerformCSEReplacement(
  std::unique_ptr<Expression>& expr_ptr, const idx_t position,
  CSEReplacementState& state) {
  Expression& expr = *expr_ptr;
  if (expr.GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF) {
    auto& bound_column_ref = expr.Cast<BoundColumnRefExpression>();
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
  auto entry = state.expression_count.find(
    ExpressionKey(expr, state.nodes[position].hash));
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
  VisitChildNodes(
    expr, position, state.nodes,
    [&](std::unique_ptr<Expression>& child, const idx_t child_position) {
      PerformCSEReplacement(child, child_position, state);
    });
}

void CommonSubExpressionOptimizer::ExtractCommonSubExpressions(
  LogicalOperator& op) {
  D_ASSERT(op.children.size() == 1);

  // first we count for each expression with children how many types it occurs
  CSEReplacementState state;
  LogicalOperatorVisitor::EnumerateExpressions(
    op, [&](std::unique_ptr<Expression>* child) {
      const auto position = state.nodes.size();
      AddNodes(**child, state.nodes);
      CountExpressions(**child, position, false, state);
    });
  for (auto& [expr, position] : state.conditional_expressions) {
    CountExpressions(expr, position, true, state);
  }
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

  idx_t position = 0;
  LogicalOperatorVisitor::EnumerateExpressions(
    op, [&](std::unique_ptr<Expression>* child) {
      PerformCSEReplacement(*child, position, state);
      position = state.nodes[position].subtree_end;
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
