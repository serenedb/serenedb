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

#include "server/optimizer/in_clause_rewriter.hpp"

#include "iresearch/utils/meta/down_cast.hpp"
#include "server/execution/expression/constant_in_list.hpp"
#include "server/execution/expression/executor.hpp"
#include "server/optimizer/optimizer.hpp"
#include "server/planner/binder.hpp"
#include "server/planner/expression/barrier.hpp"
#include "server/planner/expression/comparison.hpp"
#include "server/planner/expression/conjunction.hpp"
#include "server/planner/expression/iterator.hpp"
#include "server/planner/expression/operator.hpp"
#include "server/planner/operator/column_data_get.hpp"
#include "server/planner/operator/comparison_join.hpp"
#include "server/planner/operator/filter.hpp"
#include "server/planner/operator/get.hpp"

namespace duckdb {

bool InClauseRewriter::HasRewritableInClause(const Expression& expr) {
  if (expr.GetExpressionClass() == ExpressionClass::BOUND_OPERATOR &&
      (expr.GetExpressionType() == ExpressionType::COMPARE_IN ||
       expr.GetExpressionType() == ExpressionType::COMPARE_NOT_IN)) {
    auto& op = downCast<BoundOperatorExpression>(expr);
    if (op.GetChildren().size() >=
        InClauseRewriter::IN_CLAUSE_REWRITE_THRESHOLD) {
      bool all_foldable = true;
      for (idx_t child_idx = 1; child_idx < op.GetChildren().size();
           child_idx++) {
        if (!op.GetChildren()[child_idx]->IsFoldable()) {
          all_foldable = false;
          break;
        }
      }
      if (all_foldable) {
        return true;
      }
    }
  }
  bool result = false;
  ExpressionIterator::EnumerateChildren(expr, [&](const Expression& child) {
    if (!result && HasRewritableInClause(child)) {
      result = true;
    }
  });
  return result;
}

std::unique_ptr<LogicalOperator> InClauseRewriter::Rewrite(
  std::unique_ptr<LogicalOperator> op) {
  switch (op->type) {
    case LogicalOperatorType::LOGICAL_PROJECTION:
    case LogicalOperatorType::LOGICAL_FILTER: {
      current_op = op.get();
      root = std::move(op->children[0]);
      for (auto& expression : op->expressions) {
        if (expression) {
          current_condition = &expression;
          VisitExpression(&expression);
        }
      }
      std::erase(op->expressions, nullptr);
      op->children[0] = std::move(root);
      break;
    }
    default:
      break;
  }

  for (auto& child : op->children) {
    child = Rewrite(std::move(child));
  }
  return op;
}

void InClauseRewriter::VisitExpressionChildren(Expression& expression) {
  const bool outer_guarded = guarded;
  idx_t child_no = 0;
  ExpressionIterator::EnumerateChildren(
    expression, [&](std::unique_ptr<Expression>& child) {
      guarded = outer_guarded ||
                ExpressionIterator::IsGuarded(expression, *child, child_no++);
      VisitExpression(&child);
    });
  guarded = outer_guarded;
}

void InClauseRewriter::PlaceOtherConditionsBelow() {
  auto below = std::make_unique<LogicalFilter>();
  bool comes_first = true;
  for (auto& condition : current_op->expressions) {
    if (&condition == current_condition.get()) {
      comes_first = false;
    } else if (condition &&
               (comes_first || (!condition->IsObservable() &&
                                !ExpressionBarrier::Contains(*condition)))) {
      below->expressions.push_back(std::move(condition));
    }
  }
  if (!below->expressions.empty()) {
    below->AddChild(std::move(root));
    root = std::move(below);
  }
}

static bool ContainsInClause(const Expression& expr) {
  return expr.GetExpressionType() == ExpressionType::COMPARE_IN ||
         expr.GetExpressionType() == ExpressionType::COMPARE_NOT_IN ||
         ExpressionIterator::AnyChild(expr, ContainsInClause);
}

std::unique_ptr<Expression> InClauseRewriter::VisitReplace(
  BoundOperatorExpression& expr, std::unique_ptr<Expression>* expr_ptr) {
  if (expr.GetExpressionType() != ExpressionType::COMPARE_IN &&
      expr.GetExpressionType() != ExpressionType::COMPARE_NOT_IN) {
    return nullptr;
  }
  D_ASSERT(root);
  auto in_type = expr.GetChildrenMutable()[0]->GetReturnType();
  bool is_regular_in = expr.GetExpressionType() == ExpressionType::COMPARE_IN;
  bool all_scalar = true;
  // IN clause with many children: try to generate a mark join that replaces
  // this IN expression we can only do this if the expressions in the expression
  // list are scalar
  for (idx_t i = 1; i < expr.GetChildrenMutable().size(); i++) {
    if (!expr.GetChildrenMutable()[i]->IsFoldable()) {
      // non-scalar expression
      all_scalar = false;
    }
  }
  if (expr.GetChildrenMutable().size() >= IN_CLAUSE_REWRITE_THRESHOLD &&
      expr.GetChildrenMutable().size() - 1 <= ConstantInList::MAX_CONSTANTS &&
      ConstantInList::Supports(in_type)) {
    bool all_constant = true;
    for (idx_t i = 1; i < expr.GetChildrenMutable().size(); i++) {
      auto& child = *expr.GetChildrenMutable()[i];
      all_constant &=
        child.GetExpressionClass() == ExpressionClass::BOUND_CONSTANT &&
        child.GetReturnType() == in_type;
    }
    if (all_constant) {
      return nullptr;
    }
  }
  const auto& operand = *expr.GetChildren()[0];
  const bool long_list =
    expr.GetChildren().size() >= IN_CLAUSE_REWRITE_THRESHOLD && all_scalar;
  const bool is_observable = operand.IsObservable();
  const bool rewrite_to_join = long_list && !(guarded && is_observable);
  const bool one_value = expr.GetChildren().size() == 2;
  const bool copies_operand = !rewrite_to_join && !one_value;
  if (copies_operand &&
      (long_list || operand.IsVolatile() || ContainsInClause(operand))) {
    return nullptr;
  }
  if (!rewrite_to_join) {
    VisitExpressionChildren(expr);
  }
  if (one_value) {
    // only one child
    // IN: turn into X = 1
    // NOT IN: turn into X <> 1
    return BoundComparisonExpression::Create(
      is_regular_in ? ExpressionType::COMPARE_EQUAL
                    : ExpressionType::COMPARE_NOTEQUAL,
      std::move(expr.GetChildrenMutable()[0]),
      std::move(expr.GetChildrenMutable()[1]));
  }
  if (copies_operand) {
    // low amount of children or not all scalar
    // IN: turn into (X = 1 OR X = 2 OR X = 3...)
    // NOT IN: turn into (X <> 1 AND X <> 2 AND X <> 3 ...)
    auto conjunction = std::make_unique<BoundConjunctionExpression>(
      is_regular_in ? ExpressionType::CONJUNCTION_OR
                    : ExpressionType::CONJUNCTION_AND);
    for (idx_t i = 1; i < expr.GetChildrenMutable().size(); i++) {
      conjunction->GetChildrenMutable().push_back(
        BoundComparisonExpression::Create(
          is_regular_in ? ExpressionType::COMPARE_EQUAL
                        : ExpressionType::COMPARE_NOTEQUAL,
          expr.GetChildrenMutable()[0]->Copy(),
          std::move(expr.GetChildrenMutable()[i])));
    }
    return std::move(conjunction);
  }
  // IN clause with many constant children
  // generate a mark join that replaces this IN expression
  // first generate a ColumnDataCollection from the set of expressions
  std::vector<LogicalType> types = {in_type};
  auto collection = std::make_unique<ColumnDataCollection>(context, types);
  ColumnDataAppendState append_state;
  collection->InitializeAppend(append_state);

  DataChunk chunk;
  chunk.Initialize(context, types);
  for (idx_t i = 1; i < expr.GetChildrenMutable().size(); i++) {
    // resolve this expression to a constant
    Value value;
    if (!ExpressionExecutor::TryEvaluateFoldable(
          context, *expr.GetChildrenMutable()[i], value)) {
      // error while evaluating scalar
      return nullptr;
    }
    chunk.data[0].Append(value);
    if (chunk.size() == STANDARD_VECTOR_SIZE ||
        i + 1 == expr.GetChildrenMutable().size()) {
      // chunk full: append to chunk collection
      collection->Append(append_state, chunk);
      chunk.Reset();
    }
  }
  // now generate a ChunkGet that scans this collection
  auto chunk_index = optimizer.binder.GenerateTableIndex();
  auto chunk_scan = std::make_unique<LogicalColumnDataGet>(
    chunk_index, types, std::move(collection));

  if (is_observable &&
      current_op->type == LogicalOperatorType::LOGICAL_FILTER) {
    PlaceOtherConditionsBelow();
  }
  // then we generate the MARK join with the chunk scan on the RHS
  auto mark_index = optimizer.binder.GenerateTableIndex();
  auto join = std::make_unique<LogicalComparisonJoin>(JoinType::MARK);
  join->mark_index = mark_index;
  join->AddChild(std::move(root));
  join->AddChild(std::move(chunk_scan));
  // create the JOIN condition
  JoinCondition cond(std::move(expr.GetChildrenMutable()[0]),
                     std::make_unique<BoundColumnRefExpression>(
                       in_type, ColumnBinding(chunk_index, ProjectionIndex(0))),
                     ExpressionType::COMPARE_EQUAL);
  join->conditions.push_back(std::move(cond));
  root = std::move(join);

  if (current_op->type == LogicalOperatorType::LOGICAL_FILTER) {
    // project out the mark index again
    auto& filter = downCast<LogicalFilter>(*current_op);
    if (filter.projection_map.empty()) {
      auto child_bindings = root->GetColumnBindings();
      for (idx_t i = 0; i < child_bindings.size(); i++) {
        if (child_bindings[i].table_index != mark_index) {
          filter.projection_map.emplace_back(i);
        }
      }
    }
  }

  // we replace the original subquery with a BoundColumnRefExpression referring
  // to the mark column
  std::unique_ptr<Expression> result =
    std::make_unique<BoundColumnRefExpression>(
      "IN (...)", LogicalType::BOOLEAN,
      ColumnBinding(mark_index, ProjectionIndex(0)));
  if (!is_regular_in) {
    // NOT IN: invert
    auto invert = std::make_unique<BoundOperatorExpression>(
      ExpressionType::OPERATOR_NOT, LogicalType::BOOLEAN);
    invert->GetChildrenMutable().push_back(std::move(result));
    result = std::move(invert);
  }
  return result;
}

}  // namespace duckdb
