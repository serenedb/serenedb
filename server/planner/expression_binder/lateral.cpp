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

#include "server/planner/expression_binder/lateral.hpp"

#include <absl/algorithm/container.h>

#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/planner/expression/columnref.hpp"
#include "server/planner/expression/iterator.hpp"
#include "server/planner/expression/subquery.hpp"
#include "server/planner/operator/cte.hpp"
#include "server/planner/operator/dependent_join.hpp"
#include "server/planner/operator/visitor.hpp"

namespace duckdb {

LateralBinder::LateralBinder(Binder& binder, ClientContext& context)
  : ExpressionBinder(binder, context) {}

void LateralBinder::ExtractCorrelatedColumns(Expression& expr) {
  if (expr.GetExpressionType() == ExpressionType::BOUND_COLUMN_REF) {
    auto& bound_colref = downCast<BoundColumnRefExpression>(expr);
    if (bound_colref.Depth() > 0) {
      // add the correlated column info
      CorrelatedColumnInfo info(bound_colref);
      if (!absl::c_linear_search(correlated_columns, info)) {
        correlated_columns.AddColumn(
          std::move(info));  // TODO is adding to the front OK here?
      }
    }
  }
  ExpressionIterator::EnumerateChildren(
    expr, [&](Expression& child) { ExtractCorrelatedColumns(child); });
}

BindResult LateralBinder::BindColumnRef(
  std::unique_ptr<ParsedExpression>& expr_ptr, idx_t depth,
  bool root_expression) {
  if (depth == 0) {
    throw InternalException("Lateral binder can only bind correlated columns");
  }
  auto result = ExpressionBinder::BindExpression(expr_ptr, depth);
  if (result.HasError()) {
    return result;
  }
  ExtractCorrelatedColumns(*result.expression);
  return result;
}

BindResult LateralBinder::BindExpression(
  std::unique_ptr<ParsedExpression>& expr_ptr, idx_t depth,
  bool root_expression) {
  auto& expr = *expr_ptr;
  switch (expr.GetExpressionClass()) {
    case ExpressionClass::DEFAULT:
      return BindUnsupportedExpression(
        expr, depth, "LATERAL join cannot contain DEFAULT clause!");
    case ExpressionClass::WINDOW:
      return BindResult("LATERAL join cannot contain window functions!");
    case ExpressionClass::COLUMN_REF:
      return BindColumnRef(expr_ptr, depth, root_expression);
    default:
      return ExpressionBinder::BindExpression(expr_ptr, depth);
  }
}

std::string LateralBinder::UnsupportedAggregateMessage() {
  return "LATERAL join cannot contain aggregates!";
}

static void ReduceColumnRefDepth(BoundColumnRefExpression& expr,
                                 const CorrelatedColumns& correlated_columns) {
  // don't need to reduce this
  if (expr.Depth() == 0) {
    return;
  }
  for (auto& correlated : correlated_columns) {
    if (correlated.binding == expr.Binding()) {
      D_ASSERT(expr.Depth() > 1);
      expr.DepthMutable()--;
      break;
    }
  }
}

static void ReduceColumnDepth(CorrelatedColumns& columns,
                              const CorrelatedColumns& affected_columns) {
  for (auto& s_correlated : columns) {
    for (auto& affected : affected_columns) {
      if (affected == s_correlated) {
        s_correlated.depth--;
        break;
      }
    }
  }
}

class ExpressionDepthReducerRecursive : public LogicalOperatorVisitor {
 public:
  explicit ExpressionDepthReducerRecursive(const CorrelatedColumns& correlated)
    : correlated_columns(correlated) {}

  void VisitExpression(std::unique_ptr<Expression>* expression) override {
    auto& expr = **expression;
    if (expr.GetExpressionType() == ExpressionType::BOUND_COLUMN_REF) {
      ReduceColumnRefDepth(downCast<BoundColumnRefExpression>(expr),
                           correlated_columns);
    } else if (expr.GetExpressionType() == ExpressionType::SUBQUERY) {
      ReduceExpressionSubquery(downCast<BoundSubqueryExpression>(expr),
                               correlated_columns);
    }
    LogicalOperatorVisitor::VisitExpression(expression);
  }

  void VisitOperator(LogicalOperator& op) override {
    if (op.type == LogicalOperatorType::LOGICAL_DEPENDENT_JOIN) {
      // rewrite correlated columns in child joins
      auto& bound_join = downCast<LogicalDependentJoin>(op);
      ReduceColumnDepth(bound_join.correlated_columns, correlated_columns);
    }
    // visit the children of the table ref
    LogicalOperatorVisitor::VisitOperator(op);
  }

  static void ReduceExpressionSubquery(
    BoundSubqueryExpression& expr,
    const CorrelatedColumns& correlated_columns) {
    ReduceColumnDepth(expr.GetBinder()->correlated_columns, correlated_columns);
    if (expr.SubqueryMutable().plan) {
      ExpressionDepthReducerRecursive recursive(correlated_columns);
      recursive.VisitOperator(*expr.SubqueryMutable().plan);
    }
  }

 private:
  const CorrelatedColumns& correlated_columns;
};

class ExpressionDepthReducer : public LogicalOperatorVisitor {
 public:
  explicit ExpressionDepthReducer(const CorrelatedColumns& correlated)
    : correlated_columns(correlated) {}

 protected:
  std::unique_ptr<Expression> VisitReplace(
    BoundColumnRefExpression& expr,
    std::unique_ptr<Expression>* expr_ptr) override {
    ReduceColumnRefDepth(expr, correlated_columns);
    return nullptr;
  }

  std::unique_ptr<Expression> VisitReplace(
    BoundSubqueryExpression& expr,
    std::unique_ptr<Expression>* expr_ptr) override {
    ExpressionDepthReducerRecursive::ReduceExpressionSubquery(
      expr, correlated_columns);
    return nullptr;
  }

  const CorrelatedColumns& correlated_columns;
};

void LateralBinder::ReduceExpressionDepth(LogicalOperator& op,
                                          const CorrelatedColumns& correlated) {
  ExpressionDepthReducer depth_reducer(correlated);
  depth_reducer.VisitOperator(op);
}

static void AddCorrelation(CorrelatedColumns& columns,
                           CorrelatedColumnInfo info) {
  if (!absl::c_linear_search(columns, info)) {
    columns.AddColumn(std::move(info));
  }
}

class LateralScopeInserter : public LogicalOperatorVisitor {
 public:
  explicit LateralScopeInserter(
    const irs::containers::FlatHashSet<TableIndex>& lateral_bindings)
    : lateral_bindings(lateral_bindings) {}

  CorrelatedColumns Insert(LogicalOperator& op) {
    CollectLocalBindings(op);
    VisitOperator(op);
    return std::move(correlated_columns);
  }

  void Extend(LogicalOperator& op, CorrelatedColumns& correlated) {
    correlated_columns = std::move(correlated);
    CollectLocalBindings(op);
    VisitOperatorExpressions(op);
    correlated = std::move(correlated_columns);
  }

 protected:
  void VisitOperator(LogicalOperator& op) override {
    if (op.type == LogicalOperatorType::LOGICAL_DEPENDENT_JOIN) {
      AdjustCorrelatedColumns(
        downCast<LogicalDependentJoin>(op).correlated_columns, scope_depth + 1);
      VisitOperator(*op.children[0]);
      scope_depth++;
      VisitOperator(*op.children[1]);
      scope_depth--;
      VisitOperatorExpressions(op);
      return;
    }
    if (op.type == LogicalOperatorType::LOGICAL_RECURSIVE_CTE ||
        op.type == LogicalOperatorType::LOGICAL_MATERIALIZED_CTE) {
      AdjustCorrelatedColumns(downCast<LogicalCTE>(op).correlated_columns,
                              scope_depth);
    }
    LogicalOperatorVisitor::VisitOperator(op);
  }

  std::unique_ptr<Expression> VisitReplace(
    BoundColumnRefExpression& expr,
    std::unique_ptr<Expression>* expr_ptr) override {
    if (!NeedsRebase(expr.Binding(), expr.Depth(), scope_depth)) {
      return nullptr;
    }
    expr.DepthMutable()++;
    AddCorrelation(correlated_columns, CorrelatedColumnInfo(expr));
    return nullptr;
  }

  std::unique_ptr<Expression> VisitReplace(
    BoundSubqueryExpression& expr,
    std::unique_ptr<Expression>* expr_ptr) override {
    AdjustCorrelatedColumns(expr.GetBinder()->correlated_columns,
                            scope_depth + 1);
    if (expr.SubqueryMutable().plan) {
      CollectLocalBindings(*expr.SubqueryMutable().plan);
      scope_depth++;
      VisitOperator(*expr.SubqueryMutable().plan);
      scope_depth--;
    }
    return nullptr;
  }

 private:
  void CollectLocalBindings(LogicalOperator& op) {
    for (auto& binding : op.GetColumnBindings()) {
      local_bindings.insert(binding.table_index);
    }
    for (auto& child : op.children) {
      CollectLocalBindings(*child);
    }
  }

  bool NeedsRebase(const ColumnBinding& binding, idx_t depth,
                   idx_t current_scope_depth) const {
    if (local_bindings.count(binding.table_index)) {
      return false;
    }
    if (lateral_bindings.count(binding.table_index)) {
      return true;
    }
    return current_scope_depth == 0 ? depth > 0 : depth > current_scope_depth;
  }

  void AdjustCorrelatedColumns(CorrelatedColumns& columns,
                               idx_t current_scope_depth) {
    for (auto& column : columns) {
      if (!NeedsRebase(column.binding, column.depth, current_scope_depth)) {
        continue;
      }
      column.depth++;
      AddCorrelation(correlated_columns, column);
    }
  }

  const irs::containers::FlatHashSet<TableIndex>& lateral_bindings;
  irs::containers::FlatHashSet<TableIndex> local_bindings;
  CorrelatedColumns correlated_columns;
  idx_t scope_depth = 0;
};

CorrelatedColumns LateralBinder::InsertLateralScope(
  LogicalOperator& op,
  const irs::containers::FlatHashSet<TableIndex>& lateral_bindings) {
  LateralScopeInserter inserter(lateral_bindings);
  return inserter.Insert(op);
}

void LateralBinder::ExtendLateralScope(
  LogicalOperator& op,
  const irs::containers::FlatHashSet<TableIndex>& lateral_bindings,
  CorrelatedColumns& correlated) {
  LateralScopeInserter{lateral_bindings}.Extend(op, correlated);
}

}  // namespace duckdb
