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

#pragma once

#include <absl/functional/function_ref.h>

#include <functional>
#include <ranges>
#include <vector>

#include "iresearch/types/projection_index.hpp"
#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/utils/memory/optional_ptr.hpp"
#include "server/planner/bound_tokens.hpp"
#include "server/planner/column_binding.hpp"
#include "server/planner/operator/tokens.hpp"

namespace duckdb {

class ChildSelection {
 public:
  ChildSelection(LogicalOperator& op, idx_t child_index);
  ChildSelection(LogicalOperator& op, idx_t child_index,
                 const std::unique_ptr<LogicalOperator>& new_child);

  bool IsSet() const { return projection_map; }
  void Restore();

 private:
  optional_ptr<std::vector<ProjectionIndex>> projection_map;
  const std::unique_ptr<LogicalOperator>& new_child;
  std::vector<ColumnBinding> bindings_before;
};

class ChildSelections {
 public:
  void Add(ChildSelection selection) {
    if (selection.IsSet()) {
      selections.push_back(std::move(selection));
    }
  }
  void Restore() {
    for (auto& selection : std::views::reverse(selections)) {
      selection.Restore();
    }
  }

 private:
  std::vector<ChildSelection> selections;
};

//! The LogicalOperatorVisitor is an abstract base class that implements the
//! Visitor pattern on LogicalOperator.
class LogicalOperatorVisitor {
 public:
  virtual ~LogicalOperatorVisitor() = default;

  virtual void VisitOperator(std::unique_ptr<LogicalOperator>& op);
  virtual void VisitOperator(LogicalOperator& op);
  virtual void VisitExpression(std::unique_ptr<Expression>* expression);

  static void EnumerateExpressions(
    LogicalOperator& op,
    const std::function<void(std::unique_ptr<Expression>* child)>& callback);
  static void EnumerateExpressions(
    const LogicalOperator& op,
    const std::function<void(const std::unique_ptr<Expression>* child)>&
      callback);
  //! Return the projection map owned by an operator for the given child, if any
  static optional_ptr<std::vector<ProjectionIndex>> GetProjectionMap(
    LogicalOperator& op, idx_t child_index);
  static void ClearProjectionMaps(LogicalOperator& op);
  //! Preserve the selected binding identities after a child rewrite changes its
  //! output layout
  static void RemapProjectionMap(
    std::vector<ProjectionIndex>& projection_map,
    const std::vector<ColumnBinding>& child_bindings_before,
    const std::vector<ColumnBinding>& child_bindings_after);
  static void RewriteChild(
    LogicalOperator& op, idx_t child_index,
    absl::FunctionRef<void(std::unique_ptr<LogicalOperator>&)> rewrite);

 protected:
  //! Automatically calls the Visit method for LogicalOperator children of the
  //! current operator. Can be overloaded to change this behavior.
  void VisitOperatorChildren(LogicalOperator& op);
  //! Automatically calls the Visit method for Expression children of the
  //! current operator. Can be overloaded to change this behavior.
  void VisitOperatorExpressions(LogicalOperator& op);
  void VisitChild(LogicalOperator& op, idx_t child_index);

  // The VisitExpressionChildren method is called at the end of every call to
  // VisitExpression to recursively visit all expressions in an expression tree.
  // It can be overloaded to prevent automatically visiting the entire tree.
  virtual void VisitExpressionChildren(Expression& expression);

  virtual std::unique_ptr<Expression> VisitReplace(
    BoundAggregateExpression& expr, std::unique_ptr<Expression>* expr_ptr);
  virtual std::unique_ptr<Expression> VisitReplace(
    BoundCaseExpression& expr, std::unique_ptr<Expression>* expr_ptr);
  virtual std::unique_ptr<Expression> VisitReplace(
    BoundColumnRefExpression& expr, std::unique_ptr<Expression>* expr_ptr);
  virtual std::unique_ptr<Expression> VisitReplace(
    BoundConjunctionExpression& expr, std::unique_ptr<Expression>* expr_ptr);
  virtual std::unique_ptr<Expression> VisitReplace(
    BoundConstantExpression& expr, std::unique_ptr<Expression>* expr_ptr);
  virtual std::unique_ptr<Expression> VisitReplace(
    BoundDefaultExpression& expr, std::unique_ptr<Expression>* expr_ptr);
  virtual std::unique_ptr<Expression> VisitReplace(
    BoundFunctionExpression& expr, std::unique_ptr<Expression>* expr_ptr);
  virtual std::unique_ptr<Expression> VisitReplace(
    BoundLambdaExpression& expr, std::unique_ptr<Expression>* expr_ptr);
  virtual std::unique_ptr<Expression> VisitReplace(
    BoundOperatorExpression& expr, std::unique_ptr<Expression>* expr_ptr);
  virtual std::unique_ptr<Expression> VisitReplace(
    BoundReferenceExpression& expr, std::unique_ptr<Expression>* expr_ptr);
  virtual std::unique_ptr<Expression> VisitReplace(
    BoundSubqueryExpression& expr, std::unique_ptr<Expression>* expr_ptr);
  virtual std::unique_ptr<Expression> VisitReplace(
    BoundParameterExpression& expr, std::unique_ptr<Expression>* expr_ptr);
  virtual std::unique_ptr<Expression> VisitReplace(
    BoundWindowExpression& expr, std::unique_ptr<Expression>* expr_ptr);
  virtual std::unique_ptr<Expression> VisitReplace(
    BoundUnnestExpression& expr, std::unique_ptr<Expression>* expr_ptr);
};

}  // namespace duckdb
