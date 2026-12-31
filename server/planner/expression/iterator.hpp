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

#include <absl/hash/hash.h>

#include <functional>
#include <type_traits>
#include <vector>

#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/system/stack_depth.hpp"
#include "server/planner/expression/aggregate.hpp"
#include "server/planner/expression/case.hpp"
#include "server/planner/expression/columnref.hpp"
#include "server/planner/expression/conjunction.hpp"
#include "server/planner/expression/expression.hpp"
#include "server/planner/expression/function.hpp"
#include "server/planner/expression/operator.hpp"
#include "server/planner/expression/subquery.hpp"
#include "server/planner/expression/unnest.hpp"
#include "server/planner/expression/window.hpp"

namespace duckdb {

class ExpressionIterator {
 public:
  template<typename F>
  static bool AnyChild(const Expression& expression, F&& predicate) {
    return VisitChildrenUntil(
      (Expression&)expression, [&](std::unique_ptr<Expression>& child) {
        return predicate(static_cast<const Expression&>(*child));
      });
  }
  template<typename F>
  static bool AllChild(const Expression& expression, F&& predicate) {
    return !AnyChild(expression, std::not_fn(std::ref(predicate)));
  }
  template<typename F>
  static bool AllChild(Expression& expression, F&& predicate) {
    return !VisitChildrenUntil(
      expression,
      [&](std::unique_ptr<Expression>& child) { return !predicate(*child); });
  }

  template<typename F>
  static void EnumerateChildren(const Expression& expression, F&& callback) {
    VisitChildrenUntil((Expression&)expression,
                       [&](std::unique_ptr<Expression>& child) {
                         callback(static_cast<const Expression&>(*child));
                         return false;
                       });
  }
  template<typename F>
  static void EnumerateChildren(Expression& expression, F&& callback) {
    VisitChildrenUntil(expression, [&](std::unique_ptr<Expression>& child) {
      Invoke(callback, child);
      return false;
    });
  }

  template<typename F>
  static void EnumerateExpression(std::unique_ptr<Expression>& expr,
                                  F&& callback) {
    if (!expr) {
      return;
    }
    Invoke(callback, expr);
    EnumerateChildren(*expr, [&](std::unique_ptr<Expression>& child) {
      EnumerateExpression(child, callback);
    });
  }

  template<typename F>
  static void VisitExpressionClass(const Expression& expr,
                                   ExpressionClass expr_class, F&& callback) {
    if (expr.GetExpressionClass() == expr_class) {
      callback(expr);
      return;
    }
    EnumerateChildren(expr, [&](const Expression& child) {
      VisitExpressionClass(child, expr_class, callback);
    });
  }
  template<typename F>
  static void VisitExpressionClassMutable(std::unique_ptr<Expression>& expr,
                                          ExpressionClass expr_class,
                                          F&& callback) {
    if (expr->GetExpressionClass() == expr_class) {
      callback(expr);
      return;
    }
    EnumerateChildren(*expr, [&](std::unique_ptr<Expression>& child) {
      VisitExpressionClassMutable(child, expr_class, callback);
    });
  }
  static std::unique_ptr<Expression> ReplaceExpression(
    const Expression& expr, const Expression& target,
    const Expression& replacement);

  template<typename T, typename F>
  static void VisitExpressionMutable(std::unique_ptr<Expression>& expr,
                                     F&& callback) {
    VisitExpressionClassMutable(expr, T::TYPE,
                                [&](std::unique_ptr<Expression>& child) {
                                  callback(downCast<T>(*child), child);
                                });
  }
  template<typename T, typename F>
  static void VisitExpression(const Expression& expr, F&& callback) {
    VisitExpressionClass(expr, T::TYPE, [&](const Expression& child) {
      callback(downCast<T>(child));
    });
  }
  template<typename F>
  static bool AnyExpressionClass(const Expression& expr,
                                 ExpressionClass expr_class, F&& predicate) {
    if (expr.GetExpressionClass() == expr_class) {
      return predicate(expr);
    }
    return AnyChild(expr, [&](const Expression& child) {
      return AnyExpressionClass(child, expr_class, predicate);
    });
  }
  template<typename T, typename F>
  static bool AnyExpression(const Expression& expr, F&& predicate) {
    return AnyExpressionClass(expr, T::TYPE, [&](const Expression& child) {
      return predicate(downCast<T>(child));
    });
  }

  template<typename T, typename F>
  static bool AllExpression(const Expression& expr, F&& predicate) {
    return !AnyExpression<T>(expr,
                             [&](const T& child) { return !predicate(child); });
  }
  template<typename F>
  static bool AnyNode(const Expression& expr, F&& predicate) {
    return predicate(expr) || AnyChild(expr, [&](const Expression& child) {
             return AnyNode(child, predicate);
           });
  }

  static bool IsCorrelated(const Expression& expr) {
    return AnyExpression<BoundColumnRefExpression>(
      expr, [](const BoundColumnRefExpression& colref) {
        return colref.Depth() > 0;
      });
  }
  static bool CapturesErrors(const Expression& expr,
                             bool lazy_arguments = false);
  static bool IsGuarded(const Expression& expr, const Expression& child,
                        idx_t child_no);

 private:
  template<typename F>
  static void Invoke(F& callback, std::unique_ptr<Expression>& child) {
    if constexpr (std::is_invocable_v<F&, std::unique_ptr<Expression>&>) {
      callback(child);
    } else {
      callback(*child);
    }
  }

  template<typename F>
  static bool VisitChildrenUntil(Expression& expr, F&& callback) {
    StackDepth::Check();
    switch (expr.GetExpressionClass()) {
      case ExpressionClass::BOUND_AGGREGATE: {
        auto& aggr_expr = downCast<BoundAggregateExpression>(expr);
        for (auto& child : aggr_expr.GetChildrenMutable()) {
          if (callback(child)) {
            return true;
          }
        }
        if (aggr_expr.GetFilter()) {
          if (callback(aggr_expr.GetFilterMutable())) {
            return true;
          }
        }
        if (aggr_expr.GetOrderBys()) {
          for (auto& order : aggr_expr.GetOrderBysMutable()->orders) {
            if (callback(order.expression)) {
              return true;
            }
          }
        }
        return false;
      }
      case ExpressionClass::BOUND_CASE: {
        auto& case_expr = downCast<BoundCaseExpression>(expr);
        for (auto& case_check : case_expr.CaseChecksMutable()) {
          if (callback(case_check.when_expr)) {
            return true;
          }
          if (callback(case_check.then_expr)) {
            return true;
          }
        }
        return callback(case_expr.ElseMutable());
      }
      case ExpressionClass::BOUND_CONJUNCTION:
        return VisitAllUntil(
          downCast<BoundConjunctionExpression>(expr).GetChildrenMutable(),
          callback);
      case ExpressionClass::BOUND_FUNCTION:
        return VisitAllUntil(
          downCast<BoundFunctionExpression>(expr).GetChildrenMutable(),
          callback);
      case ExpressionClass::BOUND_OPERATOR:
        return VisitAllUntil(
          downCast<BoundOperatorExpression>(expr).GetChildrenMutable(),
          callback);
      case ExpressionClass::BOUND_SUBQUERY:
        return VisitAllUntil(
          downCast<BoundSubqueryExpression>(expr).GetChildrenMutable(),
          callback);
      case ExpressionClass::BOUND_WINDOW: {
        auto& window_expr = downCast<BoundWindowExpression>(expr);
        if (VisitAllUntil(window_expr.PartitionsMutable(), callback)) {
          return true;
        }
        for (auto& order : window_expr.OrderByMutable()) {
          if (callback(order.expression)) {
            return true;
          }
        }
        if (VisitAllUntil(window_expr.GetChildrenMutable(), callback)) {
          return true;
        }
        if (window_expr.FilterMutable() &&
            callback(window_expr.FilterMutable())) {
          return true;
        }
        if (window_expr.StartExprMutable() &&
            callback(window_expr.StartExprMutable())) {
          return true;
        }
        if (window_expr.EndExprMutable() &&
            callback(window_expr.EndExprMutable())) {
          return true;
        }
        for (auto& order : window_expr.ArgOrdersMutable()) {
          if (callback(order.expression)) {
            return true;
          }
        }
        return false;
      }
      case ExpressionClass::BOUND_UNNEST:
        return callback(downCast<BoundUnnestExpression>(expr).ChildMutable());
      case ExpressionClass::BOUND_COLUMN_REF:
      // TODO: enumerate the lambda body here. That would give volatility,
      // CanThrow and Hash for free, but the body's BoundReferenceExpressions
      // index the lambda's own input chunk rather than the outer one, so every
      // pass that rewrites references must first be shown to leave them alone.
      case ExpressionClass::BOUND_LAMBDA:
      case ExpressionClass::BOUND_LAMBDA_REF:
      case ExpressionClass::BOUND_CONSTANT:
      case ExpressionClass::BOUND_DEFAULT:
      case ExpressionClass::BOUND_PARAMETER:
      case ExpressionClass::BOUND_REF:
        // these node types have no children
        return false;
      default:
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INTERNAL_ERROR),
          ERR_MSG("ExpressionIterator used on unbound expression"));
    }
  }

  template<typename F>
  static bool VisitAllUntil(std::vector<std::unique_ptr<Expression>>& children,
                            F& callback) {
    for (auto& child : children) {
      if (callback(child)) {
        return true;
      }
    }
    return false;
  }
};

template<typename F>
hash_t Expression::Hash(F&& child_hash) const {
  absl::Hasher hasher;
  HashNode(hasher);
  if (GetExpressionClass() == ExpressionClass::BOUND_CONJUNCTION) {
    hash_t in_any_order = 0;
    ExpressionIterator::EnumerateChildren(*this, [&](const Expression& child) {
      in_any_order += child_hash(child);
    });
    hasher.Add(in_any_order);
  } else {
    ExpressionIterator::EnumerateChildren(
      *this, [&](const Expression& child) { hasher.Add(child_hash(child)); });
  }
  return hasher.Hash();
}

}  // namespace duckdb
