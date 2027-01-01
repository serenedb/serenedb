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

#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/system/stack_depth.hpp"
#include "server/parser/parsed_expression.hpp"
#include "server/parser/tokens.hpp"

namespace duckdb {

class ParsedExpressionIterator {
 public:
  static void EnumerateChildren(
    const ParsedExpression& expression,
    absl::FunctionRef<void(const ParsedExpression& child)> callback);
  static void EnumerateChildren(
    ParsedExpression& expr,
    absl::FunctionRef<void(ParsedExpression& child)> callback);
  static void EnumerateChildren(
    ParsedExpression& expr,
    absl::FunctionRef<void(std::unique_ptr<ParsedExpression>& child)> callback);

  static void EnumerateTableRefChildren(
    TableRef& ref,
    absl::FunctionRef<void(std::unique_ptr<ParsedExpression>& child)>
      expr_callback,
    absl::FunctionRef<void(TableRef& ref)> ref_callback = DefaultRefCallback);
  static void EnumerateQueryNodeChildren(
    QueryNode& node,
    absl::FunctionRef<void(std::unique_ptr<ParsedExpression>& child)>
      expr_callback,
    absl::FunctionRef<void(TableRef& ref)> ref_callback = DefaultRefCallback);

  static void EnumerateQueryNodeModifiers(
    QueryNode& node,
    absl::FunctionRef<void(std::unique_ptr<ParsedExpression>& child)>
      expr_callback);

  static void VisitExpressionClass(
    const ParsedExpression& expr, ExpressionClass expr_class,
    absl::FunctionRef<void(const ParsedExpression& child)> callback);
  static void VisitExpressionClassMutable(
    ParsedExpression& expr, ExpressionClass expr_class,
    absl::FunctionRef<void(ParsedExpression& child)> callback);

  template<typename T>
  static void VisitExpressionMutable(
    ParsedExpression& expr, absl::FunctionRef<void(T& child)> callback) {
    VisitExpressionClassMutable(expr, T::TYPE, [&](ParsedExpression& child) {
      callback(downCast<T>(child));
    });
  }
  template<typename T>
  static void VisitExpression(
    const ParsedExpression& expr,
    absl::FunctionRef<void(const T& child)> callback) {
    VisitExpressionClass(expr, T::TYPE, [&](const ParsedExpression& child) {
      callback(downCast<T>(child));
    });
  }

  template<typename F>
  static bool AnyChild(const ParsedExpression& expr, F&& predicate) {
    StackDepth::Check();
    for (const auto& child : expr.Children()) {
      if (predicate(child)) {
        return true;
      }
    }
    return false;
  }
  template<typename F>
  static bool AllChild(const ParsedExpression& expr, F&& predicate) {
    return !AnyChild(
      expr, [&](const ParsedExpression& child) { return !predicate(child); });
  }
  template<typename T, typename F>
  static bool AnyExpression(const ParsedExpression& expr, F&& predicate) {
    if (expr.GetExpressionClass() == T::TYPE) {
      return predicate(downCast<T>(expr));
    }
    return AnyChild(expr, [&](const ParsedExpression& child) {
      return AnyExpression<T>(child, predicate);
    });
  }

 private:
  static void DefaultRefCallback(TableRef& ref) {}  // NOP
};

}  // namespace duckdb
