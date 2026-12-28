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

#include <functional>

#include "iresearch/utils/meta/down_cast.hpp"
#include "server/parser/parsed_expression.hpp"
#include "server/parser/tokens.hpp"

namespace duckdb {

class ParsedExpressionIterator {
 public:
  static void EnumerateChildren(
    const ParsedExpression& expression,
    const std::function<void(const ParsedExpression& child)>& callback);
  static void EnumerateChildren(
    ParsedExpression& expr,
    const std::function<void(ParsedExpression& child)>& callback);
  static void EnumerateChildren(
    ParsedExpression& expr,
    const std::function<void(std::unique_ptr<ParsedExpression>& child)>&
      callback);

  static void EnumerateTableRefChildren(
    TableRef& ref,
    const std::function<void(std::unique_ptr<ParsedExpression>& child)>&
      expr_callback,
    const std::function<void(TableRef& ref)>& ref_callback =
      DefaultRefCallback);
  static void EnumerateQueryNodeChildren(
    QueryNode& node,
    const std::function<void(std::unique_ptr<ParsedExpression>& child)>&
      expr_callback,
    const std::function<void(TableRef& ref)>& ref_callback =
      DefaultRefCallback);

  static void EnumerateQueryNodeModifiers(
    QueryNode& node,
    const std::function<void(std::unique_ptr<ParsedExpression>& child)>&
      expr_callback);

  static void VisitExpressionClass(
    const ParsedExpression& expr, ExpressionClass expr_class,
    const std::function<void(const ParsedExpression& child)>& callback);
  static void VisitExpressionClassMutable(
    ParsedExpression& expr, ExpressionClass expr_class,
    const std::function<void(ParsedExpression& child)>& callback);

  template<typename T>
  static void VisitExpressionMutable(
    ParsedExpression& expr, const std::function<void(T& child)>& callback) {
    VisitExpressionClassMutable(expr, T::TYPE, [&](ParsedExpression& child) {
      callback(downCast<T>(child));
    });
  }
  template<typename T>
  static void VisitExpression(
    const ParsedExpression& expr,
    const std::function<void(const T& child)>& callback) {
    VisitExpressionClass(expr, T::TYPE, [&](const ParsedExpression& child) {
      callback(downCast<T>(child));
    });
  }

 private:
  static void DefaultRefCallback(TableRef& ref) {};  // NOP
};

}  // namespace duckdb
