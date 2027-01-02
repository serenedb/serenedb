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

#include <absl/algorithm/container.h>

#include <ranges>

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/parser/expression/function.hpp"
#include "server/parser/expression/operator.hpp"
#include "server/parser/expression/star.hpp"
#include "server/parser/parsed_expression_iterator.hpp"
#include "server/planner/binder.hpp"

namespace duckdb {

using expression_list_t = std::vector<std::unique_ptr<ParsedExpression>>;

static void AddChild(std::unique_ptr<ParsedExpression>& child,
                     expression_list_t& new_children,
                     std::vector<StarColumn>& replacements,
                     StarExpression& star, optional_ptr<re2::RE2> regex) {
  if (!StarExpression::IsColumnsUnpacked(*child)) {
    // Just add the child directly
    new_children.push_back(std::move(child));
    return;
  }
  auto& unpack = downCast<OperatorExpression>(*child);
  D_ASSERT(unpack.GetExpressionType() == ExpressionType::OPERATOR_UNPACK);
  D_ASSERT(unpack.GetChildren().size() == 1);
  auto& unpack_child = unpack.GetChildrenMutable()[0];

  // Replace the child with the replacement expression(s)
  for (auto& replacement : replacements) {
    auto new_expr = unpack_child->Copy();
    Binder::ReplaceStarExpression(new_expr, replacement.expression);
    if (StarExpression::IsColumns(star) &&
        Binder::GetResolvedColumnExpression(*replacement.expression)) {
      auto& name = replacement.source.name;
      new_expr->SetAlias(new_expr->GetAlias().empty()
                           ? name
                           : Identifier(Binder::ReplaceColumnsAlias(
                               new_expr->GetAlias().GetIdentifierName(),
                               name.GetIdentifierName(), regex)));
    }
    new_children.push_back(std::move(new_expr));
  }
}

static void ReplaceInFunction(std::unique_ptr<ParsedExpression>& expr,
                              std::vector<StarColumn>& star_list,
                              StarExpression& star,
                              optional_ptr<re2::RE2> regex) {
  auto& function_expr = downCast<FunctionExpression>(*expr);

  // Replace children
  std::vector<FunctionArgument> arguments;
  for (auto& argument : function_expr.GetArgumentsMutable()) {
    if (!StarExpression::IsColumnsUnpacked(argument.GetExpression())) {
      arguments.push_back(std::move(argument));
      continue;
    }
    expression_list_t columns;
    AddChild(argument.GetExpressionMutable(), columns, star_list, star, regex);
    arguments.append_range(std::views::as_rvalue(columns));
  }
  function_expr.GetArgumentsMutable() = std::move(arguments);

  // Replace ORDER_BY
  if (function_expr.OrderBy()) {
    expression_list_t new_orders;
    for (auto& order : function_expr.OrderByMutable()->orders) {
      AddChild(order.expression, new_orders, star_list, star, regex);
    }
    if (new_orders.size() != function_expr.OrderBy()->orders.size()) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
        ERR_MSG("*COLUMNS(...) is not supported in the order expression"),
        CURSOR_POS(function_expr));
    }
    for (idx_t i = 0; i < new_orders.size(); i++) {
      auto& new_order = new_orders[i];
      function_expr.OrderByMutable()->orders[i].expression =
        std::move(new_order);
    }
  }
}

static void ReplaceInOperator(std::unique_ptr<ParsedExpression>& expr,
                              std::vector<StarColumn>& star_list,
                              StarExpression& star,
                              optional_ptr<re2::RE2> regex) {
  auto& operator_expr = downCast<OperatorExpression>(*expr);

  std::vector<ExpressionType> allowed_types({
    ExpressionType::OPERATOR_COALESCE,
    ExpressionType::COMPARE_IN,
    ExpressionType::COMPARE_NOT_IN,
  });
  bool allowed = false;
  for (idx_t i = 0; i < allowed_types.size() && !allowed; i++) {
    auto& type = allowed_types[i];
    if (operator_expr.GetExpressionType() == type) {
      allowed = true;
    }
  }
  if (!allowed) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG("*COLUMNS() can not be used together with the '",
              magic_enum::enum_name(operator_expr.GetExpressionType()),
              "' operator"),
      CURSOR_POS(operator_expr));
  }

  // Replace children
  expression_list_t new_children;
  for (auto& child : operator_expr.GetChildrenMutable()) {
    AddChild(child, new_children, star_list, star, regex);
  }
  operator_expr.GetChildrenMutable() = std::move(new_children);
}

void Binder::ReplaceUnpackedStarExpression(
  std::unique_ptr<ParsedExpression>& expr, std::vector<StarColumn>& star_list,
  StarExpression& star, optional_ptr<re2::RE2> regex) {
  D_ASSERT(expr);
  auto expression_class = expr->GetExpressionClass();
  // Replace *COLUMNS(...) in the supported places
  switch (expression_class) {
    case ExpressionClass::FUNCTION: {
      ReplaceInFunction(expr, star_list, star, regex);
      break;
    }
    case ExpressionClass::OPERATOR: {
      if (StarExpression::IsColumnsUnpacked(*expr)) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                        ERR_MSG("*COLUMNS() can not be used in this place"),
                        CURSOR_POS(*expr));
      }
      ReplaceInOperator(expr, star_list, star, regex);
      break;
    }
    default: {
      break;
    }
  }

  // Visit the children of this expression, collecting the unpacked expressions
  ParsedExpressionIterator::EnumerateChildren(
    *expr, [&](std::unique_ptr<ParsedExpression>& child_expr) {
      ReplaceUnpackedStarExpression(child_expr, star_list, star, regex);
    });
}

}  // namespace duckdb
