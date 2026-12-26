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

#include "iresearch/optimizer/rule/arithmetic_simplification.hpp"

#include "iresearch/common/exception.hpp"
#include "iresearch/function/function_binder.hpp"
#include "iresearch/optimizer/expression_rewriter.hpp"
#include "iresearch/planner/expression/bound_constant_expression.hpp"
#include "iresearch/planner/expression/bound_function_expression.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

ArithmeticSimplificationRule::ArithmeticSimplificationRule(
  ExpressionRewriter& rewriter)
  : Rule(rewriter) {
  // match on an OperatorExpression that has a ConstantExpression as child
  auto op = std::make_unique<FunctionExpressionMatcher>();
  op->matchers.push_back(std::make_unique<ConstantExpressionMatcher>());
  op->matchers.push_back(std::make_unique<ExpressionMatcher>());
  op->policy = SetMatcher::Policy::SOME;
  static constexpr std::string_view kArithmeticFunctions[]{"+", "-", "*", "/",
                                                           "//"};
  op->function = std::make_unique<ManyFunctionMatcher>(kArithmeticFunctions);
  // and only with numeric results
  op->type = std::make_unique<NumericTypeMatcher>();
  op->matchers[0]->type = std::make_unique<NumericTypeMatcher>();
  op->matchers[1]->type = std::make_unique<NumericTypeMatcher>();
  root = std::move(op);
}

std::unique_ptr<Expression> ArithmeticSimplificationRule::Apply(
  LogicalOperator& op,
  std::span<const std::reference_wrapper<Expression>> bindings,
  bool& changes_made, bool is_root) {
  auto& root = downCast<BoundFunctionExpression>(bindings[0].get());
  auto& constant = downCast<BoundConstantExpression>(bindings[1].get());
  idx_t constant_child = root.GetChildren()[0].get() == &constant ? 0 : 1;
  D_ASSERT(root.GetChildren().size() == 2);
  (void)root;
  // any arithmetic operator involving NULL is always NULL
  if (constant.GetValue().IsNull()) {
    return std::make_unique<BoundConstantExpression>(
      Value(root.GetReturnType()));
  }
  auto& func_name = root.Function().GetName();
  if (func_name == "/") {
    if (constant_child == 1 && constant.GetValue() == 1 &&
        (root.GetChildren()[0]->GetReturnType().id() == LogicalTypeId::FLOAT ||
         root.GetChildren()[0]->GetReturnType().id() ==
           LogicalTypeId::DOUBLE)) {
      return std::move(root.GetChildrenMutable()[0]);
    }
    return nullptr;
  }
  if (!root.GetReturnType().IsIntegral()) {
    return nullptr;
  }
  if (func_name == "+") {
    if (constant.GetValue() == 0) {
      // addition with 0
      // we can remove the entire operator and replace it with the non-constant
      // child
      return Expression::PreserveReturnType(
        root.GetReturnType(),
        std::move(root.GetChildrenMutable()[1 - constant_child]));
    }
  } else if (func_name == "-") {
    if (constant_child == 1 && constant.GetValue() == 0) {
      // subtraction by 0
      // we can remove the entire operator and replace it with the non-constant
      // child
      return Expression::PreserveReturnType(
        root.GetReturnType(),
        std::move(root.GetChildrenMutable()[1 - constant_child]));
    }
  } else if (func_name == "*") {
    if (constant.GetValue() == 1) {
      // multiply with 1, replace with non-constant child
      return Expression::PreserveReturnType(
        root.GetReturnType(),
        std::move(root.GetChildrenMutable()[1 - constant_child]));
    } else if (constant.GetValue() == 0) {
      // multiply by zero: replace with constant or null
      return ExpressionRewriter::ConstantOrNull(
        GetContext(), std::move(root.GetChildrenMutable()[1 - constant_child]),
        Value::Numeric(root.GetReturnType(), 0));
    }
  } else if (func_name == "//") {
    if (constant_child == 1) {
      if (constant.GetValue() == 1) {
        // divide by 1, replace with non-constant child
        return Expression::PreserveReturnType(
          root.GetReturnType(),
          std::move(root.GetChildrenMutable()[1 - constant_child]));
      }
    }
  } else {
    throw InternalException(
      "Unrecognized function name in ArithmeticSimplificationRule");
  }
  return nullptr;
}

}  // namespace duckdb
