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

#include "server/optimizer/rule/arithmetic_simplification.hpp"

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/function/binder.hpp"
#include "server/optimizer/expression_rewriter.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/expression/function.hpp"

namespace duckdb {

std::unique_ptr<Expression> ArithmeticSimplificationRule::Apply(
  ExpressionRewriter& rewriter, LogicalOperator& op,
  ExpressionBindings& bindings, bool& changes_made, bool is_root) const {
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
  const auto func_name = root.Function().GetPrimaryName();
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
        rewriter.context,
        std::move(root.GetChildrenMutable()[1 - constant_child]),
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
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INTERNAL_ERROR),
      ERR_MSG("Unrecognized function name in ArithmeticSimplificationRule"));
  }
  return nullptr;
}

}  // namespace duckdb
