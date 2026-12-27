////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
///
/// Licensed under the Apache License, Version 2.0 (the "License");
/// you may not use this file except in compliance with the License.
/// You may obtain a copy of the License at
///
///     http://www.apache.org/licenses/LICENSE-2.0
///
/// Unless required by applicable law or agreed to in writing, software
/// distributed under the License is distributed on an "AS IS" BASIS,
/// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
/// See the License for the specific language governing permissions and
/// limitations under the License.
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#include "iresearch/function/scalar/lower_equality_to_ilike.hpp"

#include "iresearch/function/scalar/string_functions.hpp"
#include "iresearch/planner/expression/bound_comparison_expression.hpp"
#include "iresearch/planner/expression/bound_constant_expression.hpp"
#include "iresearch/planner/expression/bound_function_expression.hpp"
#include "iresearch/planner/expression_iterator.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {
namespace {

bool IsPlainVarchar(const LogicalType& type) {
  return type.id() == LogicalTypeId::VARCHAR &&
         StringType::GetCollation(type).empty();
}

bool IsFoldedPattern(const Value& value) {
  if (value.IsNull() || !IsPlainVarchar(value.type())) {
    return false;
  }
  for (auto c : StringValue::Get(value)) {
    auto byte = static_cast<unsigned char>(c);
    if (byte >= 0x80 || (byte >= 'A' && byte <= 'Z') || c == '%' || c == '_' ||
        c == '\\') {
      return false;
    }
  }
  return true;
}

bool IsLowerCall(const Expression& expr) {
  if (expr.GetExpressionClass() != ExpressionClass::BOUND_FUNCTION) {
    return false;
  }
  auto& func = downCast<BoundFunctionExpression>(expr);
  auto& name = func.Function().GetName();
  return (name == "lower" || name == "lcase" || name == "sdb_es_lower") &&
         func.GetChildren().size() == 1 &&
         IsPlainVarchar(func.GetChildren()[0]->GetReturnType()) &&
         IsPlainVarchar(func.GetReturnType());
}

std::unique_ptr<Expression> TryRewrite(const Expression& expr) {
  auto type = expr.GetExpressionType();
  if (!BoundComparisonExpression::IsComparison(expr) ||
      (type != ExpressionType::COMPARE_EQUAL &&
       type != ExpressionType::COMPARE_NOTEQUAL)) {
    return nullptr;
  }
  auto& comparison = downCast<BoundFunctionExpression>(expr);
  const Expression* lower = &BoundComparisonExpression::Left(comparison);
  const Expression* constant = &BoundComparisonExpression::Right(comparison);
  if (!IsLowerCall(*lower)) {
    std::swap(lower, constant);
  }
  if (!IsLowerCall(*lower) ||
      constant->GetExpressionClass() != ExpressionClass::BOUND_CONSTANT) {
    return nullptr;
  }
  auto& value = downCast<BoundConstantExpression>(*constant).GetValue();
  if (!IsFoldedPattern(value)) {
    return nullptr;
  }
  std::vector<std::unique_ptr<Expression>> children;
  children.push_back(
    downCast<BoundFunctionExpression>(*lower).GetChildren()[0]->Copy());
  children.push_back(std::make_unique<BoundConstantExpression>(value));
  BoundScalarFunction function(type == ExpressionType::COMPARE_EQUAL
                                 ? ILikeFun::GetFunction()
                                 : NotILikeFun::GetFunction());
  return std::make_unique<BoundFunctionExpression>(
    std::move(function), std::move(children), nullptr, true);
}

}  // namespace

void LowerEqualityToILike::Rewrite(std::unique_ptr<Expression>& expr) {
  ExpressionIterator::EnumerateExpression(
    expr, [](std::unique_ptr<Expression>& child) {
      if (auto rewritten = TryRewrite(*child)) {
        child = std::move(rewritten);
      }
    });
}

}  // namespace duckdb
