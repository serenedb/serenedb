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

#include "iresearch/optimizer/rule/enum_comparison.hpp"

#include "iresearch/common/types.hpp"
#include "iresearch/execution/expression_executor.hpp"
#include "iresearch/optimizer/expression_rewriter.hpp"
#include "iresearch/optimizer/matcher/type_matcher_id.hpp"
#include "iresearch/planner/expression/bound_cast_expression.hpp"
#include "iresearch/planner/expression/bound_comparison_expression.hpp"
#include "iresearch/planner/expression/bound_function_expression.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

EnumComparisonRule::EnumComparisonRule(ExpressionRewriter& rewriter)
  : Rule(rewriter) {
  // match on a ComparisonExpression that is an Equality and has a VARCHAR and
  // ENUM as its children
  auto op = std::make_unique<ComparisonExpressionMatcher>();
  // Enum requires expression to be root
  op->expr_type = std::make_unique<SpecificExpressionTypeMatcher>(
    ExpressionType::COMPARE_EQUAL);
  for (idx_t i = 0; i < 2; i++) {
    auto child = std::make_unique<CastExpressionMatcher>();
    child->type = std::make_unique<TypeMatcherId>(LogicalTypeId::VARCHAR);
    child->matcher = std::make_unique<ExpressionMatcher>();
    child->matcher->type = std::make_unique<TypeMatcherId>(LogicalTypeId::ENUM);
    op->matchers.push_back(std::move(child));
  }
  root = std::move(op);
}

static bool AreMatchesPossible(const LogicalType& left,
                               const LogicalType& right) {
  const LogicalType *small_enum, *big_enum;
  if (EnumType::GetSize(left) < EnumType::GetSize(right)) {
    small_enum = &left;
    big_enum = &right;
  } else {
    small_enum = &right;
    big_enum = &left;
  }
  auto& string_vec = EnumType::GetValuesInsertOrder(*small_enum);
  auto string_vec_ptr = FlatVector::GetData<string_t>(string_vec);
  auto size = EnumType::GetSize(*small_enum);
  for (idx_t i = 0; i < size; i++) {
    if (EnumType::GetPos(*big_enum, string_vec_ptr[i]) != -1) {
      return true;
    }
  }
  return false;
}
std::unique_ptr<Expression> EnumComparisonRule::Apply(
  LogicalOperator& op,
  std::vector<std::reference_wrapper<Expression>>& bindings, bool& changes_made,
  bool is_root) {
  auto& root = downCast<BoundFunctionExpression>(bindings[0].get());
  auto& left_child = downCast<BoundFunctionExpression>(bindings[1].get());
  auto& right_child = downCast<BoundFunctionExpression>(bindings[3].get());

  if (!AreMatchesPossible(
        BoundCastExpression::Child(left_child).GetReturnType(),
        BoundCastExpression::Child(right_child).GetReturnType())) {
    std::vector<std::unique_ptr<Expression>> children;
    children.push_back(std::move(BoundComparisonExpression::LeftMutable(root)));
    children.push_back(
      std::move(BoundComparisonExpression::RightMutable(root)));
    return ExpressionRewriter::ConstantOrNull(GetContext(), std::move(children),
                                              Value::BOOLEAN(false));
  }

  if (!is_root || op.type != LogicalOperatorType::LOGICAL_FILTER) {
    return nullptr;
  }

  auto cast_left_to_right = BoundCastExpression::AddCastToType(
    GetContext(), std::move(BoundCastExpression::ChildMutable(left_child)),
    BoundCastExpression::Child(right_child).GetReturnType(), true);
  return BoundComparisonExpression::Create(
    root.GetExpressionType(), std::move(cast_left_to_right),
    std::move(BoundCastExpression::ChildMutable(right_child)));
}

}  // namespace duckdb
