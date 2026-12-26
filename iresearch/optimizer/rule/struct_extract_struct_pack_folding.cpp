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

#include "iresearch/optimizer/rule/struct_extract_struct_pack_folding.hpp"

#include "iresearch/function/scalar/struct_utils.hpp"
#include "iresearch/optimizer/matcher/expression_matcher.hpp"
#include "iresearch/planner/expression/bound_cast_expression.hpp"
#include "iresearch/planner/expression/bound_function_expression.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

StructExtractStructPackFoldingRule::StructExtractStructPackFoldingRule(
  ExpressionRewriter& rewriter)
  : Rule(rewriter) {
  auto func = std::make_unique<FunctionExpressionMatcher>();
  // a bracket subscript on a struct binds to the "array_extract" overload -
  // fold both the same way
  static constexpr std::string_view kFunctions[]{"struct_extract",
                                                 "array_extract"};
  func->function = std::make_unique<ManyFunctionMatcher>(kFunctions);
  func->policy = SetMatcher::Policy::ORDERED;
  auto packed = std::make_unique<FunctionExpressionMatcher>();
  packed->function = std::make_unique<SpecificFunctionMatcher>("struct_pack");
  packed->policy = SetMatcher::Policy::SOME;
  func->matchers.push_back(std::move(packed));
  func->matchers.push_back(std::make_unique<ExpressionMatcher>());
  root = std::move(func);
}

std::unique_ptr<Expression> StructExtractStructPackFoldingRule::Apply(
  LogicalOperator& op,
  std::span<const std::reference_wrapper<Expression>> bindings,
  bool& changes_made, bool is_root) {
  auto& extract = downCast<BoundFunctionExpression>(bindings[0].get());
  auto& packed = downCast<BoundFunctionExpression>(bindings[1].get());
  auto& bind_info = extract.BindInfo();
  if (!bind_info) {
    return nullptr;
  }
  auto& extract_data = downCast<StructExtractBindData>(*bind_info);
  auto& packed_children = packed.GetChildrenMutable();
  if (extract_data.index >= packed_children.size()) {
    return nullptr;
  }
  // struct_extract(struct_pack(e0, .., en), ki) is equivalent to ei
  auto result = std::move(packed_children[extract_data.index]);
  return BoundCastExpression::AddCastToType(GetContext(), std::move(result),
                                            extract.Function().GetReturnType());
}

}  // namespace duckdb
