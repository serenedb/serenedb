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

#include "iresearch/optimizer/rule/least_greatest_simplification.hpp"

#include "iresearch/planner/expression/bound_function_expression.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

std::unique_ptr<Expression> LeastGreatestSimplificationRule::Apply(
  ExpressionRewriter& rewriter, LogicalOperator& op,
  std::span<const std::reference_wrapper<Expression>> bindings,
  bool& changes_made, bool is_root) const {
  auto& root = downCast<BoundFunctionExpression>(bindings[0].get());
  auto& children = root.GetChildrenMutable();
  D_ASSERT(children.size() == 2);
  if (children[0]->IsVolatile() || !children[0]->Equals(*children[1])) {
    return nullptr;
  }
  return Expression::PreserveReturnType(root.GetReturnType(),
                                        std::move(children[0]));
}

}  // namespace duckdb
