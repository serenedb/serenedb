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

#include "server/optimizer/rule/least_greatest_simplification.hpp"

#include "iresearch/utils/meta/down_cast.hpp"
#include "server/planner/expression/function.hpp"

namespace duckdb {

std::unique_ptr<Expression> LeastGreatestSimplificationRule::Apply(
  ExpressionRewriter& rewriter, LogicalOperator& op,
  ExpressionBindings& bindings, bool& changes_made, bool is_root) const {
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
