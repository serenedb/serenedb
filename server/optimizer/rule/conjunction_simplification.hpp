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

#include "server/optimizer/rule.hpp"

namespace duckdb {

// The Conjunction Simplification rule rewrites conjunctions with a constant
class ConjunctionSimplificationRule final : public Rule {
 public:
  constexpr ConjunctionSimplificationRule() : Rule{kPattern} {}

  std::unique_ptr<Expression> Apply(ExpressionRewriter& rewriter,
                                    LogicalOperator& op,
                                    ExpressionBindings& bindings,
                                    bool& changes_made,
                                    bool is_root) const final;

  static std::unique_ptr<Expression> RemoveExpression(
    BoundConjunctionExpression& conj, const Expression& expr);

 private:
  static constexpr ExpressionPattern kPart[] = {
    {.is = ExpressionPattern::Is::Foldable},
  };
  static constexpr ExpressionPattern kPattern{
    .classes = Classes(ExpressionClass::BOUND_CONJUNCTION),
    .children = kPart,
    .match = ExpressionPattern::Children::SomeInAnyOrder,
  };
};

}  // namespace duckdb
