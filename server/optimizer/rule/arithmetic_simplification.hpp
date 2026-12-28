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

// The Arithmetic Simplification rule applies arithmetic expressions to which
// the answer is known (e.g. X + 0 => X, X * 0 => 0)
class ArithmeticSimplificationRule final : public Rule {
 public:
  constexpr ArithmeticSimplificationRule() : Rule{kPattern} {}

  std::unique_ptr<Expression> Apply(ExpressionRewriter& rewriter,
                                    LogicalOperator& op,
                                    ExpressionBindings& bindings,
                                    bool& changes_made,
                                    bool is_root) const final;

 private:
  static constexpr std::string_view kFunctions[] = {"+", "-", "*", "/", "//"};
  static constexpr ExpressionPattern kOperands[] = {
    {.classes = Classes(ExpressionClass::BOUND_CONSTANT),
     .type = {.is = TypePattern::Is::Numeric}},
    {.type = {.is = TypePattern::Is::Numeric}},
  };
  static constexpr ExpressionPattern kPattern{
    .classes = Classes(ExpressionClass::BOUND_FUNCTION),
    .functions = kFunctions,
    .children = kOperands,
    .match = ExpressionPattern::Children::SomeInAnyOrder,
    .type = {.is = TypePattern::Is::Numeric},
  };
};

}  // namespace duckdb
