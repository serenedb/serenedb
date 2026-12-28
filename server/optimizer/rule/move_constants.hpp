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

// The MoveConstantsRule moves constants to the same side of an expression, e.g.
// if we have an expression x + 1 = 5000 then this will turn it into x = 4999.
class MoveConstantsRule final : public Rule {
 public:
  constexpr MoveConstantsRule() : Rule{kPattern} {}

  std::unique_ptr<Expression> Apply(ExpressionRewriter& rewriter,
                                    LogicalOperator& op,
                                    ExpressionBindings& bindings,
                                    bool& changes_made,
                                    bool is_root) const final;

 private:
  // we handle multiplication, addition and subtraction because those are "easy"
  // integer division makes the division case difficult
  // e.g. [x / 2 = 3] means [x = 6 OR x = 7] because of truncation -> no clean
  // rewrite rules
  static constexpr std::string_view kFunctions[] = {"+", "-", "*"};
  static constexpr ExpressionPattern kOperands[] = {
    {.classes = Classes(ExpressionClass::BOUND_CONSTANT),
     .type = {.is = TypePattern::Is::Integral}},
    {.type = {.is = TypePattern::Is::Integral}},
  };
  static constexpr ExpressionPattern kSides[] = {
    {.classes = Classes(ExpressionClass::BOUND_CONSTANT)},
    {.classes = Classes(ExpressionClass::BOUND_FUNCTION),
     .functions = kFunctions,
     .children = kOperands,
     .match = ExpressionPattern::Children::SomeInAnyOrder,
     .type = {.is = TypePattern::Is::Integral}},
  };
  static constexpr ExpressionPattern kPattern{
    .classes = Classes(ExpressionClass::BOUND_FUNCTION),
    .types = kComparisons,
    .children = kSides,
    .match = ExpressionPattern::Children::AllInAnyOrder,
  };
};

// The MoveUnaryMinusRule moves constants across a unary minus, e.g. -x < -5
// becomes x > 5.
class MoveUnaryMinusRule final : public Rule {
 public:
  constexpr MoveUnaryMinusRule() : Rule{kPattern} {}

  std::unique_ptr<Expression> Apply(ExpressionRewriter& rewriter,
                                    LogicalOperator& op,
                                    ExpressionBindings& bindings,
                                    bool& changes_made,
                                    bool is_root) const final;

 private:
  static constexpr std::string_view kFunctions[] = {"-"};
  static constexpr ExpressionPattern kOperand[] = {
    {},
  };
  static constexpr ExpressionPattern kSides[] = {
    {.classes = Classes(ExpressionClass::BOUND_CONSTANT)},
    {.classes = Classes(ExpressionClass::BOUND_FUNCTION),
     .functions = kFunctions,
     .children = kOperand,
     .match = ExpressionPattern::Children::All,
     .type = {.is = TypePattern::Is::Numeric}},
  };
  static constexpr ExpressionPattern kPattern{
    .classes = Classes(ExpressionClass::BOUND_FUNCTION),
    .types = kComparisons,
    .children = kSides,
    .match = ExpressionPattern::Children::AllInAnyOrder,
  };
};

}  // namespace duckdb
