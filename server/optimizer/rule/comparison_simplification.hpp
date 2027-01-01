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

// The Comparison Simplification rule rewrites comparisons with a constant NULL
// (i.e. [x = NULL] => [NULL])
class ComparisonSimplificationRule final : public Rule {
 public:
  constexpr ComparisonSimplificationRule() : Rule{kPattern} {}

  std::unique_ptr<Expression> Apply(ExpressionRewriter& rewriter,
                                    LogicalOperator& op,
                                    ExpressionBindings& bindings,
                                    bool& changes_made,
                                    bool is_root) const final;

 private:
  static constexpr ExpressionPattern kSide[] = {
    {.is = ExpressionPattern::Is::Foldable},
  };
  static constexpr ExpressionPattern kPattern{
    .classes = Classes(ExpressionClass::BOUND_FUNCTION),
    .types = kComparisons,
    .children = kSide,
    .match = ExpressionPattern::Children::SomeInAnyOrder,
  };
};

//! Rewrites top-level filter equality between row constructors into scalar
//! equalities.
class RowComparisonSimplificationRule final : public Rule {
 public:
  constexpr RowComparisonSimplificationRule() : Rule{kPattern} {}

  std::unique_ptr<Expression> Apply(ExpressionRewriter& rewriter,
                                    LogicalOperator& op,
                                    ExpressionBindings& bindings,
                                    bool& changes_made,
                                    bool is_root) const final;

 private:
  static constexpr ExpressionPattern kSides[] = {
    {.classes = Classes(ExpressionClass::BOUND_FUNCTION)},
    {.classes = Classes(ExpressionClass::BOUND_FUNCTION)},
  };
  static constexpr ExpressionPattern kPattern{
    .classes = Classes(ExpressionClass::BOUND_FUNCTION),
    .types = kEqual,
    .children = kSides,
    .match = ExpressionPattern::Children::AllInAnyOrder,
  };
};

}  // namespace duckdb
