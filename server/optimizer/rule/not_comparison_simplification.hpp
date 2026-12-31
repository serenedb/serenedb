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

// Rewrites NOT(comparison) into the negated comparison: NOT(a > b) -> a <= b,
// and NOT(a IS NULL) into a IS NOT NULL
class NotComparisonSimplificationRule final : public Rule {
 public:
  constexpr NotComparisonSimplificationRule() : Rule{kPattern} {}

  std::unique_ptr<Expression> Apply(ExpressionRewriter& rewriter,
                                    LogicalOperator& op,
                                    ExpressionBindings& bindings,
                                    bool& changes_made,
                                    bool is_root) const final;

 private:
  static constexpr ExpressionType kTypes[] = {ExpressionType::OPERATOR_NOT};
  static constexpr ExpressionPattern kPattern{
    .classes = Classes(ExpressionClass::BOUND_OPERATOR),
    .types = kTypes,
  };
};

}  // namespace duckdb
