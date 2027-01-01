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

// Fold any constant scalar expressions into a single constant (i.e. [2 + 2] =>
// [4], [2 = 2] => [True], etc...)
class ConstantFoldingRule final : public Rule {
 public:
  constexpr ConstantFoldingRule() : Rule{kPattern} {}

  std::unique_ptr<Expression> Apply(ExpressionRewriter& rewriter,
                                    LogicalOperator& op,
                                    ExpressionBindings& bindings,
                                    bool& changes_made,
                                    bool is_root) const final;

 private:
  static constexpr ExpressionPattern kPattern{
    .classes =
      Classes(ExpressionClass::BOUND_CASE, ExpressionClass::BOUND_CONJUNCTION,
              ExpressionClass::BOUND_FUNCTION, ExpressionClass::BOUND_OPERATOR),
  };
};

}  // namespace duckdb
