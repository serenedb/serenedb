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

// Applies De Morgan's law: NOT(a AND b) -> (NOT a) OR (NOT b), NOT(a OR b) ->
// (NOT a) AND (NOT b)
class NotConjunctionSimplificationRule final : public Rule {
 public:
  constexpr NotConjunctionSimplificationRule() : Rule{kPattern} {}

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
