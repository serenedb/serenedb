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

#pragma once

#include "iresearch/optimizer/rule.hpp"

namespace duckdb {

// Applies De Morgan's law: NOT(a AND b) -> (NOT a) OR (NOT b), NOT(a OR b) ->
// (NOT a) AND (NOT b)
class NotConjunctionSimplificationRule : public Rule {
 public:
  NotConjunctionSimplificationRule();

  std::unique_ptr<Expression> Apply(
    ExpressionRewriter& rewriter, LogicalOperator& op,
    std::vector<std::reference_wrapper<Expression>>& bindings,
    bool& changes_made, bool is_root) const override;
};

}  // namespace duckdb
