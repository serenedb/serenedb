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

// (X AND B) OR (X AND C) OR (X AND D) = X AND (B OR C OR D)
class DistributivityRule : public Rule {
 public:
  explicit DistributivityRule(ExpressionRewriter& rewriter);

  std::unique_ptr<Expression> Apply(
    LogicalOperator& op,
    std::vector<std::reference_wrapper<Expression>>& bindings,
    bool& changes_made, bool is_root) override;

 private:
  std::unique_ptr<Expression> ExtractExpression(
    BoundConjunctionExpression& conj, idx_t idx, const Expression& expr);
};

}  // namespace duckdb
