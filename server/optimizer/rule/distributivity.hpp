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
#include "server/parser/expression_map.hpp"

namespace duckdb {

// (X AND B) OR (X AND C) OR (X AND D) = X AND (B OR C OR D)
class DistributivityRule final : public Rule {
 public:
  constexpr DistributivityRule() : Rule{kPattern} {}

  std::unique_ptr<Expression> Apply(ExpressionRewriter& rewriter,
                                    LogicalOperator& op,
                                    ExpressionBindings& bindings,
                                    bool& changes_made,
                                    bool is_root) const final;

 private:
  static idx_t AddExpressionSet(Expression& expr,
                                hashed_expression_set_t<Expression>& set,
                                bool merge_volatile);
  static std::unique_ptr<Expression> ExtractExpression(
    BoundConjunctionExpression& conj, idx_t idx, const Expression& expr);

  static constexpr ExpressionType kTypes[] = {ExpressionType::CONJUNCTION_OR};
  static constexpr ExpressionPattern kPattern{
    .classes = Classes(ExpressionClass::BOUND_CONJUNCTION),
    .types = kTypes,
  };
};

}  // namespace duckdb
