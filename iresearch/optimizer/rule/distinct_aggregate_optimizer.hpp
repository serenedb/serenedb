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

#include <span>

#include "iresearch/optimizer/rule.hpp"
#include "iresearch/parser/expression_map.hpp"

namespace duckdb {

class DistinctAggregateOptimizer : public Rule {
 public:
  explicit DistinctAggregateOptimizer(ExpressionRewriter& rewriter);

  static std::unique_ptr<Expression> Apply(ClientContext& context,
                                           BoundAggregateExpression& aggr,
                                           bool& changes_made);
  std::unique_ptr<Expression> Apply(
    LogicalOperator& op,
    std::span<const std::reference_wrapper<Expression>> bindings,
    bool& changes_made, bool is_root) override;
};

class DistinctWindowedOptimizer : public Rule {
 public:
  explicit DistinctWindowedOptimizer(ExpressionRewriter& rewriter);

  static std::unique_ptr<Expression> Apply(ClientContext& context,
                                           BoundWindowExpression& wexpr,
                                           bool& changes_made);
  std::unique_ptr<Expression> Apply(
    LogicalOperator& op,
    std::span<const std::reference_wrapper<Expression>> bindings,
    bool& changes_made, bool is_root) override;
};

}  // namespace duckdb
