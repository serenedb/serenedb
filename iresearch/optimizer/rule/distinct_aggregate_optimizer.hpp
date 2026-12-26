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
#include "iresearch/parser/expression_map.hpp"

namespace duckdb {

class DistinctAggregateOptimizer : public Rule {
 public:
  DistinctAggregateOptimizer();

  static std::unique_ptr<Expression> Apply(ClientContext& context,
                                           BoundAggregateExpression& aggr,
                                           bool& changes_made);
  std::unique_ptr<Expression> Apply(
    ExpressionRewriter& rewriter, LogicalOperator& op,
    std::vector<std::reference_wrapper<Expression>>& bindings,
    bool& changes_made, bool is_root) const override;
};

class DistinctWindowedOptimizer : public Rule {
 public:
  DistinctWindowedOptimizer();

  static std::unique_ptr<Expression> Apply(ClientContext& context,
                                           BoundWindowExpression& wexpr,
                                           bool& changes_made);
  std::unique_ptr<Expression> Apply(
    ExpressionRewriter& rewriter, LogicalOperator& op,
    std::vector<std::reference_wrapper<Expression>>& bindings,
    bool& changes_made, bool is_root) const override;
};

}  // namespace duckdb
