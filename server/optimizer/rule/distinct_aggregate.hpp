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

class DistinctAggregateOptimizer final : public Rule {
 public:
  constexpr DistinctAggregateOptimizer() : Rule{kPattern} {}

  static std::unique_ptr<Expression> Apply(ClientContext& context,
                                           BoundAggregateExpression& aggr,
                                           bool& changes_made);
  std::unique_ptr<Expression> Apply(ExpressionRewriter& rewriter,
                                    LogicalOperator& op,
                                    ExpressionBindings& bindings,
                                    bool& changes_made,
                                    bool is_root) const final;

 private:
  static constexpr ExpressionPattern kPattern{
    .classes = Classes(ExpressionClass::BOUND_AGGREGATE),
  };
};

class DistinctWindowedOptimizer final : public Rule {
 public:
  constexpr DistinctWindowedOptimizer() : Rule{kPattern} {}

  static std::unique_ptr<Expression> Apply(ClientContext& context,
                                           BoundWindowExpression& wexpr,
                                           bool& changes_made);
  std::unique_ptr<Expression> Apply(ExpressionRewriter& rewriter,
                                    LogicalOperator& op,
                                    ExpressionBindings& bindings,
                                    bool& changes_made,
                                    bool is_root) const final;

 private:
  static constexpr ExpressionPattern kPattern{
    .classes = Classes(ExpressionClass::BOUND_WINDOW),
  };
};

}  // namespace duckdb
