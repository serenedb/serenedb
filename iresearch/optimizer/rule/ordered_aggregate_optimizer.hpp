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
#include "iresearch/parser/group_by_node.hpp"

namespace duckdb {

class OrderedAggregateOptimizer final : public Rule {
 public:
  constexpr OrderedAggregateOptimizer() : Rule{kPattern} {}

  static std::unique_ptr<Expression> Apply(
    ClientContext& context, BoundAggregateExpression& aggr,
    std::span<const std::unique_ptr<Expression>> groups,
    optional_ptr<std::vector<GroupingSet>> grouping_sets, bool& changes_made);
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

}  // namespace duckdb
