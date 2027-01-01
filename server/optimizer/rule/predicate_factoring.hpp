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

//! The Predicate Factoring rule extracts predicates on a common column from
//! disjunctive or conjunctive clauses
class PredicateFactoringRule final : public Rule {
 public:
  constexpr PredicateFactoringRule() : Rule{kPattern} {}

  std::unique_ptr<Expression> Apply(ExpressionRewriter& rewriter,
                                    LogicalOperator& op,
                                    ExpressionBindings& bindings,
                                    bool& changes_made,
                                    bool is_root) const final;

 private:
  static constexpr ExpressionPattern kPart[] = {
    {.classes = Classes(ExpressionClass::BOUND_CONJUNCTION)},
  };
  static constexpr ExpressionPattern kPattern{
    .classes = Classes(ExpressionClass::BOUND_CONJUNCTION),
    .children = kPart,
    .match = ExpressionPattern::Children::SomeInAnyOrder,
  };
};

}  // namespace duckdb
