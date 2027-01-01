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

//! Join-dependent filter derivation as proposed in
//! https://homepages.cwi.nl/~boncz/snb-challenge/chokepoints-tpctc.pdf This
//! rule inspects filters like this:
//!     SELECT *
//!     FROM nation n1
//!     JOIN nation n2
//!     ON ((n1.n_name = 'FRANCE'
//!            AND n2.n_name = 'GERMANY')
//!        OR (n1.n_name = 'GERMANY'
//!            AND n2.n_name = 'FRANCE'));
//! The join filter as a whole cannot be pushed down, because it references
//! tables from both sides. However, we can derive from this two filters that
//! can be pushed down, namely:
//!     WHERE (n1.n_name = 'FRANCE' OR n1.n_name = 'GERMANY')
//!      AND (n2.n_name = 'GERMANY' OR n2.n_name = 'FRANCE')
//! By adding this filter, we can reduce both sides of the join before
//! performing the join on the original condition.
class JoinDependentFilterRule final : public Rule {
 public:
  constexpr JoinDependentFilterRule() : Rule{kPattern} {}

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
