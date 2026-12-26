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

#include "iresearch/optimizer/matcher/expression_matcher.hpp"

namespace duckdb {

class ExpressionRewriter;

class Rule {
 public:
  virtual ~Rule() = default;

  //! The expression matcher of the rule
  std::unique_ptr<const ExpressionMatcher> root;

  virtual std::unique_ptr<Expression> Apply(
    ExpressionRewriter& rewriter, LogicalOperator& op,
    std::vector<std::reference_wrapper<Expression>>& bindings,
    bool& fixed_point, bool is_root) const = 0;
};

}  // namespace duckdb
