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

#include "iresearch/optimizer/matcher/expression_matcher.hpp"
#include "iresearch/optimizer/matcher/logical_operator_matcher.hpp"

namespace duckdb {

class ExpressionRewriter;

class Rule {
 public:
  explicit Rule(ExpressionRewriter& rewriter) : rewriter(rewriter) {}
  virtual ~Rule() = default;

  //! The expression rewriter this rule belongs to
  ExpressionRewriter& rewriter;
  //! The expression matcher of the rule
  std::unique_ptr<ExpressionMatcher> root;

  ClientContext& GetContext() const;
  virtual std::unique_ptr<Expression> Apply(
    LogicalOperator& op,
    std::span<const std::reference_wrapper<Expression>> bindings,
    bool& fixed_point, bool is_root) = 0;
};

}  // namespace duckdb
