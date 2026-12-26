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

#include "iresearch/function/scalar/string_functions.hpp"
#include "iresearch/optimizer/rule.hpp"

namespace duckdb {

class RegexOptimizationRule : public Rule {
 public:
  explicit RegexOptimizationRule(ExpressionRewriter& rewriter);

  std::unique_ptr<Expression> Apply(
    LogicalOperator& op,
    std::span<const std::reference_wrapper<Expression>> bindings,
    bool& changes_made, bool is_root) override;

  std::unique_ptr<Expression> ApplyRule(BoundFunctionExpression* expr,
                                        ScalarFunction function,
                                        std::string pattern, bool is_not_like);
};

class RegexpReplaceExtractRule : public Rule {
 public:
  explicit RegexpReplaceExtractRule(ExpressionRewriter& rewriter);

  std::unique_ptr<Expression> Apply(
    LogicalOperator& op,
    std::span<const std::reference_wrapper<Expression>> bindings,
    bool& changes_made, bool is_root) override;
};

}  // namespace duckdb
