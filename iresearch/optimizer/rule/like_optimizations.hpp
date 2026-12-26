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

#include "iresearch/function/scalar/string_functions.hpp"
#include "iresearch/optimizer/rule.hpp"

namespace duckdb {

enum class PatternMatchType : uint8_t {
  LIKE,
  GLOB,
};

// The Like Optimization rule rewrites LIKE to optimized scalar functions (e.g.:
// prefix, suffix, and contains)
class LikeOptimizationRule : public Rule {
 public:
  LikeOptimizationRule();

  std::unique_ptr<Expression> Apply(
    ExpressionRewriter& rewriter, LogicalOperator& op,
    std::vector<std::reference_wrapper<Expression>>& bindings,
    bool& changes_made, bool is_root) const override;

  static std::unique_ptr<Expression> ApplyRule(ClientContext& context,
                                               BoundFunctionExpression& expr,
                                               const Identifier& function_name,
                                               std::string pattern,
                                               bool is_not_like,
                                               PatternMatchType match_type);
};

}  // namespace duckdb
