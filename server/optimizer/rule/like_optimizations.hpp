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

#include "server/function/scalar/string/functions.hpp"
#include "server/optimizer/rule.hpp"

namespace duckdb {

enum class PatternMatchType : uint8_t {
  LIKE,
  GLOB,
};

// The Like Optimization rule rewrites LIKE to optimized scalar functions (e.g.:
// prefix, suffix, and contains)
class LikeOptimizationRule final : public Rule {
 public:
  constexpr LikeOptimizationRule() : Rule{kPattern} {}

  std::unique_ptr<Expression> Apply(ExpressionRewriter& rewriter,
                                    LogicalOperator& op,
                                    ExpressionBindings& bindings,
                                    bool& changes_made,
                                    bool is_root) const final;

  static std::unique_ptr<Expression> ApplyRule(ClientContext& context,
                                               BoundFunctionExpression& expr,
                                               const Identifier& function_name,
                                               std::string pattern,
                                               bool is_not_like,
                                               PatternMatchType match_type);

 private:
  static constexpr std::string_view kFunctions[] = {"!~~", "~~",  "!~~~",
                                                    "~~~", "~~*", "!~~*"};
  static constexpr ExpressionPattern kArguments[] = {
    {},
    {.classes = Classes(ExpressionClass::BOUND_CONSTANT)},
  };
  static constexpr ExpressionPattern kPattern{
    .classes = Classes(ExpressionClass::BOUND_FUNCTION),
    .functions = kFunctions,
    .children = kArguments,
    .match = ExpressionPattern::Children::All,
  };
};

}  // namespace duckdb
