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

class RegexOptimizationRule final : public Rule {
 public:
  constexpr RegexOptimizationRule() : Rule{kPattern} {}

  std::unique_ptr<Expression> Apply(ExpressionRewriter& rewriter,
                                    LogicalOperator& op,
                                    ExpressionBindings& bindings,
                                    bool& changes_made,
                                    bool is_root) const final;

 private:
  static constexpr std::string_view kFunctions[] = {"regexp_matches"};
  static constexpr ExpressionPattern kArguments[] = {
    {},
    {.classes = Classes(ExpressionClass::BOUND_CONSTANT)},
  };
  static constexpr ExpressionPattern kPattern{
    .classes = Classes(ExpressionClass::BOUND_FUNCTION),
    .functions = kFunctions,
    .children = kArguments,
    .match = ExpressionPattern::Children::First,
  };
};

class RegexpReplaceExtractRule final : public Rule {
 public:
  constexpr RegexpReplaceExtractRule() : Rule{kPattern} {}

  std::unique_ptr<Expression> Apply(ExpressionRewriter& rewriter,
                                    LogicalOperator& op,
                                    ExpressionBindings& bindings,
                                    bool& changes_made,
                                    bool is_root) const final;

 private:
  static constexpr std::string_view kFunctions[] = {"regexp_replace"};
  static constexpr ExpressionPattern kArguments[] = {
    {},
    {.classes = Classes(ExpressionClass::BOUND_CONSTANT)},
    {.classes = Classes(ExpressionClass::BOUND_CONSTANT),
     .is = ExpressionPattern::Is::NotNull},
  };
  static constexpr ExpressionPattern kPattern{
    .classes = Classes(ExpressionClass::BOUND_FUNCTION),
    .functions = kFunctions,
    .children = kArguments,
    .match = ExpressionPattern::Children::First,
  };
};

}  // namespace duckdb
