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

// Simplifies a search for a foldable empty string.
class EmptyNeedleRemovalRule final : public Rule {
 public:
  constexpr EmptyNeedleRemovalRule() : Rule{kPattern} {}

  std::unique_ptr<Expression> Apply(ExpressionRewriter& rewriter,
                                    LogicalOperator& op,
                                    ExpressionBindings& bindings,
                                    bool& changes_made,
                                    bool is_root) const final;

 private:
  static constexpr std::string_view kFunctions[] = {"prefix", "^@", "contains",
                                                    "suffix"};
  static constexpr ExpressionPattern kArguments[] = {
    {.type = {.is = TypePattern::Is::Id, .id = LogicalTypeId::VARCHAR}},
    {.is = ExpressionPattern::Is::Foldable},
  };
  static constexpr ExpressionPattern kPattern{
    .classes = Classes(ExpressionClass::BOUND_FUNCTION),
    .functions = kFunctions,
    .children = kArguments,
    .match = ExpressionPattern::Children::All,
  };
};

// Simplifies a concatenation with foldable empty strings.
class EmptyConcatRemovalRule final : public Rule {
 public:
  constexpr EmptyConcatRemovalRule() : Rule{kPattern} {}

  std::unique_ptr<Expression> Apply(ExpressionRewriter& rewriter,
                                    LogicalOperator& op,
                                    ExpressionBindings& bindings,
                                    bool& changes_made,
                                    bool is_root) const final;

 private:
  static constexpr std::string_view kFunctions[] = {"||"};
  static constexpr ExpressionPattern kPattern{
    .classes = Classes(ExpressionClass::BOUND_FUNCTION),
    .functions = kFunctions,
    .type = {.is = TypePattern::Is::Id, .id = LogicalTypeId::VARCHAR},
  };
};

// Simplifies replace(input, needle, needle) to input.
class NoopReplaceRemovalRule final : public Rule {
 public:
  constexpr NoopReplaceRemovalRule() : Rule{kPattern} {}

  std::unique_ptr<Expression> Apply(ExpressionRewriter& rewriter,
                                    LogicalOperator& op,
                                    ExpressionBindings& bindings,
                                    bool& changes_made,
                                    bool is_root) const final;

 private:
  static constexpr std::string_view kFunctions[] = {"replace"};
  static constexpr ExpressionPattern kArguments[] = {
    {},
    {},
    {},
  };
  static constexpr ExpressionPattern kPattern{
    .classes = Classes(ExpressionClass::BOUND_FUNCTION),
    .functions = kFunctions,
    .children = kArguments,
    .match = ExpressionPattern::Children::All,
  };
};

}  // namespace duckdb
