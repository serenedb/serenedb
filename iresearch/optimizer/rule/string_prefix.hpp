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

#include "iresearch/optimizer/rule.hpp"

namespace duckdb {

// This rule rewrites equality comparisons on extracted string prefixes into
// prefix comparisons, which can be pushed into the scan as range filters.
class StringPrefixRule final : public Rule {
 public:
  constexpr StringPrefixRule() : Rule{kPattern} {}

  std::unique_ptr<Expression> Apply(ExpressionRewriter& rewriter,
                                    LogicalOperator& op,
                                    ExpressionBindings& bindings,
                                    bool& changes_made,
                                    bool is_root) const final;

 private:
  static constexpr std::string_view kFunctions[] = {
    "left", "array_slice", "list_slice", "substring", "substr"};
  static constexpr ExpressionPattern kArguments[] = {
    {},
    {.classes = Classes(ExpressionClass::BOUND_CONSTANT)},
  };
  static constexpr ExpressionPattern kSides[] = {
    {.classes = Classes(ExpressionClass::BOUND_FUNCTION),
     .functions = kFunctions,
     .children = kArguments,
     .match = ExpressionPattern::Children::First,
     .type = {.is = TypePattern::Is::Id, .id = LogicalTypeId::VARCHAR}},
    {.classes = Classes(ExpressionClass::BOUND_CONSTANT),
     .type = {.is = TypePattern::Is::Id, .id = LogicalTypeId::VARCHAR}},
  };
  static constexpr ExpressionPattern kPattern{
    .classes = Classes(ExpressionClass::BOUND_FUNCTION),
    .types = kEqual,
    .children = kSides,
    .match = ExpressionPattern::Children::AllInAnyOrder,
  };
};

//! Rewrite instr(string, constant) = 1 into prefix(string, constant).
class InstrPrefixRule final : public Rule {
 public:
  constexpr InstrPrefixRule() : Rule{kPattern} {}

  std::unique_ptr<Expression> Apply(ExpressionRewriter& rewriter,
                                    LogicalOperator& op,
                                    ExpressionBindings& bindings,
                                    bool& changes_made,
                                    bool is_root) const final;

 private:
  static constexpr std::string_view kFunctions[] = {"instr", "position",
                                                    "strpos"};
  static constexpr ExpressionPattern kArguments[] = {
    {},
    {.classes = Classes(ExpressionClass::BOUND_CONSTANT)},
  };
  static constexpr ExpressionPattern kSides[] = {
    {.classes = Classes(ExpressionClass::BOUND_FUNCTION),
     .functions = kFunctions,
     .children = kArguments,
     .match = ExpressionPattern::Children::All,
     .type = {.is = TypePattern::Is::Id, .id = LogicalTypeId::BIGINT}},
    {.classes = Classes(ExpressionClass::BOUND_CONSTANT),
     .type = {.is = TypePattern::Is::Id, .id = LogicalTypeId::BIGINT}},
  };
  static constexpr ExpressionPattern kPattern{
    .classes = Classes(ExpressionClass::BOUND_FUNCTION),
    .types = kEqual,
    .children = kSides,
    .match = ExpressionPattern::Children::AllInAnyOrder,
  };
};

}  // namespace duckdb
