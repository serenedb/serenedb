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

// The in clause simplification rule rewrites cases where left is a column ref
// with a cast and right are constant values
class InClauseSimplificationRule final : public Rule {
 public:
  constexpr InClauseSimplificationRule() : Rule{kPattern} {}

  std::unique_ptr<Expression> Apply(ExpressionRewriter& rewriter,
                                    LogicalOperator& op,
                                    ExpressionBindings& bindings,
                                    bool& changes_made,
                                    bool is_root) const final;

 private:
  static constexpr ExpressionType kTypes[] = {ExpressionType::COMPARE_IN};
  static constexpr ExpressionPattern kPattern{
    .classes = Classes(ExpressionClass::BOUND_OPERATOR),
    .types = kTypes,
  };
};

// The in enum simplification rule rewrites cases where a left enum::VARCHAR is
// compared with right string literals
class InEnumSimplificationRule final : public Rule {
 public:
  constexpr InEnumSimplificationRule() : Rule{kPattern} {}

  std::unique_ptr<Expression> Apply(ExpressionRewriter& rewriter,
                                    LogicalOperator& op,
                                    ExpressionBindings& bindings,
                                    bool& changes_made,
                                    bool is_root) const final;

 private:
  static constexpr ExpressionType kTypes[] = {ExpressionType::COMPARE_IN,
                                              ExpressionType::COMPARE_NOT_IN};
  static constexpr ExpressionPattern kPattern{
    .classes = Classes(ExpressionClass::BOUND_OPERATOR),
    .types = kTypes,
  };
};

// The enum equals simplification rule rewrites cases where a left enum::VARCHAR
// is compared a right string literal
class EnumCompareSimplificationRule final : public Rule {
 public:
  constexpr EnumCompareSimplificationRule() : Rule{kPattern} {}

  std::unique_ptr<Expression> Apply(ExpressionRewriter& rewriter,
                                    LogicalOperator& op,
                                    ExpressionBindings& bindings,
                                    bool& changes_made,
                                    bool is_root) const final;

 private:
  static constexpr ExpressionType kTypes[] = {
    ExpressionType::COMPARE_EQUAL, ExpressionType::COMPARE_NOTEQUAL,
    ExpressionType::COMPARE_DISTINCT_FROM,
    ExpressionType::COMPARE_NOT_DISTINCT_FROM};
  static constexpr ExpressionPattern kEnum[] = {
    {.type = {.is = TypePattern::Is::Id, .id = LogicalTypeId::ENUM}},
  };
  static constexpr ExpressionPattern kSides[] = {
    {.children = kEnum,
     .match = ExpressionPattern::Children::First,
     .is = ExpressionPattern::Is::Cast,
     .type = {.is = TypePattern::Is::Plain, .id = LogicalTypeId::VARCHAR}},
    {.classes = Classes(ExpressionClass::BOUND_CONSTANT),
     .type = {.is = TypePattern::Is::Plain, .id = LogicalTypeId::VARCHAR}},
  };
  static constexpr ExpressionPattern kPattern{
    .classes = Classes(ExpressionClass::BOUND_FUNCTION),
    .types = kTypes,
    .children = kSides,
    .match = ExpressionPattern::Children::AllInAnyOrder,
  };
};

}  // namespace duckdb
