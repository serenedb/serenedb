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

// The Enum Comparison rule rewrites cases where two Enums are compared on an
// equality check
class EnumComparisonRule final : public Rule {
 public:
  constexpr EnumComparisonRule() : Rule{kPattern} {}

  std::unique_ptr<Expression> Apply(ExpressionRewriter& rewriter,
                                    LogicalOperator& op,
                                    ExpressionBindings& bindings,
                                    bool& changes_made,
                                    bool is_root) const final;

 private:
  static constexpr ExpressionPattern kEnum[] = {
    {.type = {.is = TypePattern::Is::Id, .id = LogicalTypeId::ENUM}},
  };
  static constexpr ExpressionPattern kSides[] = {
    {.children = kEnum,
     .match = ExpressionPattern::Children::First,
     .is = ExpressionPattern::Is::Cast,
     .type = {.is = TypePattern::Is::Id, .id = LogicalTypeId::VARCHAR}},
    {.children = kEnum,
     .match = ExpressionPattern::Children::First,
     .is = ExpressionPattern::Is::Cast,
     .type = {.is = TypePattern::Is::Id, .id = LogicalTypeId::VARCHAR}},
  };
  static constexpr ExpressionPattern kPattern{
    .classes = Classes(ExpressionClass::BOUND_FUNCTION),
    .types = kEqual,
    .children = kSides,
    .match = ExpressionPattern::Children::AllInAnyOrder,
  };
};

}  // namespace duckdb
