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

class TimeStampComparison final : public Rule {
 public:
  constexpr TimeStampComparison() : Rule{kPattern} {}

  std::unique_ptr<Expression> Apply(ExpressionRewriter& rewriter,
                                    LogicalOperator& op,
                                    ExpressionBindings& bindings,
                                    bool& changes_made,
                                    bool is_root) const final;

 private:
  // an equality comparison between a timestamp column cast to DATE and a
  // foldable DATE constant
  static constexpr ExpressionPattern kColumn[] = {
    {.classes = Classes(ExpressionClass::BOUND_COLUMN_REF),
     .type = {.is = TypePattern::Is::Id, .id = LogicalTypeId::TIMESTAMP}},
  };
  static constexpr ExpressionPattern kSides[] = {
    {.children = kColumn,
     .match = ExpressionPattern::Children::First,
     .is = ExpressionPattern::Is::Cast,
     .type = {.is = TypePattern::Is::Id, .id = LogicalTypeId::DATE}},
    {.is = ExpressionPattern::Is::Foldable},
  };
  static constexpr ExpressionPattern kPattern{
    .classes = Classes(ExpressionClass::BOUND_FUNCTION),
    .types = kEqual,
    .children = kSides,
    .match = ExpressionPattern::Children::AllInAnyOrder,
  };
};

}  // namespace duckdb
