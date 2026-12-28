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

// Rewrite
// a=b OR (a IS NULL AND b IS NULL) to a IS NOT DISTINCT FROM b
class EqualOrNullSimplification final : public Rule {
 public:
  constexpr EqualOrNullSimplification() : Rule{kPattern} {}

  std::unique_ptr<Expression> Apply(ExpressionRewriter& rewriter,
                                    LogicalOperator& op,
                                    ExpressionBindings& bindings,
                                    bool& changes_made,
                                    bool is_root) const final;

 private:
  static constexpr ExpressionType kOr[] = {ExpressionType::CONJUNCTION_OR};
  static constexpr ExpressionType kAnd[] = {ExpressionType::CONJUNCTION_AND};
  static constexpr ExpressionType kIsNull[] = {
    ExpressionType::OPERATOR_IS_NULL};
  static constexpr ExpressionPattern kTests[] = {
    {.classes = Classes(ExpressionClass::BOUND_OPERATOR), .types = kIsNull},
    {.classes = Classes(ExpressionClass::BOUND_OPERATOR), .types = kIsNull},
  };
  static constexpr ExpressionPattern kParts[] = {
    {.classes = Classes(ExpressionClass::BOUND_FUNCTION), .types = kEqual},
    {.classes = Classes(ExpressionClass::BOUND_CONJUNCTION),
     .types = kAnd,
     .children = kTests,
     .match = ExpressionPattern::Children::SomeInAnyOrder},
  };
  static constexpr ExpressionPattern kPattern{
    .classes = Classes(ExpressionClass::BOUND_CONJUNCTION),
    .types = kOr,
    .children = kParts,
    .match = ExpressionPattern::Children::SomeInAnyOrder,
  };
};

}  // namespace duckdb
