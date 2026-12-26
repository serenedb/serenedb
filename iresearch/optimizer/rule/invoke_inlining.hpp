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

#include "iresearch/optimizer/rule.hpp"

namespace duckdb {

class InvokeInliningRule final : public Rule {
 public:
  constexpr InvokeInliningRule() : Rule{kPattern} {}

  std::unique_ptr<Expression> Apply(
    ExpressionRewriter& rewriter, LogicalOperator& op,
    std::span<const std::reference_wrapper<Expression>> bindings,
    bool& changes_made, bool is_root) const final;

  static void InlinePredicate(std::unique_ptr<Expression>& predicate);

 private:
  static constexpr std::string_view kFunctions[] = {"invoke"};
  static constexpr ExpressionPattern kPattern{
    .classes = Classes(ExpressionClass::BOUND_FUNCTION),
    .functions = kFunctions,
  };
};

}  // namespace duckdb
