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

class ListTransformUnrollingRule final : public Rule {
 public:
  constexpr ListTransformUnrollingRule() : Rule{kPattern} {}

  std::unique_ptr<Expression> Apply(ExpressionRewriter& rewriter,
                                    LogicalOperator& op,
                                    ExpressionBindings& bindings,
                                    bool& changes_made,
                                    bool is_root) const final;

 private:
  static constexpr std::string_view kFunctions[] = {
    "list_transform", "array_transform", "list_apply", "array_apply", "apply"};
  static constexpr ExpressionPattern kPattern{
    .classes = Classes(ExpressionClass::BOUND_FUNCTION),
    .functions = kFunctions,
  };
};

}  // namespace duckdb
