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

class ListExtractListValueFoldingRule final : public Rule {
 public:
  constexpr ListExtractListValueFoldingRule() : Rule{kPattern} {}

  std::unique_ptr<Expression> Apply(ExpressionRewriter& rewriter,
                                    LogicalOperator& op,
                                    ExpressionBindings& bindings,
                                    bool& changes_made,
                                    bool is_root) const final;

 private:
  static constexpr std::string_view kFunctions[] = {"list_extract",
                                                    "array_extract"};
  static constexpr std::string_view kList[] = {"list_value"};
  static constexpr ExpressionPattern kArguments[] = {
    {.classes = Classes(ExpressionClass::BOUND_FUNCTION), .functions = kList},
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
