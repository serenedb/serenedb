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

class ContainsToInClauseRule final : public Rule {
 public:
  constexpr ContainsToInClauseRule() : Rule{kPattern} {}
  std::unique_ptr<Expression> Apply(ExpressionRewriter& rewriter,
                                    LogicalOperator& op,
                                    ExpressionBindings& bindings,
                                    bool& changes_made,
                                    bool is_root) const final;

 private:
  static constexpr std::string_view kFunctions[] = {"contains",
                                                    "list_contains"};
  static constexpr ExpressionPattern kArguments[] = {
    {.is = ExpressionPattern::Is::Foldable,
     .type = {.is = TypePattern::Is::Id, .id = LogicalTypeId::LIST}},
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
