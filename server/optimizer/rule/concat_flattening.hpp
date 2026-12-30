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
#include "server/planner/expression/function.hpp"

namespace duckdb {

class ConcatFlatteningRule final : public Rule {
 public:
  constexpr ConcatFlatteningRule() : Rule{kPattern} {}

  std::unique_ptr<Expression> Apply(ExpressionRewriter& rewriter,
                                    LogicalOperator& op,
                                    ExpressionBindings& bindings,
                                    bool& changes_made,
                                    bool is_root) const final;

  static bool IsConcatOperator(const BoundFunctionExpression& function);
  static std::unique_ptr<Expression> Rebind(
    ClientContext& context, const BoundFunctionExpression& concat,
    std::vector<std::unique_ptr<Expression>> operands);

 private:
  static constexpr std::string_view kFunctions[] = {"||"};
  static constexpr ExpressionPattern kPattern{
    .classes = Classes(ExpressionClass::BOUND_FUNCTION),
    .functions = kFunctions,
  };
};

}  // namespace duckdb
