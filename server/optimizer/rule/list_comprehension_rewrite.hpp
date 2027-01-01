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

//! Rewrites list comprehensions that use struct_pack for filter/result into
//! list_filter + list_apply
class ListComprehensionRewriteRule final : public Rule {
 public:
  constexpr ListComprehensionRewriteRule() : Rule{kPattern} {}

  std::unique_ptr<Expression> Apply(ExpressionRewriter& rewriter,
                                    LogicalOperator& op,
                                    ExpressionBindings& bindings,
                                    bool& fixed_point,
                                    bool is_root) const final;

 private:
  static constexpr std::string_view kTransform[] = {"list_transform"};
  static constexpr std::string_view kFilter[] = {"list_filter"};
  static constexpr ExpressionPattern kOfInnerTransform[] = {
    {},
    {.classes = Classes(ExpressionClass::BOUND_LAMBDA)},
  };
  static constexpr ExpressionPattern kOfFilter[] = {
    {.classes = Classes(ExpressionClass::BOUND_FUNCTION),
     .functions = kTransform,
     .children = kOfInnerTransform,
     .match = ExpressionPattern::Children::First},
    {.classes = Classes(ExpressionClass::BOUND_LAMBDA)},
  };
  static constexpr ExpressionPattern kOfTransform[] = {
    {.classes = Classes(ExpressionClass::BOUND_FUNCTION),
     .functions = kFilter,
     .children = kOfFilter,
     .match = ExpressionPattern::Children::First},
    {.classes = Classes(ExpressionClass::BOUND_LAMBDA)},
  };
  static constexpr ExpressionPattern kPattern{
    .classes = Classes(ExpressionClass::BOUND_FUNCTION),
    .functions = kTransform,
    .children = kOfTransform,
    .match = ExpressionPattern::Children::First,
  };
};

}  // namespace duckdb
