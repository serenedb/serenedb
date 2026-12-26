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

// The Enum Comparison rule rewrites cases where two Enums are compared on an
// equality check
class EnumComparisonRule : public Rule {
 public:
  EnumComparisonRule();

  std::unique_ptr<Expression> Apply(
    ExpressionRewriter& rewriter, LogicalOperator& op,
    std::vector<std::reference_wrapper<Expression>>& bindings,
    bool& changes_made, bool is_root) const override;
};

}  // namespace duckdb
