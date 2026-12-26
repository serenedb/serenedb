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

class ListExtractListValueFoldingRule : public Rule {
 public:
  explicit ListExtractListValueFoldingRule(ExpressionRewriter& rewriter);

  std::unique_ptr<Expression> Apply(
    LogicalOperator& op,
    std::span<const std::reference_wrapper<Expression>> bindings,
    bool& changes_made, bool is_root) override;
};

}  // namespace duckdb
