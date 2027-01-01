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

#include <memory>

#include "server/optimizer/expression_pattern.hpp"
#include "server/optimizer/expression_rewriter.hpp"
#include "server/planner/operator/operator.hpp"

namespace duckdb {

class Rule {
 public:
  constexpr virtual ~Rule() = default;

  constexpr const ExpressionPattern& Pattern() const noexcept {
    return *_pattern;
  }

  virtual std::unique_ptr<Expression> Apply(ExpressionRewriter& rewriter,
                                            LogicalOperator& op,
                                            ExpressionBindings& bindings,
                                            bool& changes_made,
                                            bool is_root) const = 0;

 protected:
  constexpr explicit Rule(const ExpressionPattern& pattern) noexcept
    : _pattern{&pattern} {}

 private:
  const ExpressionPattern* _pattern;
};

}  // namespace duckdb
