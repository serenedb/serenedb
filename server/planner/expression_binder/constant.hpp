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

#include "server/planner/expression_binder.hpp"

namespace duckdb {

//! The Constant binder can bind ONLY constant foldable expressions (i.e. no
//! subqueries, column refs, etc)
class ConstantBinder : public ExpressionBinder {
 public:
  ConstantBinder(Binder& binder, ClientContext& context, std::string clause)
    : ExpressionBinder(binder, context), clause(std::move(clause)) {}

  //! The location where this binder is used, used for error messages
  std::string clause;

 protected:
  BindResult BindExpression(std::unique_ptr<ParsedExpression>& expr,
                            idx_t depth, bool root_expression = false) override;

  std::string UnsupportedAggregateMessage() override {
    return absl::StrCat(clause, " cannot contain aggregates!");
  }
};

}  // namespace duckdb
