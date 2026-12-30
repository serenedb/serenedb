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

//! The INSERT binder is responsible for binding expressions within the VALUES
//! of an INSERT statement
class InsertBinder : public ExpressionBinder {
 public:
  InsertBinder(Binder& binder, ClientContext& context)
    : ExpressionBinder(binder, context) {}

 protected:
  BindResult BindExpression(std::unique_ptr<ParsedExpression>& expr_ptr,
                            idx_t depth, bool root_expression = false) override;

  std::string UnsupportedAggregateMessage() override {
    return "INSERT statement cannot contain aggregates!";
  }
};

}  // namespace duckdb
