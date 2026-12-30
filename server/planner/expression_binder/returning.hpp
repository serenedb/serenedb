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

//! The RETURNING binder is responsible for binding expressions within the
//! RETURNING statement
class ReturningBinder : public ExpressionBinder {
 public:
  ReturningBinder(Binder& binder, ClientContext& context, TableBinding& rows)
    : ExpressionBinder(binder, context), _rows{rows} {}

 protected:
  BindResult BindExpression(std::unique_ptr<ParsedExpression>& expr_ptr,
                            idx_t depth, bool root_expression = false) override;

 private:
  std::unique_ptr<Expression> MergeAction(const FunctionExpression& call);

  TableBinding& _rows;
};

}  // namespace duckdb
