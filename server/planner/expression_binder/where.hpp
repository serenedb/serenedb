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

class ColumnAliasBinder;

//! The WHERE binder is responsible for binding an expression within the WHERE
//! clause of a SQL statement
class WhereBinder : public ExpressionBinder {
 public:
  WhereBinder(Binder& binder, ClientContext& context,
              optional_ptr<ColumnAliasBinder> column_alias_binder = nullptr);

 protected:
  BindResult BindExpression(std::unique_ptr<ParsedExpression>& expr_ptr,
                            idx_t depth, bool root_expression = false) override;

  std::string UnsupportedAggregateMessage() override {
    return "WHERE clause cannot contain aggregates!";
  }

  bool TryResolveAliasReference(
    ColumnRefExpression& colref, idx_t depth, bool root_expression,
    BindResult& result, std::unique_ptr<ParsedExpression>& expr_ptr) override;

 private:
  BindResult BindColumnRef(std::unique_ptr<ParsedExpression>& expr_ptr,
                           idx_t depth, bool root_expression);

  optional_ptr<ColumnAliasBinder> column_alias_binder;

 public:
  bool ClaimsAlias(ColumnRefExpression& colref) override;
};

}  // namespace duckdb
