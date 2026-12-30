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

#include "server/parser/query_node/aggregate_handling.hpp"
#include "server/planner/expression_binder/base_select.hpp"
#include "server/planner/expression_binder/column_alias.hpp"

namespace duckdb {

//! The HAVING binder is responsible for binding an expression within the HAVING
//! clause of a SQL statement.
class HavingBinder : public BaseSelectBinder {
 public:
  HavingBinder(Binder& binder, ClientContext& context, BoundSelectNode& node,
               AggregateHandling aggregate_handling);

 public:
  std::unique_ptr<ColumnQualifier> CreateColumnQualifier() override;

 protected:
  BindResult BindWindowExpression(WindowExpression& expr, idx_t depth) override;
  BindResult BindColumnRef(std::unique_ptr<ParsedExpression>& expr_ptr,
                           idx_t depth, bool root_expression) override;

 public:
  ColumnAliasBinder column_alias_binder;

 public:
  bool ClaimsAlias(ColumnRefExpression& colref) override {
    return column_alias_binder.DoesColumnAliasExist(binder, colref);
  }

 private:
  AggregateHandling aggregate_handling;
};

}  // namespace duckdb
