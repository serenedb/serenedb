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

#include "server/planner/expression_binder/base_select.hpp"
#include "server/planner/expression_binder/column_alias.hpp"

namespace duckdb {

//! The QUALIFY binder is responsible for binding an expression within the
//! QUALIFY clause of a SQL statement
class QualifyBinder : public BaseSelectBinder {
 public:
  QualifyBinder(Binder& binder, ClientContext& context, BoundSelectNode& node);

 protected:
  BindResult BindColumnRef(std::unique_ptr<ParsedExpression>& expr_ptr,
                           idx_t depth, bool root_expression) override;

 private:
  ColumnAliasBinder column_alias_binder;

 public:
  bool ClaimsAlias(ColumnRefExpression& colref) override {
    return column_alias_binder.DoesColumnAliasExist(binder, colref);
  }
};

}  // namespace duckdb
