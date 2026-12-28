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

#include "iresearch/planner/expression_binder/base_select_binder.hpp"
#include "iresearch/planner/expression_binder/column_alias_binder.hpp"

namespace duckdb {

struct SelectBindState;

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
  bool ClaimsAlias(ColumnRefExpression& colref) override;
};

}  // namespace duckdb
