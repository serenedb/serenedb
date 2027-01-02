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

#include "iresearch/utils/error/errcodes.hpp"
#include "server/planner/expression_binder.hpp"

namespace duckdb {

//! The Constant binder can bind ONLY constant foldable expressions (i.e. no
//! subqueries, column refs, etc)
class ConstantBinder : public ExpressionBinder {
 public:
  ConstantBinder(Binder& binder, ClientContext& context, std::string clause,
                 int column_errcode = ERRCODE_INVALID_COLUMN_REFERENCE,
                 int subquery_errcode = ERRCODE_FEATURE_NOT_SUPPORTED)
    : ExpressionBinder(binder, context),
      clause(std::move(clause)),
      column_errcode(column_errcode),
      subquery_errcode(subquery_errcode) {}

  //! The location where this binder is used, used for error messages
  std::string clause;
  const int column_errcode;
  const int subquery_errcode;

 protected:
  BindResult BindExpression(std::unique_ptr<ParsedExpression>& expr,
                            idx_t depth, bool root_expression = false) override;

  std::string UnsupportedAggregateMessage() override {
    return absl::StrCat(clause, " cannot contain aggregates!");
  }
};

}  // namespace duckdb
