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

//! The Projection binder
class ProjectionBinder : public ExpressionBinder {
 public:
  ProjectionBinder(Binder& binder, ClientContext& context,
                   TableIndex proj_index_p,
                   std::vector<std::unique_ptr<Expression>>& proj_expressions_p,
                   std::string clause_p)
    : ExpressionBinder(binder, context),
      proj_index(proj_index_p),
      proj_expressions(proj_expressions_p),
      clause(std::move(clause_p)) {}

 protected:
  BindResult BindExpression(std::unique_ptr<ParsedExpression>& expr_ptr,
                            idx_t depth, bool root_expression = false) override;

  std::string UnsupportedAggregateMessage() override {
    return absl::StrCat(clause, " cannot contain aggregate functions");
  }

  BindResult BindColumnRef(std::unique_ptr<ParsedExpression>& expr_ptr,
                           idx_t depth, bool root_expression);

 private:
  bool in_child_projection = false;
  TableIndex proj_index;
  std::vector<std::unique_ptr<Expression>>& proj_expressions;
  std::string clause;
};

}  // namespace duckdb
