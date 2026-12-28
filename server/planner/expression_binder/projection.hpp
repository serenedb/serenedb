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

//! The Projection binder
class ProjectionBinder : public ExpressionBinder {
 public:
  ProjectionBinder(Binder& binder, ClientContext& context,
                   TableIndex proj_index,
                   std::vector<std::unique_ptr<Expression>>& proj_expressions,
                   std::string clause);

 protected:
  BindResult BindExpression(std::unique_ptr<ParsedExpression>& expr_ptr,
                            idx_t depth, bool root_expression = false) override;

  std::string UnsupportedAggregateMessage() override;

  BindResult BindColumnRef(std::unique_ptr<ParsedExpression>& expr_ptr,
                           idx_t depth, bool root_expression);

 private:
  bool in_child_projection = false;
  TableIndex proj_index;
  std::vector<std::unique_ptr<Expression>>& proj_expressions;
  std::string clause;
};

}  // namespace duckdb
