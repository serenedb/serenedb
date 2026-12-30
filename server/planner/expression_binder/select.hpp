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
#include "server/planner/query_node/select.hpp"

namespace duckdb {

void ThrowIfUnnestInLambda(const BoundUnnestMap& unnests,
                           const ColumnBinding& column_binding);

//! The SELECT binder is responsible for binding an expression within the SELECT
//! clause of a SQL statement
class SelectBinder : public BaseSelectBinder {
 public:
  SelectBinder(Binder& binder, ClientContext& context, BoundSelectNode& node)
    : BaseSelectBinder(binder, context, node) {}

  bool TryResolveAliasReference(
    ColumnRefExpression& colref, idx_t depth, bool root_expression,
    BindResult& result, std::unique_ptr<ParsedExpression>& expr_ptr) override;
  bool KeepsUnknownType() const final;

 protected:
  BindResult BindExpression(std::unique_ptr<ParsedExpression>& expr_ptr,
                            idx_t depth, bool root_expression = false) override;
  void ThrowIfUnnestInLambda(const ColumnBinding& column_binding) override;
  BindResult BindUnnest(FunctionExpression& function, idx_t depth,
                        bool root_expression) override;
  bool ExpandsSets() const override {
    return unnest_level == 0 && function_arg_level == 0;
  }
  BindResult BindSet(FunctionExpression& call, idx_t depth) override;
  BindResult BindStar(StarExpression& expr, idx_t depth,
                      bool root_expression) override;

 private:
  idx_t unnest_level = 0;
  const ParsedExpression* item = nullptr;
};

}  // namespace duckdb
