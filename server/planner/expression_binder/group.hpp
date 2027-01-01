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

#include "iresearch/utils/containers/case_insensitive_map.hpp"
#include "server/planner/expression_binder.hpp"

namespace duckdb {

class BoundSelectNode;
class ColumnRefExpression;
struct SelectBindState;

//! The GROUP binder is responsible for binding expressions in the GROUP BY
//! clause
class GroupBinder : public ExpressionBinder {
 public:
  GroupBinder(Binder& binder, ClientContext& context, BoundSelectNode& node,
              SelectBindState& bind_state)
    : ExpressionBinder(binder, context), node(node), bind_state(bind_state) {}

 public:
  static void ReplaceSelectRef(Binder& binder, SelectNode& node,
                               SelectBindState& bind_state,
                               ProjectionIndex index,
                               std::unique_ptr<ParsedExpression>& expr_ptr);

 protected:
  BindResult BindExpression(std::unique_ptr<ParsedExpression>& expr_ptr,
                            idx_t depth, bool root_expression) override;
  BindResult BindUnnest(FunctionExpression& function, idx_t depth,
                        bool root_expression) override;
  bool ExpandsSets() const override {
    return unnest_level == 0 && function_arg_level == 0;
  }
  BindResult BindSet(FunctionExpression& call, idx_t depth) override;
  void ThrowIfUnnestInLambda(const ColumnBinding& column_binding) override;

  std::string UnsupportedAggregateMessage() override {
    return "GROUP BY clause cannot contain aggregates!";
  }

  bool TryResolveAliasReference(
    ColumnRefExpression& colref, idx_t depth, bool root_expression,
    BindResult& result, std::unique_ptr<ParsedExpression>& expr_ptr) override;

 private:
  BoundSelectNode& node;
  SelectBindState& bind_state;
  idx_t unnest_level = 0;
};

}  // namespace duckdb
