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

#include "iresearch/planner/expression_binder/select_binder.hpp"

#include "iresearch/parser/expression/columnref_expression.hpp"
#include "iresearch/planner/binder.hpp"
#include "iresearch/planner/bound_parameter_map.hpp"
#include "iresearch/planner/expression/bound_columnref_expression.hpp"
#include "iresearch/planner/query_node/bound_select_node.hpp"

namespace duckdb {

SelectBinder::SelectBinder(Binder& binder, ClientContext& context,
                           BoundSelectNode& node)
  : BaseSelectBinder(binder, context, node) {}

bool SelectBinder::KeepsUnknownType() const {
  const auto parameters = binder.GetParameters();
  return binder.IsRoot() && parameters && parameters->assumes_result_types;
}

BindResult SelectBinder::BindExpression(
  std::unique_ptr<ParsedExpression>& expr_ptr, idx_t depth,
  bool root_expression) {
  if (root_expression) {
    item = expr_ptr.get();
  }
  return BaseSelectBinder::BindExpression(expr_ptr, depth, root_expression);
}

bool SelectBinder::TryResolveAliasReference(
  ColumnRefExpression& colref, idx_t depth, bool root_expression,
  BindResult& result, std::unique_ptr<ParsedExpression>& expr_ptr) {
  // must be a qualified alias.<name>
  if (!ExpressionBinder::IsPotentialAlias(colref)) {
    return false;
  }

  const auto& alias_name = colref.ColumnNames().back();
  const auto item = node.bind_state.FindAlias(binder, colref);
  if (!item) {
    return false;
  }

  const auto alias_index = item.position;
  if (alias_index >= node.bound_column_count) {
    const BinderException undefined(
      "Column %s referenced that exists in the SELECT clause - but this column "
      "cannot be referenced before it is defined",
      alias_name);
    result =
      BindInEnclosingScope(colref, depth, expr_ptr, ErrorData(undefined));
    if (result.HasError()) {
      throw undefined;
    }
    return true;
  }

  if (depth == 0 && node.lateral_aliases_by_value && !inside_window &&
      !inside_aggregate && !inside_aggregate_filter &&
      !binding_subquery_argument &&
      !node.bind_state.IsExpandedColumn(alias_index)) {
    if (!node.lateral_index.IsValid()) {
      node.lateral_index = binder.GenerateTableIndex();
    }
    auto column = node.bind_state.GetFinalIndex(alias_index);
    result = BindResult(std::make_unique<BoundColumnRefExpression>(
      colref.GetColumnName(), node.select_list[column]->GetReturnType(),
      ColumnBinding(node.lateral_index, column)));
    return true;
  }
  if (node.bind_state.AliasHasSubquery(alias_index)) {
    throw BinderException(colref,
                          "Alias %s referenced in a SELECT clause - but the "
                          "expression has a subquery. This is "
                          "not yet supported.",
                          alias_name);
  }
  auto copied_unbound = node.bind_state.BindAlias(alias_index);
  ShareAliasReferences(copied_unbound, node.bind_state);
  result = BindExpression(copied_unbound, depth, false);
  return true;
}

}  // namespace duckdb
