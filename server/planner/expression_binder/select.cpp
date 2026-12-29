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

#include "server/planner/expression_binder/select.hpp"

#include "iresearch/types/name/quoting.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "server/parser/expression/columnref.hpp"
#include "server/planner/binder.hpp"
#include "server/planner/bound_parameter_map.hpp"
#include "server/planner/expression/columnref.hpp"
#include "server/planner/query_node/select.hpp"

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
    const auto undefined = SQL_ERROR_DATA(
      ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
      ERR_MSG("Column ", SQLQuotedIdentifier::ToString(alias_name),
              " referenced that exists in the SELECT clause - but this column "
              "cannot be referenced before it is defined"),
      CURSOR_POS(colref));
    result = BindInEnclosingScope(
      colref, depth, expr_ptr,
      {.error = std::make_unique<irs::pg::SqlErrorData>(undefined)});
    if (result.HasError()) {
      irs::ThrowSqlError(undefined);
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
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG("Alias ", SQLQuotedIdentifier::ToString(alias_name),
              " referenced in a SELECT clause - but the expression has a "
              "subquery. This is not yet supported."),
      CURSOR_POS(colref));
  }
  auto copied_unbound = node.bind_state.BindAlias(alias_index);
  ShareAliasReferences(copied_unbound, node.bind_state);
  result = BindExpression(copied_unbound, depth, false);
  return true;
}

}  // namespace duckdb
