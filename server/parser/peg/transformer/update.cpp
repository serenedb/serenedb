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

#include "server/parser/query_node/update.hpp"

#include <absl/algorithm/container.h>

#include <ranges>

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/parser/expression/function.hpp"
#include "server/parser/expression/subquery.hpp"
#include "server/parser/peg/transformer/transformer.hpp"
#include "server/parser/query_node/select.hpp"
#include "server/parser/statement/select.hpp"
#include "server/parser/statement/update.hpp"

namespace duckdb {
namespace {

bool MaySelectSeveralColumns(const ParsedExpression& value) {
  if (value.GetExpressionClass() != ExpressionClass::SUBQUERY) {
    return false;
  }
  const auto& subquery = downCast<SubqueryExpression>(value);
  if (subquery.GetSubqueryType() != SubqueryType::SCALAR) {
    return false;
  }
  const auto& node = *subquery.Subquery()->node;
  if (node.type != QueryNodeType::SELECT_NODE) {
    return true;
  }
  const auto& items = downCast<SelectNode>(node).select_list;
  return items.size() != 1 ||
         items.front()->GetExpressionClass() == ExpressionClass::STAR;
}

}  // namespace

std::unique_ptr<SQLStatement> PEGTransformerFactory::TransformUpdateStatement(
  PEGTransformer& transformer,
  std::optional<CommonTableExpressionMap> with_clause,
  std::unique_ptr<TableRef> update_target,
  std::unique_ptr<UpdateSetInfo> update_set_clause,
  std::optional<std::unique_ptr<TableRef>> from_clause,
  std::optional<std::unique_ptr<ParsedExpression>> where_clause,
  std::optional<ReturningClause> returning_clause) {
  auto result = std::make_unique<UpdateStatement>();
  auto& node = *result->node;
  if (with_clause) {
    node.cte_map = std::move(*with_clause);
  }
  node.table = std::move(update_target);
  node.set_info = std::move(update_set_clause);
  if (from_clause) {
    node.from_table = std::move(*from_clause);
  }
  if (where_clause) {
    node.set_info->condition = std::move(*where_clause);
  }
  if (returning_clause) {
    node.returning_list = std::move(returning_clause->list);
    node.returning_names = std::move(returning_clause->names);
  }
  return std::move(result);
}

std::unique_ptr<TableRef> PEGTransformerFactory::TransformBaseTableSet(
  PEGTransformer& transformer, std::unique_ptr<BaseTableRef> base_table_name) {
  return std::move(base_table_name);
}

std::unique_ptr<TableRef> PEGTransformerFactory::TransformBaseTableAliasSet(
  PEGTransformer& transformer, std::unique_ptr<BaseTableRef> base_table_name,
  const std::optional<Identifier>& update_alias) {
  if (update_alias) {
    base_table_name->alias = *update_alias;
  }
  return std::move(base_table_name);
}

Identifier PEGTransformerFactory::TransformUpdateAlias(
  PEGTransformer& transformer, const bool& has_result,
  const Identifier& col_id) {
  return Identifier(col_id);
}

std::unique_ptr<UpdateSetInfo> PEGTransformerFactory::TransformUpdateSetTuple(
  PEGTransformer& transformer, const std::vector<Identifier>& column_name,
  std::unique_ptr<ParsedExpression> expression) {
  auto result = std::make_unique<UpdateSetInfo>();
  result->columns = column_name;
  if (result->columns.size() > 1 && MaySelectSeveralColumns(*expression)) {
    expression = UpdateSetInfo::RowOf(
      result->columns.front(),
      std::move(downCast<SubqueryExpression>(*expression).SubqueryMutable()));
  }

  bool is_row_assignment = false;
  if (expression->GetExpressionClass() == ExpressionClass::FUNCTION) {
    auto& func_ref = downCast<FunctionExpression>(*expression);
    if (func_ref.FunctionName() == "row") {
      is_row_assignment = true;
    }
  }

  result->expressions.reserve(result->columns.size());
  if (is_row_assignment) {
    auto& func_expr = downCast<FunctionExpression>(*expression);
    if (func_expr.GetArguments().size() != result->columns.size()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                      ERR_MSG("Could not perform assignment, expected ",
                              result->columns.size(), " values, got ",
                              func_expr.GetArguments().size()));
    }
    for (auto& arg : func_expr.GetArgumentsMutable()) {
      result->expressions.push_back(std::move(arg.GetExpressionMutable()));
    }
  } else {
    for (idx_t i = 0; i < result->columns.size(); i++) {
      result->expressions.push_back(expression->Copy());
    }
  }

  return result;
}

std::unique_ptr<UpdateSetInfo>
PEGTransformerFactory::TransformUpdateSetClauseList(
  PEGTransformer& transformer,
  std::vector<std::unique_ptr<UpdateSetInfo>> update_set_clause) {
  auto& result = update_set_clause.front();
  idx_t count = 0;
  for (auto& info : update_set_clause) {
    count += info->columns.size();
  }
  result->columns.reserve(count);
  result->expressions.reserve(count);
  for (idx_t i = 1; i < update_set_clause.size(); i++) {
    auto& info = *update_set_clause[i];
    result->columns.append_range(std::views::as_rvalue(info.columns));
    result->expressions.append_range(std::views::as_rvalue(info.expressions));
  }
  return std::move(result);
}

std::unique_ptr<UpdateSetInfo> PEGTransformerFactory::TransformUpdateSetElement(
  PEGTransformer& transformer, const std::string& update_set_column_target,
  std::unique_ptr<ParsedExpression> expression) {
  auto result = std::make_unique<UpdateSetInfo>();
  result->columns.emplace_back(update_set_column_target);
  result->expressions.push_back(std::move(expression));
  return result;
}

std::string PEGTransformerFactory::TransformUpdateSetColumnTarget(
  PEGTransformer& transformer, const Identifier& column_name,
  const std::optional<std::vector<Identifier>>& dot_identifier) {
  if (dot_identifier) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG("Qualified column names in UPDATE .. SET not supported"));
  }
  return column_name.GetIdentifierName();
}

}  // namespace duckdb
