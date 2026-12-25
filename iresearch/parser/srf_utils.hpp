//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/parser/srf_utils.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include <absl/strings/str_cat.h>

#include "iresearch/parser/expression/columnref_expression.hpp"
#include "iresearch/parser/expression/function_expression.hpp"
#include "iresearch/parser/expression/star_expression.hpp"
#include "iresearch/parser/expression/subquery_expression.hpp"
#include "iresearch/parser/query_node/select_node.hpp"
#include "iresearch/parser/statement/select_statement.hpp"
#include "iresearch/parser/tableref/subqueryref.hpp"
#include "iresearch/parser/tableref/table_function_ref.hpp"

namespace duckdb {

inline std::unique_ptr<ParsedExpression> WrapTableFuncAsList(std::unique_ptr<ParsedExpression> func_expr, bool whole_row,
                                                        idx_t idx = 0) {
	// Inner: SELECT * FROM func()
	auto inner_select = std::make_unique<SelectNode>();
	inner_select->select_list.push_back(std::make_unique<StarExpression>());
	auto table_ref = std::make_unique<TableFunctionRef>();
	table_ref->function = std::move(func_expr);
	inner_select->from_table = std::move(table_ref);
	auto inner_stmt = std::make_unique<SelectStatement>();
	inner_stmt->node = std::move(inner_select);

	Identifier alias(absl::StrCat("__srf_", idx));
	auto subquery_ref = std::make_unique<SubqueryRef>(std::move(inner_stmt), alias);
	Identifier column = alias;
	if (!whole_row) {
		column = Identifier("__c");
		subquery_ref->column_name_alias.emplace_back(column);
	}

	auto outer_select = std::make_unique<SelectNode>();
	auto list_func = std::make_unique<FunctionExpression>("list", std::vector<std::unique_ptr<ParsedExpression>> {});
	list_func->GetArgumentsMutable().push_back(std::unique_ptr<ParsedExpression>(std::make_unique<ColumnRefExpression>(column)));
	outer_select->select_list.push_back(std::move(list_func));
	outer_select->from_table = std::move(subquery_ref);
	auto outer_stmt = std::make_unique<SelectStatement>();
	outer_stmt->node = std::move(outer_select);

	// Scalar subquery returning LIST
	auto result = std::make_unique<SubqueryExpression>();
	result->SubqueryMutable() = std::move(outer_stmt);
	result->GetSubqueryTypeMutable() = SubqueryType::SCALAR;
	return result;
}

} // namespace duckdb
