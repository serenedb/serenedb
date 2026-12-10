//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/parser/srf_utils.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/to_string.hpp"
#include "iresearch/parser/expression/columnref_expression.hpp"
#include "iresearch/parser/expression/function_expression.hpp"
#include "iresearch/parser/expression/star_expression.hpp"
#include "iresearch/parser/expression/subquery_expression.hpp"
#include "iresearch/parser/query_node/select_node.hpp"
#include "iresearch/parser/statement/select_statement.hpp"
#include "iresearch/parser/tableref/subqueryref.hpp"
#include "iresearch/parser/tableref/table_function_ref.hpp"

namespace duckdb {

inline unique_ptr<ParsedExpression> WrapTableFuncAsList(unique_ptr<ParsedExpression> func_expr, bool whole_row,
                                                        idx_t idx = 0) {
	// Inner: SELECT * FROM func()
	auto inner_select = make_uniq<SelectNode>();
	inner_select->select_list.push_back(make_uniq<StarExpression>());
	auto table_ref = make_uniq<TableFunctionRef>();
	table_ref->function = std::move(func_expr);
	inner_select->from_table = std::move(table_ref);
	auto inner_stmt = make_uniq<SelectStatement>();
	inner_stmt->node = std::move(inner_select);

	Identifier alias("__srf_" + to_string(idx));
	auto subquery_ref = make_uniq<SubqueryRef>(std::move(inner_stmt), alias);
	Identifier column = alias;
	if (!whole_row) {
		column = Identifier("__c");
		subquery_ref->column_name_alias.emplace_back(column);
	}

	auto outer_select = make_uniq<SelectNode>();
	auto list_func = make_uniq<FunctionExpression>("list", vector<unique_ptr<ParsedExpression>> {});
	list_func->GetArgumentsMutable().push_back(unique_ptr<ParsedExpression>(make_uniq<ColumnRefExpression>(column)));
	outer_select->select_list.push_back(std::move(list_func));
	outer_select->from_table = std::move(subquery_ref);
	auto outer_stmt = make_uniq<SelectStatement>();
	outer_stmt->node = std::move(outer_select);

	// Scalar subquery returning LIST
	auto result = make_uniq<SubqueryExpression>();
	result->SubqueryMutable() = std::move(outer_stmt);
	result->GetSubqueryTypeMutable() = SubqueryType::SCALAR;
	return result;
}

} // namespace duckdb
