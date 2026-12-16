#include "iresearch/parser/expression/function_expression.hpp"
#include "iresearch/planner/expression_binder/table_function_binder.hpp"
#include "iresearch/parser/expression/columnref_expression.hpp"
#include "iresearch/planner/expression/bound_constant_expression.hpp"
#include "iresearch/planner/table_binding.hpp"
#include "iresearch/planner/binder.hpp"

#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

namespace duckdb {

TableFunctionBinder::TableFunctionBinder(Binder &binder, ClientContext &context, std::string table_function_name_p,
                                         std::string clause_p, bool identifiers_are_strings_p)
    : ExpressionBinder(binder, context), table_function_name(std::move(table_function_name_p)),
      clause(std::move(clause_p)), identifiers_are_strings(identifiers_are_strings_p) {
}

BindResult TableFunctionBinder::BindLambdaReference(LambdaRefExpression &expr, idx_t depth) {
	D_ASSERT(lambda_bindings && expr.LambdaIndex() < lambda_bindings->size());
	auto &lambda_ref = expr.Cast<LambdaRefExpression>();
	return (*lambda_bindings)[expr.LambdaIndex()].Bind(lambda_ref, depth);
}

BindResult TableFunctionBinder::BindColumnReference(std::unique_ptr<ParsedExpression> &expr_ptr, idx_t depth,
                                                    bool root_expression) {
	auto &col_ref = expr_ptr->Cast<ColumnRefExpression>();
	if (!col_ref.IsQualified()) {
		// Try binding as a lambda parameter.
		auto lambda_ref = LambdaRefExpression::FindMatchingBinding(lambda_bindings, col_ref.GetColumnName());
		if (lambda_ref) {
			return BindLambdaReference(lambda_ref->Cast<LambdaRefExpression>(), depth);
		}

		if (binder.macro_binding && binder.macro_binding->HasMatchingBinding(Identifier(col_ref.GetName()))) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INDETERMINATE_DATATYPE), ERR_MSG("Parameter types could not be resolved"));
		}
	} else if (col_ref.ColumnNames()[0].StartsWith(DummyBinding::DUMMY_NAME) && binder.macro_binding &&
	           binder.macro_binding->HasMatchingBinding(Identifier(col_ref.GetName()))) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INDETERMINATE_DATATYPE), ERR_MSG("Parameter types could not be resolved"));
	}

	auto query_location = col_ref.GetQueryLocation();
	auto column_names = col_ref.ColumnNames();
	auto result_name = absl::StrJoin(column_names, ".", IdentifierNameFormatter());
	ErrorData not_a_parameter(
	    SQL_ERROR_DATA(ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
	                   ERR_MSG("Referenced column \"", result_name, "\" not found in FROM clause!"),
	                   CURSOR_POS(query_location)));
	if (!table_function_name.empty()) {
		if (!BindInEnclosingScope(col_ref, depth, expr_ptr, not_a_parameter).HasError()) {
			// it is a lateral join parameter - this is not supported in this type of table function
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
			                ERR_MSG("Table function \"", table_function_name,
			                        "\" does not support lateral join column parameters - cannot use column \"",
			                        result_name,
			                        "\" in this context.\nThe function only supports literals as parameters."),
			                CURSOR_POS(query_location));
		}
	}

	if (accept_sql_value_functions) {
		auto value_function = ExpressionBinder::GetSQLValueFunction(column_names.back());
		if (value_function) {
			return BindExpression(value_function, depth, root_expression);
		}
	}

	if (table_function_name.empty()) {
		// a COLUMNS expression: an enclosing scope may still own the name
		auto result = BindInEnclosingScope(col_ref, depth, expr_ptr, std::move(not_a_parameter));
		if (!result.HasError()) {
			return result;
		}
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
		                ERR_MSG("Failed to bind \"", result_name,
		                        "\" - COLUMNS expression can only contain lambda parameters"),
		                CURSOR_POS(query_location));
	}

	if (identifiers_are_strings || inside_struct_literal) {
		return BindResult(std::make_unique<BoundConstantExpression>(Value(std::move(result_name))));
	}
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
	                ERR_MSG("Referenced column \"", result_name, "\" not found in FROM clause!"),
	                CURSOR_POS(query_location));
}

BindResult TableFunctionBinder::BindExpression(std::unique_ptr<ParsedExpression> &expr_ptr, idx_t depth,
                                               bool root_expression) {
	auto &expr = *expr_ptr;
	switch (expr.GetExpressionClass()) {
	case ExpressionClass::LAMBDA_REF:
		return BindLambdaReference(expr.Cast<LambdaRefExpression>(), depth);
	case ExpressionClass::COLUMN_REF:
		return BindColumnReference(expr_ptr, depth, root_expression);
	case ExpressionClass::SUBQUERY:
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED), ERR_MSG(clause, " cannot contain subqueries"),
		                CURSOR_POS(expr.GetQueryLocation()));
	case ExpressionClass::DEFAULT:
		return BindResult(ERROR_DATA(ERR_CODE(ERRCODE_SYNTAX_ERROR), ERR_MSG(clause, " cannot contain DEFAULT clause"),
		                             CURSOR_POS(expr.GetQueryLocation())));
	case ExpressionClass::WINDOW:
		return BindResult(ERROR_DATA(ERR_CODE(ERRCODE_WINDOWING_ERROR),
		                             ERR_MSG(clause, " cannot contain window functions!"),
		                             CURSOR_POS(expr.GetQueryLocation())));
	case ExpressionClass::FUNCTION: {
		auto &function = expr.Cast<FunctionExpression>();
		if (function.FunctionName() == "struct_pack") {
			// bare identifiers in struct-literal values are documented string values
			// (e.g. hive_types={'release': DATE}, columns={id: UBIGINT})
			auto saved = inside_struct_literal;
			inside_struct_literal = true;
			auto result = ExpressionBinder::BindExpression(expr_ptr, depth);
			inside_struct_literal = saved;
			return result;
		}
		return ExpressionBinder::BindExpression(expr_ptr, depth);
	}
	default:
		return ExpressionBinder::BindExpression(expr_ptr, depth);
	}
}

std::string TableFunctionBinder::UnsupportedAggregateMessage() {
	return absl::StrCat(clause, " cannot contain aggregates!");
}

} // namespace duckdb
