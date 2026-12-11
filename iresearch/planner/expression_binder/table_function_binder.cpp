#include "iresearch/parser/expression/function_expression.hpp"
#include "iresearch/planner/expression_binder/table_function_binder.hpp"
#include "iresearch/common/enums/table_function_identifier_conversion.hpp"
#include "iresearch/common/sql_identifier.hpp"
#include "iresearch/logging/logger.hpp"
#include "iresearch/main/settings.hpp"
#include "iresearch/parser/expression/columnref_expression.hpp"
#include "iresearch/planner/expression/bound_constant_expression.hpp"
#include "iresearch/planner/table_binding.hpp"
#include "iresearch/planner/binder.hpp"

#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

namespace duckdb {

TableFunctionBinder::TableFunctionBinder(Binder &binder, ClientContext &context, string table_function_name_p,
                                         string clause_p, bool identifiers_are_strings_p)
    : ExpressionBinder(binder, context), table_function_name(std::move(table_function_name_p)),
      clause(std::move(clause_p)), identifiers_are_strings(identifiers_are_strings_p) {
}

BindResult TableFunctionBinder::BindLambdaReference(LambdaRefExpression &expr, idx_t depth) {
	D_ASSERT(lambda_bindings && expr.LambdaIndex() < lambda_bindings->size());
	auto &lambda_ref = expr.Cast<LambdaRefExpression>();
	return (*lambda_bindings)[expr.LambdaIndex()].Bind(lambda_ref, depth);
}

BindResult TableFunctionBinder::BindColumnReference(unique_ptr<ParsedExpression> &expr_ptr, idx_t depth,
                                                    bool root_expression) {
	auto &col_ref = expr_ptr->Cast<ColumnRefExpression>();
	if (!col_ref.IsQualified()) {
		// Try binding as a lambda parameter.
		auto lambda_ref = LambdaRefExpression::FindMatchingBinding(lambda_bindings, col_ref.GetColumnName());
		if (lambda_ref) {
			return BindLambdaReference(lambda_ref->Cast<LambdaRefExpression>(), depth);
		}

		if (binder.macro_binding && binder.macro_binding->HasMatchingBinding(Identifier(col_ref.GetName()))) {
			throw ParameterNotResolvedException();
		}
	} else if (col_ref.ColumnNames()[0].StartsWith(DummyBinding::DUMMY_NAME) && binder.macro_binding &&
	           binder.macro_binding->HasMatchingBinding(Identifier(col_ref.GetName()))) {
		throw ParameterNotResolvedException();
	}

	auto query_location = col_ref.GetQueryLocation();
	auto column_names = col_ref.ColumnNames();
	auto result_name = absl::StrJoin(column_names, ".", [](string *out, const Identifier &name) {
		out->append(name.GetIdentifierName());
	});
	// the name is never a column of this scope, so it can only come from an enclosing one. Resolving it
	// there is not enough to call it a lateral parameter: a scope can reach a name and still fail to
	// bind it, in which case the name falls through to being read as a string literal instead.
	// BindInEnclosingScope performs the whole outward walk - installing each scope's qualified form and
	// passing over the scopes that cannot bind it - so what is left is a real bind, as it was before.
	ErrorData not_a_parameter(ExceptionType::BINDER,
	                          absl::StrCat("Referenced column \"", result_name, "\" not found in FROM clause!"));
	if (!table_function_name.empty()) {
		if (!BindInEnclosingScope(col_ref, depth, expr_ptr, not_a_parameter).HasError()) {
			// it is a lateral join parameter - this is not supported in this type of table function
			throw BinderException(query_location,
			                      "Table function \"%s\" does not support lateral join column parameters - cannot use "
			                      "column \"%s\" in this context.\nThe function only supports literals as parameters.",
			                      table_function_name, result_name);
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
		throw BinderException(query_location,
		                      "Failed to bind \"%s\" - COLUMNS expression can only contain lambda parameters",
		                      result_name);
	}

	if (identifiers_are_strings || inside_struct_literal) {
		return BindResult(make_uniq<BoundConstantExpression>(Value(std::move(result_name))));
	}
	auto setting = Settings::Get<TableFunctionIdentifierConversionSetting>(context);
	auto implicit_conversion_disabled = setting == TableFunctionIdentifierConversion::DISABLE_IMPLICIT_STRING;
	auto warn_implicit_conversion = setting == TableFunctionIdentifierConversion::DEFAULT;
	const auto msg =
	    absl::StrCat("Deprecated implicit conversion of unbound identifiers to strings in table function "
	                 "arguments detected. Please use a string literal instead, e.g. ",
	                 SQLString::ToString(result_name),
	                 ".\nUse SET table_function_identifier_conversion='ENABLE_IMPLICIT_STRING' to revert to the "
	                 "deprecated behavior.");
	if (implicit_conversion_disabled) {
		throw BinderException(query_location, msg);
	}
	if (warn_implicit_conversion) {
		DUCKDB_LOG_WARNING(context, msg);
	}
	return BindResult(make_uniq<BoundConstantExpression>(Value(std::move(result_name))));
}

BindResult TableFunctionBinder::BindExpression(unique_ptr<ParsedExpression> &expr_ptr, idx_t depth,
                                               bool root_expression) {
	auto &expr = *expr_ptr;
	switch (expr.GetExpressionClass()) {
	case ExpressionClass::LAMBDA_REF:
		return BindLambdaReference(expr.Cast<LambdaRefExpression>(), depth);
	case ExpressionClass::COLUMN_REF:
		return BindColumnReference(expr_ptr, depth, root_expression);
	case ExpressionClass::SUBQUERY:
		throw BinderException(absl::StrCat(clause, " cannot contain subqueries"));
	case ExpressionClass::DEFAULT:
		return BindResult(absl::StrCat(clause, " cannot contain DEFAULT clause"));
	case ExpressionClass::WINDOW:
		return BindResult(absl::StrCat(clause, " cannot contain window functions!"));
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

string TableFunctionBinder::UnsupportedAggregateMessage() {
	return absl::StrCat(clause, " cannot contain aggregates!");
}

} // namespace duckdb
