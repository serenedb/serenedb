#include "iresearch/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "iresearch/common/string_util.hpp"
#include "iresearch/function/scalar/nested_functions.hpp"
#include "iresearch/parser/expression/columnref_expression.hpp"
#include "iresearch/parser/expression/constant_expression.hpp"
#include "iresearch/parser/expression/function_expression.hpp"
#include "iresearch/parser/expression/operator_expression.hpp"
#include "iresearch/parser/expression/positional_reference_expression.hpp"
#include "iresearch/parser/expression/subquery_expression.hpp"
#include "iresearch/parser/parsed_expression_iterator.hpp"
#include "iresearch/planner/binder.hpp"
#include "iresearch/planner/column_qualifier.hpp"
#include "iresearch/planner/expression/bound_columnref_expression.hpp"
#include "iresearch/planner/expression/bound_constant_expression.hpp"
#include "iresearch/planner/expression_binder.hpp"
#include "iresearch/planner/expression_binder/where_binder.hpp"
#include "iresearch/planner/column_qualifier.hpp"

namespace duckdb {

std::unique_ptr<ParsedExpression> ExpressionBinder::GetSQLValueFunction(const Identifier &column_name) {
	return binder.GetSQLValueFunction(column_name);
}

std::unique_ptr<ParsedExpression> ExpressionBinder::CreateStructExtract(std::unique_ptr<ParsedExpression> base,
                                                                   const Identifier &field_name) {
	ColumnQualifier qualifier(binder);
	return qualifier.CreateStructExtract(std::move(base), field_name);
}

void ExpressionBinder::QualifyColumnNames(Binder &binder, std::unique_ptr<ParsedExpression> &expr,
                                          optional_ptr<ColumnAliasBinder> alias_binder) {
	ColumnQualifier qualifier(binder, nullptr, alias_binder);
	qualifier.report_errors = false;
	std::vector<identifier_set_t> lambda_params;
	qualifier.QualifyColumnNames(expr, lambda_params);
}

std::unique_ptr<ColumnQualifier> ExpressionBinder::CreateColumnQualifier() {
	return std::make_unique<ColumnQualifier>(binder, lambda_bindings);
}

bool ExpressionBinder::MatchesGroup(ParsedExpression &expr) {
	return false;
}

bool ExpressionBinder::ClaimsAlias(ColumnRefExpression &colref) {
	return false;
}

BindResult ExpressionBinder::BindExpression(LambdaRefExpression &lambda_ref, idx_t depth) {
	D_ASSERT(lambda_bindings && lambda_ref.LambdaIndex() < lambda_bindings->size());
	return (*lambda_bindings)[lambda_ref.LambdaIndex()].Bind(lambda_ref, depth);
}

std::unique_ptr<ParsedExpression> ExpressionBinder::QualifyColumnName(ColumnRefExpression &col_ref, ErrorData &error) {
	ColumnQualifier qualifier(binder, lambda_bindings);
	return qualifier.QualifyColumnName(col_ref, error);
}

BindResult ExpressionBinder::BindCallerColumn(ColumnRefExpression &col_ref, idx_t depth,
                                              std::unique_ptr<ParsedExpression> &expr_ptr) {
	auto result = BindInEnclosingScope(col_ref, depth, expr_ptr, ErrorData());
	if (!result.HasError() || !IsPotentialAlias(col_ref)) {
		return result;
	}
	auto value_function = GetSQLValueFunction(col_ref.GetColumnName());
	return value_function ? BindExpression(value_function, depth) : std::move(result);
}

BindResult ExpressionBinder::BindExpression(ColumnRefExpression &col_ref_p, idx_t depth, bool root_expression,
                                            std::unique_ptr<ParsedExpression> &expr_ptr) {
	if (binder.GetBindingMode() == BindingMode::EXTRACT_NAMES ||
	    binder.GetBindingMode() == BindingMode::EXTRACT_QUALIFIED_NAMES) {
		return BindResult(std::make_unique<BoundConstantExpression>(Value(LogicalType::SQLNULL)));
	}
	if (col_ref_p.MacroParameter().IsValid()) {
		return Bind(expr_ptr, depth, root_expression);
	}
	if (names_hidden && !IsArgumentReference(col_ref_p)) {
		return BindCallerColumn(col_ref_p, depth, expr_ptr);
	}

	ErrorData error;
	auto expr = QualifyColumnName(col_ref_p, error);
	if (!expr) {
		// column wasn't found
		if (ExpressionBinder::IsPotentialAlias(col_ref_p)) {
			BindResult alias_result;
			auto found_alias = TryResolveAliasReference(col_ref_p, depth, root_expression, alias_result, expr_ptr);
			if (found_alias) {
				return alias_result;
			}

			auto value_function = GetSQLValueFunction(col_ref_p.GetColumnName());
			if (value_function) {
				return BindExpression(value_function, depth);
			}
		}
		// the name does not resolve in this scope: look for it in the enclosing ones
		return BindInEnclosingScope(col_ref_p, depth, expr_ptr, std::move(error));
	}

	expr->SetQueryLocation(col_ref_p.GetQueryLocation());

	// the above QualifyColumnName returns a generated expression for a generated
	// column, and struct_extract for a struct, or a lambda reference expression,
	// all of them are not column reference expressions, so we return here
	if (expr->GetExpressionType() != ExpressionType::COLUMN_REF) {
		auto alias = expr->GetAlias();
		auto result = BindExpression(expr, depth);
		if (!result.HasError()) {
			result.expression->SetAlias(std::move(alias));
			return result;
		}
		// this scope reads the name as something other than a column, e.g a struct extract of one of its own columns,
		// which does not bind.
		// An enclosing scope may still read it as a column, as in `z.z` where this scope has a column `z` and `z` is
		// also a table alias further out.
		return BindInEnclosingScope(col_ref_p, depth, expr_ptr, std::move(result.error));
	}

	// the above QualifyColumnName returned an individual column reference
	// expression, which we resolve to either a base table or a subquery expression,
	// and if it was a macro parameter, then we let macro_binding bind it to the argument
	BindResult result;
	auto &col_ref = expr->Cast<ColumnRefExpression>();
	D_ASSERT(col_ref.IsQualified());
	// the table qualifier is the component directly before the column name
	auto &names = col_ref.ColumnNames();
	auto &table_name = names[names.size() - 2];

	const bool macro_parameter = binder.macro_binding && table_name == binder.macro_binding->GetAlias();
	if (macro_parameter) {
		result = binder.macro_binding->Bind(col_ref, depth);
	} else {
		result = binder.bind_context.BindColumn(col_ref, depth);
	}

	if (result.HasError()) {
		result.error.AddQueryLocation(col_ref_p);
		return result;
	}
	if (macro_parameter) {
		return result;
	}

	// we bound the column reference
	BoundColumnReferenceInfo ref;
	ref.name = col_ref.ColumnNames().back();
	ref.query_location = col_ref.GetQueryLocation();
	bound_columns.push_back(std::move(ref));
	return result;
}

} // namespace duckdb
