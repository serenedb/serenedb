//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/planner/column_qualifier.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/catalog/entry_lookup_info.hpp"
#include "iresearch/planner/binder.hpp"

namespace duckdb {
class HavingBinder;

class ColumnQualifier {
public:
	explicit ColumnQualifier(Binder &binder, optional_ptr<std::vector<DummyBinding>> lambda_bindings = nullptr,
	                         optional_ptr<HavingBinder> having_binder = nullptr);
	virtual ~ColumnQualifier() = default;

	bool report_errors = true;
	NameCase rule = NameCase::Any;

	//! Returns the STRUCT_EXTRACT operator expression
	std::unique_ptr<ParsedExpression> CreateStructExtract(std::unique_ptr<ParsedExpression> base, const Identifier &field_name);
	//! Returns a STRUCT_PACK function expression
	std::unique_ptr<ParsedExpression> CreateStructPack(ColumnRefExpression &col_ref);

	//! Returns a qualified column reference from a column name
	std::unique_ptr<ParsedExpression> QualifyColumnName(const ParsedExpression &expr, const Identifier &column_name,
	                                               ErrorData &error);
	//! Returns a qualified column reference from a column reference with column_names.size() > 2
	std::unique_ptr<ParsedExpression> QualifyColumnNameWithManyDots(ColumnRefExpression &col_ref, ErrorData &error);
	//! Returns a qualified column reference from a column reference
	std::unique_ptr<ParsedExpression> QualifyColumnName(ColumnRefExpression &col_ref, NameCase pass, ErrorData &error);
	//! Enables special-handling of lambda parameters by tracking them in the lambda_params vector
	void QualifyColumnNamesInLambda(FunctionExpression &function, std::vector<identifier_set_t> &lambda_params);
	//! Recursively qualifies the column references in the (children) of the expression. Passes on the
	//! within_function_expression state from outer expressions, or sets it
	void QualifyColumnNames(std::unique_ptr<ParsedExpression> &expr, std::vector<identifier_set_t> &lambda_params,
	                        const bool within_function_expression = false);

	CatalogEntryLookup QualifyFunction(FunctionExpression &function);
	bool YieldsToEnclosingTable(const ColumnRefExpression &col_ref);

private:
	Binder &binder;
	optional_ptr<std::vector<DummyBinding>> lambda_bindings;
	optional_ptr<HavingBinder> having_binder;
	NameCase name_case = NameCase::Any;

private:
	std::unique_ptr<ParsedExpression> QualifyColumnNameWithManyDotsInternal(ColumnRefExpression &col_ref, ErrorData &error,
	                                                                   idx_t &struct_extract_start);
	//! Whether the given (possibly nested) table qualification matches a binding in the current bind context
	bool TableBindingExists(const BindingAlias &alias);
	//! Whether any binding in the current bind context has the given table name (ignoring catalog/schema)
	bool TableNameExists(const Identifier &table_name);
	bool HasColumnInAnyCase(const Identifier &column_name);
	bool NamesEnclosingTable(ColumnRefExpression &col_ref);

	std::unique_ptr<ParsedExpression> QualifyColumnNameInternal(ColumnRefExpression &col_ref, ErrorData &error);
	std::unique_ptr<ParsedExpression> QualifyFunctionParameter(const ColumnRefExpression &col_ref);
};

} // namespace duckdb
