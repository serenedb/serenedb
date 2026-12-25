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
class ColumnAliasBinder;
class HavingBinder;
class OperatorExpression;

class ColumnQualifier {
public:
	explicit ColumnQualifier(Binder &binder, optional_ptr<std::vector<DummyBinding>> lambda_bindings = nullptr,
	                         optional_ptr<ColumnAliasBinder> alias_binder = nullptr,
	                         optional_ptr<HavingBinder> having_binder = nullptr);
	virtual ~ColumnQualifier() = default;

	bool report_errors = true;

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
	std::unique_ptr<ParsedExpression> QualifyColumnName(ColumnRefExpression &col_ref, ErrorData &error);
	//! Recursively qualifies the column references in the (children) of the expression. Passes on the
	//! within_function_expression state from outer expressions, or sets it
	void QualifyColumnNames(std::unique_ptr<ParsedExpression> &expr, std::vector<identifier_set_t> &lambda_params,
	                        const bool within_function_expression = false);

	CatalogEntryLookup QualifyFunction(FunctionExpression &function);

private:
	Binder &binder;
	optional_ptr<std::vector<DummyBinding>> lambda_bindings;
	optional_ptr<ColumnAliasBinder> alias_binder;
	optional_ptr<HavingBinder> having_binder;

private:
	std::unique_ptr<ParsedExpression> QualifyColumnNameWithManyDotsInternal(ColumnRefExpression &col_ref, ErrorData &error,
	                                                                   idx_t &struct_extract_start);
	//! Whether the names up to table_index, a (possibly nested) table qualification that starts with a catalog or a
	//! schema, match a binding in the current bind context
	bool TableBindingExists(const std::vector<Identifier> &names, idx_t table_index, bool has_catalog);
	//! Whether any binding in the current bind context has the given table name (ignoring catalog/schema)
	bool TableNameExists(const Identifier &table_name);

	std::unique_ptr<ParsedExpression> QualifyColumnNameInternal(ColumnRefExpression &col_ref, ErrorData &error);
	std::unique_ptr<ParsedExpression> QualifyFunctionParameter(const ColumnRefExpression &col_ref);
	optional_ptr<Binding> GetNamedTable(const ColumnRefExpression &col_ref);
	std::unique_ptr<ParsedExpression> QualifyFieldOfRow(OperatorExpression &extract,
	                                               const std::vector<identifier_set_t> &lambda_params);
};

} // namespace duckdb
