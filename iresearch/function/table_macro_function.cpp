//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/function/table_macro_function.hpp
//
//
//===----------------------------------------------------------------------===//
//! The SelectStatement of the view
#include "iresearch/function/table_macro_function.hpp"

#include "iresearch/parser/expression/constant_expression.hpp"
#include "iresearch/parser/query_node.hpp"

#include <absl/strings/str_cat.h>

namespace duckdb {

TableMacroFunction::TableMacroFunction(unique_ptr<QueryNode> query_node)
    : MacroFunction(MacroType::TABLE_MACRO), query_node(std::move(query_node)) {
}

TableMacroFunction::TableMacroFunction(void) : MacroFunction(MacroType::TABLE_MACRO) {
}

unique_ptr<MacroFunction> TableMacroFunction::Copy() const {
	auto result = make_uniq<TableMacroFunction>();
	result->query_node = query_node->Copy();
	this->CopyProperties(*result);
	return std::move(result);
}

string TableMacroFunction::ToSQL() const {
	auto result = MacroFunction::ToSQL();
	absl::StrAppend(&result, "TABLE (", query_node->ToString(), ")");
	return result;
}

} // namespace duckdb
