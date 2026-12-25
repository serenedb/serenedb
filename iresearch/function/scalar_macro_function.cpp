//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/function/scalar_macro_function.hpp
//
//
//===----------------------------------------------------------------------===//

#include "iresearch/function/scalar_macro_function.hpp"
#include "iresearch/planner/table_binding.hpp"
#include "iresearch/parser/expression/columnref_expression.hpp"
#include "iresearch/planner/expression_binder.hpp"

#include "iresearch/function/macro_function.hpp"
#include "iresearch/parser/expression/constant_expression.hpp"
#include "iresearch/parser/parsed_expression_iterator.hpp"

#include <absl/strings/str_cat.h>

namespace duckdb {

ScalarMacroFunction::ScalarMacroFunction(std::unique_ptr<ParsedExpression> expression)
    : MacroFunction(MacroType::SCALAR_MACRO), expression(std::move(expression)) {
}

ScalarMacroFunction::ScalarMacroFunction(void) : MacroFunction(MacroType::SCALAR_MACRO) {
}

std::unique_ptr<MacroFunction> ScalarMacroFunction::Copy() const {
	auto result = std::make_unique<ScalarMacroFunction>();
	result->expression = expression->Copy();
	result->query_body = query_body;
	CopyProperties(*result);

	return std::move(result);
}

void RemoveQualificationRecursive(std::unique_ptr<ParsedExpression> &root_expr) {
	ParsedExpressionIterator::VisitExpressionMutable<ColumnRefExpression>(
	    *root_expr, [&](ColumnRefExpression &col_ref) {
		    auto &col_names = col_ref.ColumnNamesMutable();
		    if (col_names.size() == 2 && col_names[0].StartsWith(DummyBinding::DUMMY_NAME)) {
			    col_names.erase(col_names.begin());
		    }
	    });
}

std::string ScalarMacroFunction::ToSQL() const {
	// In case of nested macro's we need to fix it a bit
	auto expression_copy = expression->Copy();
	RemoveQualificationRecursive(expression_copy);
	auto result = MacroFunction::ToSQL();
	absl::StrAppend(&result, "(", expression_copy->ToString(), ")");
	return result;
}

} // namespace duckdb
