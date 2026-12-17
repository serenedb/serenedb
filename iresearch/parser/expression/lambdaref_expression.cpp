#include "iresearch/parser/expression/lambdaref_expression.hpp"

#include "iresearch/common/types/hash.hpp"
#include "iresearch/planner/table_binding.hpp"

namespace duckdb {

LambdaRefExpression::LambdaRefExpression(idx_t lambda_idx, Identifier column_name_p)
    : ParsedExpression(ExpressionType::LAMBDA_REF, ExpressionClass::LAMBDA_REF), lambda_idx(lambda_idx),
      column_name(std::move(column_name_p)) {
	alias = column_name;
}

bool LambdaRefExpression::IsScalar() const {
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
	                ERR_MSG("lambda reference expressions are transient, IsScalar should never be called"));
}

Identifier LambdaRefExpression::GetName() const {
	return column_name;
}

std::string LambdaRefExpression::ToString() const {
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
	                ERR_MSG("lambda reference expressions are transient, ToString should never be called"));
}

std::unique_ptr<ParsedExpression>
LambdaRefExpression::FindMatchingBinding(optional_ptr<std::vector<DummyBinding>> &lambda_bindings,
                                         const Identifier &column_name) {
	// if this is a lambda parameter, then we temporarily add a BoundLambdaRef,
	// which we capture and remove later

	// inner lambda parameters have precedence over outer lambda parameters, and
	// lambda parameters have precedence over macros and columns

	if (lambda_bindings) {
		for (idx_t i = lambda_bindings->size(); i > 0; i--) {
			if ((*lambda_bindings)[i - 1].HasMatchingBinding(column_name)) {
				D_ASSERT((*lambda_bindings)[i - 1].GetBindingAlias().IsSet());
				return std::make_unique<LambdaRefExpression>(i - 1, column_name);
			}
		}
	}

	return nullptr;
}

} // namespace duckdb
