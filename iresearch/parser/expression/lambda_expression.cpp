#include "iresearch/parser/expression/lambda_expression.hpp"

#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include "iresearch/common/serializer/serializer.hpp"
#include "iresearch/common/types/hash.hpp"
#include "iresearch/parser/expression/columnref_expression.hpp"
#include "iresearch/parser/expression/function_expression.hpp"

namespace duckdb {

LambdaExpression::LambdaExpression() : ParsedExpression(ExpressionType::LAMBDA, ExpressionClass::LAMBDA) {
}

LambdaExpression::LambdaExpression(std::vector<std::string> named_parameters_p, std::unique_ptr<ParsedExpression> expr)
    : ParsedExpression(ExpressionType::LAMBDA, ExpressionClass::LAMBDA), syntax_type(LambdaSyntaxType::LAMBDA_KEYWORD),
      expr(std::move(expr)) {
	if (named_parameters_p.size() == 1) {
		lhs = std::make_unique<ColumnRefExpression>(Identifier(named_parameters_p.back()));
		return;
	}
	// Create a dummy row function and insert the children.
	std::vector<std::unique_ptr<ParsedExpression>> children;
	for (const auto &name : named_parameters_p) {
		auto child = std::make_unique<ColumnRefExpression>(Identifier(name));
		children.push_back(std::move(child));
	}
	lhs = std::make_unique<FunctionExpression>("row", std::move(children));
}

LambdaExpression::LambdaExpression(std::unique_ptr<ParsedExpression> lhs, std::unique_ptr<ParsedExpression> expr)
    : ParsedExpression(ExpressionType::LAMBDA, ExpressionClass::LAMBDA), syntax_type(LambdaSyntaxType::SINGLE_ARROW),
      lhs(std::move(lhs)), expr(std::move(expr)) {
}

std::vector<std::reference_wrapper<const ParsedExpression>> LambdaExpression::ExtractColumnRefExpressions(std::string &error_message) const {
	// we return an error message because we can't throw a binder exception here,
	// since we can't distinguish between a lambda function and the JSON operator yet
	std::vector<std::reference_wrapper<const ParsedExpression>> column_refs;

	if (Left().GetExpressionClass() == ExpressionClass::COLUMN_REF) {
		// single column reference
		column_refs.emplace_back(Left());
		return column_refs;
	}

	if (Left().GetExpressionClass() == ExpressionClass::FUNCTION) {
		// list of column references
		auto &func_expr = Left().Cast<FunctionExpression>();
		if (func_expr.FunctionName() != "row") {
			error_message = InvalidParametersErrorMessage();
			return column_refs;
		}

		for (auto &child : func_expr.GetArguments()) {
			if (child.GetExpression().GetExpressionClass() != ExpressionClass::COLUMN_REF) {
				error_message = InvalidParametersErrorMessage();
				return column_refs;
			}
			column_refs.emplace_back(child.GetExpression());
		}
	}

	if (column_refs.empty()) {
		error_message = InvalidParametersErrorMessage();
	}
	return column_refs;
}

std::string LambdaExpression::InvalidParametersErrorMessage() {
	// FIXME: remove this once we only support the new lambda syntax.
	return "Invalid lambda parameters! Parameters must be unqualified comma-separated names like x or (x, y).";
}

bool LambdaExpression::IsLambdaParameter(const std::vector<identifier_set_t> &lambda_params,
                                         const Identifier &parameter_name, NameCase rule) {
	return absl::c_any_of(lambda_params, [&](const identifier_set_t &level) {
		return level.contains(parameter_name) ||
		       (rule == NameCase::Any && absl::c_any_of(level, [&](const Identifier &parameter) {
			        return SameInAnyCase(parameter, parameter_name);
		        }));
	});
}

std::string LambdaExpression::ToString() const {
	if (GetLambdaSyntaxType() != LambdaSyntaxType::LAMBDA_KEYWORD) {
		return absl::StrCat("(", Left().ToString(), " -> ", Right().ToString(), ")");
	}

	std::string error_message;
	const auto column_refs = ExtractColumnRefExpressions(error_message);
	return absl::StrCat("(lambda ",
	                    absl::StrJoin(column_refs, ", ",
	                                  [](std::string *out, const std::reference_wrapper<const ParsedExpression> &column_ref) {
		                                  out->append(column_ref.get().Cast<ColumnRefExpression>().ToString());
	                                  }),
	                    ": ", Right().ToString(), ")");
}

} // namespace duckdb
