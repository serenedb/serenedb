#include "iresearch/parser/expression/lambda_expression.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include "iresearch/common/exception/binder_exception.hpp"
#include "iresearch/common/serializer/serializer.hpp"
#include "iresearch/common/types/hash.hpp"
#include "iresearch/parser/expression/columnref_expression.hpp"
#include "iresearch/parser/expression/function_expression.hpp"

namespace duckdb {

namespace {

const ColumnRefExpression &LambdaParameter(const ParsedExpression &expr) {
	if (expr.GetExpressionClass() != ExpressionClass::COLUMN_REF || expr.Cast<ColumnRefExpression>().IsQualified()) {
		throw BinderException("Invalid lambda parameters! Parameters must be unqualified comma-separated names like x "
		                      "or x, y.");
	}
	return expr.Cast<ColumnRefExpression>();
}

} // namespace

LambdaExpression::LambdaExpression() : ParsedExpression(ExpressionType::LAMBDA, ExpressionClass::LAMBDA) {
}

LambdaExpression::LambdaExpression(std::vector<std::string> named_parameters_p, std::unique_ptr<ParsedExpression> expr)
    : ParsedExpression(ExpressionType::LAMBDA, ExpressionClass::LAMBDA), expr(std::move(expr)) {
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

std::vector<std::reference_wrapper<const ColumnRefExpression>> LambdaExpression::ExtractColumnRefExpressions() const {
	std::vector<std::reference_wrapper<const ColumnRefExpression>> column_refs;
	if (Left().GetExpressionClass() == ExpressionClass::FUNCTION &&
	    Left().Cast<FunctionExpression>().FunctionName() == "row") {
		for (auto &child : Left().Cast<FunctionExpression>().GetArguments()) {
			column_refs.emplace_back(LambdaParameter(child.GetExpression()));
		}
	}
	if (column_refs.empty()) {
		column_refs.emplace_back(LambdaParameter(Left()));
	}
	return column_refs;
}

identifier_set_t LambdaExpression::ParameterNames() const {
	identifier_set_t names;
	for (auto &column_ref : ExtractColumnRefExpressions()) {
		names.insert(column_ref.get().GetColumnName());
	}
	return names;
}

bool LambdaExpression::IsLambdaParameter(const std::vector<identifier_set_t> &lambda_params,
                                         const ColumnRefExpression &reference) {
	return absl::c_any_of(lambda_params, [&](const identifier_set_t &level) {
		return level.contains(reference.ColumnNames().front());
	});
}

std::string LambdaExpression::ToString() const {
	return absl::StrCat("(lambda ",
	                    absl::StrJoin(ExtractColumnRefExpressions(), ", ",
	                                  [](std::string *out, const std::reference_wrapper<const ColumnRefExpression> &column_ref) {
		                                  out->append(column_ref.get().ToString());
	                                  }),
	                    ": ", Right().ToString(), ")");
}

} // namespace duckdb
