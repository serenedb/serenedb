#include "iresearch/parser/expression/lambda_expression.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include "iresearch/common/exception/binder_exception.hpp"
#include "iresearch/common/name_lookup.hpp"
#include "iresearch/common/serializer/serializer.hpp"
#include "iresearch/common/types/hash.hpp"
#include "iresearch/parser/expression/columnref_expression.hpp"
#include "iresearch/parser/expression/function_expression.hpp"
#include "iresearch/parser/parsed_expression_iterator.hpp"

namespace duckdb {

namespace {

const ColumnRefExpression &LambdaParameter(const ParsedExpression &expr) {
	if (expr.GetExpressionClass() != ExpressionClass::COLUMN_REF || expr.Cast<ColumnRefExpression>().IsQualified()) {
		throw BinderException("Invalid lambda parameters! Parameters must be unqualified comma-separated names like x "
		                      "or x, y.");
	}
	return expr.Cast<ColumnRefExpression>();
}

void RenameReferences(ParsedExpression &expr, const Identifier &from, const Identifier &to) {
	switch (expr.GetExpressionClass()) {
	case ExpressionClass::COLUMN_REF: {
		auto &column = expr.Cast<ColumnRefExpression>();
		if (!column.resolved && column.ColumnNames().front() == from) {
			column.ColumnNamesMutable().front() = to;
		}
		return;
	}
	case ExpressionClass::LAMBDA:
		if (expr.Cast<LambdaExpression>().ParameterNames().contains(from)) {
			return;
		}
		break;
	default:
		break;
	}
	ParsedExpressionIterator::EnumerateChildren(
	    expr, [&](ParsedExpression &child) { RenameReferences(child, from, to); });
}

void SpellReferences(ParsedExpression &expr, const std::vector<std::string> &parameters,
                     std::vector<identifier_set_t> &hidden) {
	const auto spell = [&](Identifier &name) {
		if (expr.CaseOfPart(0) == NameCase::Exact || LambdaExpression::IsLambdaParameter(hidden, name)) {
			return;
		}
		if (const auto parameter = FindName(parameters, name, NameCase::Any)) {
			name = Identifier(parameter.name);
		}
	};
	switch (expr.GetExpressionClass()) {
	case ExpressionClass::COLUMN_REF:
		if (auto &column = expr.Cast<ColumnRefExpression>(); !column.resolved) {
			spell(column.ColumnNamesMutable().front());
		}
		return;
	case ExpressionClass::FUNCTION: {
		auto &name = expr.Cast<FunctionExpression>().GetQualifiedNameMutable();
		if (!name.schema.empty()) {
			spell(name.place.empty() ? name.schema : name.place);
		}
		break;
	}
	case ExpressionClass::LAMBDA: {
		auto &lambda = expr.Cast<LambdaExpression>();
		hidden.push_back(lambda.ParameterNames());
		SpellReferences(*lambda.RightMutable(), parameters, hidden);
		hidden.pop_back();
		return;
	}
	default:
		break;
	}
	ParsedExpressionIterator::EnumerateChildren(
	    expr, [&](ParsedExpression &child) { SpellReferences(child, parameters, hidden); });
}

} // namespace

LambdaExpression::LambdaExpression() : ParsedExpression(ExpressionType::LAMBDA, ExpressionClass::LAMBDA) {
}

LambdaExpression::LambdaExpression(std::vector<std::string> named_parameters_p, std::unique_ptr<ParsedExpression> expr)
    : ParsedExpression(ExpressionType::LAMBDA, ExpressionClass::LAMBDA), expr(std::move(expr)) {
	if (absl::c_any_of(named_parameters_p, HasCapital)) {
		std::vector<identifier_set_t> hidden;
		SpellReferences(*this->expr, named_parameters_p, hidden);
	}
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
	lhs = FunctionExpression::Builtin("row", std::move(children));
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

void LambdaExpression::RenameParameter(const Identifier &from, const Identifier &to) {
	RenameReferences(*lhs, from, to);
	RenameReferences(*expr, from, to);
}

bool LambdaExpression::IsLambdaParameter(const std::vector<identifier_set_t> &lambda_params,
                                         const ColumnRefExpression &column) {
	return !column.resolved && IsLambdaParameter(lambda_params, column.ColumnNames().front());
}

bool LambdaExpression::IsLambdaParameter(const std::vector<identifier_set_t> &lambda_params,
                                         const Identifier &parameter_name) {
	for (const auto &level : lambda_params) {
		if (level.find(parameter_name) != level.end()) {
			return true;
		}
	}
	return false;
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
