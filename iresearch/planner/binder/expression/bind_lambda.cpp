#include "iresearch/parser/expression/lambda_expression.hpp"
#include "iresearch/parser/expression/operator_expression.hpp"
#include "iresearch/planner/expression_binder.hpp"
#include "iresearch/planner/bind_context.hpp"
#include "iresearch/parser/expression/columnref_expression.hpp"
#include "iresearch/planner/binder.hpp"
#include "iresearch/parser/expression/function_expression.hpp"
#include "iresearch/planner/expression/bound_reference_expression.hpp"
#include "iresearch/planner/expression/bound_lambdaref_expression.hpp"
#include "iresearch/planner/expression/bound_lambda_expression.hpp"
#include "iresearch/planner/expression_iterator.hpp"

#include <absl/cleanup/cleanup.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

namespace duckdb {

static idx_t GetLambdaParamCount(std::vector<DummyBinding> &lambda_bindings) {
	idx_t count = 0;
	for (auto &binding : lambda_bindings) {
		count += binding.GetColumnCount();
	}
	return count;
}

static idx_t GetLambdaParamIndex(std::vector<DummyBinding> &lambda_bindings, const BoundLambdaExpression &bound_lambda_expr,
                                 const BoundLambdaRefExpression &bound_lambda_ref_expr) {
	D_ASSERT(bound_lambda_ref_expr.LambdaIndex() < lambda_bindings.size());
	idx_t offset = 0;
	// count the remaining lambda parameters BEFORE the current lambda parameter,
	// as these will be in front of the current lambda parameter in the input chunk
	for (idx_t i = bound_lambda_ref_expr.LambdaIndex() + 1; i < lambda_bindings.size(); i++) {
		offset += lambda_bindings[i].GetColumnCount();
	}
	offset += lambda_bindings[bound_lambda_ref_expr.LambdaIndex()].GetColumnCount() -
	          bound_lambda_ref_expr.Binding().column_index - 1;
	offset += bound_lambda_expr.ParameterCount();
	return offset;
}

static void ExtractParameter(const ParsedExpression &expr, std::vector<Identifier> &column_names,
                             std::vector<std::string> &column_aliases) {
	auto &column_ref = expr.Cast<ColumnRefExpression>();
	if (column_ref.IsQualified() || column_ref.MacroParameter().IsValid()) {
		throw BinderException(LambdaExpression::InvalidParametersErrorMessage());
	}

	column_names.emplace_back(column_ref.GetName());
	column_aliases.push_back(column_ref.ToString());
}

static void ExtractParameters(LambdaExpression &expr, std::vector<Identifier> &column_names,
                              std::vector<std::string> &column_aliases) {
	// extract the lambda parameters, which are a single column
	// reference, or a list of column references (ROW function)
	std::string error_message;
	auto column_refs = expr.ExtractColumnRefExpressions(error_message);
	if (!error_message.empty()) {
		throw BinderException(error_message);
	}

	for (const auto &column_ref : column_refs) {
		ExtractParameter(column_ref.get(), column_names, column_aliases);
	}
	D_ASSERT(!column_names.empty());
}

BindResult ExpressionBinder::BindExpression(LambdaExpression &expr, idx_t depth,
                                            const std::vector<LogicalType> &function_child_types,
                                            optional_ptr<bind_lambda_function_t> bind_lambda_function,
                                            optional_ptr<BindLambdaContext> bind_lambda_context) {
	if (expr.GetLambdaSyntaxType() == LambdaSyntaxType::LAMBDA_KEYWORD && !bind_lambda_function) {
		return BindResult("invalid lambda expression");
	}

	if (!bind_lambda_function) {
		// This is not a lambda expression, but the JSON arrow operator.
		// Remember the original expression in case of a binding error.
		if (!expr.CopiedExprMutable()) {
			expr.CopiedExprMutable() = expr.Right().Copy();
		}
		OperatorExpression arrow_expr(ExpressionType::ARROW, std::move(expr.LeftMutable()),
		                              std::move(expr.RightMutable()));
		auto bind_result = BindExpression(arrow_expr, depth);

		// The arrow_expr now might contain bound nodes.
		// Restore the original expression.
		if (bind_result.HasError()) {
			D_ASSERT(arrow_expr.GetChildrenMutable().size() == 2);
			expr.LeftMutable() = std::move(arrow_expr.GetChildrenMutable()[0]);
			expr.RightMutable() = std::move(arrow_expr.GetChildrenMutable()[1]);
		}
		return bind_result;
	}

	// extract and verify lambda parameters to create dummy columns
	std::vector<LogicalType> column_types;
	std::vector<Identifier> column_names;
	std::vector<std::string> column_aliases;
	ExtractParameters(expr, column_names, column_aliases);
	for (idx_t i = 0; i < column_names.size(); i++) {
		column_types.push_back((*bind_lambda_function)(context, function_child_types, i, bind_lambda_context));
	}

	// base table alias
	auto table_alias = absl::StrJoin(column_aliases, ", ");
	if (column_aliases.size() > 1) {
		table_alias = absl::StrCat("(", table_alias, ")");
	}

	// create a lambda binding and push it to the lambda bindings vector
	std::vector<DummyBinding> local_bindings;
	if (!lambda_bindings) {
		lambda_bindings = &local_bindings;
	}
	DummyBinding new_lambda_binding(column_types, column_names, table_alias);
	lambda_bindings->push_back(new_lambda_binding);
	absl::Cleanup pop_lambda_binding = [&] {
		lambda_bindings->pop_back();
		// successfully bound a subtree of nested lambdas, set this to nullptr in case other parts of the
		// query also contain lambdas
		if (lambda_bindings->empty()) {
			lambda_bindings = nullptr;
		}
	};

	if (expr.CopiedExprMutable()) {
		expr.RightMutable() = std::move(expr.CopiedExprMutable());
	}
	auto result = BindExpression(expr.RightMutable(), depth, false);
	std::move(pop_lambda_binding).Invoke();

	if (result.HasError()) {
		result.error.Throw();
	}

	auto bound_lambda = std::make_unique<BoundLambdaExpression>(ExpressionType::LAMBDA, LogicalType::LAMBDA,
	                                                     std::move(result.expression), column_names.size());
	bound_lambda->SetParameterNames(std::move(column_names));
	return BindResult(std::move(bound_lambda));
}

void ExpressionBinder::TransformCapturedLambdaColumn(std::unique_ptr<Expression> &original,
                                                     std::unique_ptr<Expression> &replacement,
                                                     BoundLambdaExpression &bound_lambda_expr,
                                                     const optional_ptr<bind_lambda_function_t> bind_lambda_function,
                                                     const optional_ptr<BindLambdaContext> bind_lambda_context,
                                                     const std::vector<LogicalType> &function_child_types) {
	// check if the original expression is a lambda parameter
	if (original->GetExpressionClass() == ExpressionClass::BOUND_LAMBDA_REF) {
		auto &bound_lambda_ref = original->Cast<BoundLambdaRefExpression>();
		auto alias = bound_lambda_ref.GetAlias();

		// refers to a lambda parameter outside the current lambda function
		// so the lambda parameter will be inside the lambda_bindings
		if (lambda_bindings && bound_lambda_ref.LambdaIndex() != lambda_bindings->size()) {
			auto &binding = (*lambda_bindings)[bound_lambda_ref.LambdaIndex()];
			auto &column_names = binding.GetColumnNames();
			auto &column_types = binding.GetColumnTypes();
			D_ASSERT(column_names.size() == column_types.size());

			// find the matching dummy column in the lambda binding
			for (idx_t column_idx = 0; column_idx < binding.GetColumnCount(); column_idx++) {
				if (ProjectionIndex(column_idx) == bound_lambda_ref.Binding().column_index) {
					// now create the replacement
					auto index = GetLambdaParamIndex(*lambda_bindings, bound_lambda_expr, bound_lambda_ref);
					replacement =
					    std::make_unique<BoundReferenceExpression>(column_names[column_idx], column_types[column_idx], index);
					return;
				}
			}

			// error resolving the lambda index
			throw InternalException("Failed to bind lambda parameter internally");
		}
		// refers to a lambda parameter inside the current lambda function
		auto logical_type = (*bind_lambda_function)(context, function_child_types,
		                                            bound_lambda_ref.Binding().column_index, bind_lambda_context);
		auto index = bound_lambda_expr.ParameterCount() - bound_lambda_ref.Binding().column_index - 1;
		replacement = std::make_unique<BoundReferenceExpression>(alias, logical_type, index);
		return;
	}

	// this is not a lambda parameter, get the capture offset
	idx_t offset = 0;
	if (lambda_bindings) {
		offset += GetLambdaParamCount(*lambda_bindings);
	}
	offset += bound_lambda_expr.ParameterCount();
	offset += bound_lambda_expr.CapturesMutable().size();

	replacement = std::make_unique<BoundReferenceExpression>(original->GetAlias(), original->GetReturnType(), offset);
	bound_lambda_expr.CapturesMutable().push_back(std::move(original));
}

std::unique_ptr<Expression>
ExpressionBinder::CaptureLambdaColumns(BoundLambdaExpression &bound_lambda_expr, Expression &expr,
                                       const optional_ptr<bind_lambda_function_t> bind_lambda_function,
                                       const optional_ptr<BindLambdaContext> bind_lambda_context,
                                       const std::vector<LogicalType> &function_child_types) {
	if (expr.GetExpressionClass() == ExpressionClass::BOUND_SUBQUERY) {
		throw BinderException("subqueries in lambda expressions are not supported");
	}

	// lambdas are bound depth-first, so an inner lambda has already had its own columns captured by the
	// time we get here - its captures are children of the function it belongs to, which we do visit
	if (expr.GetExpressionClass() == ExpressionClass::BOUND_LAMBDA) {
		return nullptr;
	}

	// we do not need to replace anything, as these will be constant in the lambda expression
	// when executed by the expression executor
	if (expr.GetExpressionClass() == ExpressionClass::BOUND_CONSTANT) {
		return nullptr;
	}

	// these expression classes do not have children, transform them
	if (expr.GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF ||
	    expr.GetExpressionClass() == ExpressionClass::BOUND_PARAMETER ||
	    expr.GetExpressionClass() == ExpressionClass::BOUND_LAMBDA_REF) {
		if (expr.GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF) {
			// Search for UNNEST.
			auto &column_binding = expr.Cast<BoundColumnRefExpression>().Binding();
			ThrowIfUnnestInLambda(column_binding);
		}

		auto original = expr.Copy();
		std::unique_ptr<Expression> replacement;
		TransformCapturedLambdaColumn(original, replacement, bound_lambda_expr, bind_lambda_function,
		                              bind_lambda_context, function_child_types);
		replacement->Verify();
		return replacement;
	}

	// recursively enumerate the children of the expression
	ExpressionIterator::EnumerateChildren(expr, [&](std::unique_ptr<Expression> &child) {
		auto replacement = CaptureLambdaColumns(bound_lambda_expr, *child, bind_lambda_function, bind_lambda_context,
		                                        function_child_types);
		if (replacement) {
			child = std::move(replacement);
		}
	});
	expr.Verify();
	return nullptr;
}

} // namespace duckdb
