#include "iresearch/optimizer/scalar_fn_pushdown.hpp"
#include "iresearch/common/types.hpp"
#include "iresearch/function/builtin_function_lookup.hpp"
#include "iresearch/function/scalar/string_functions.hpp"
#include "iresearch/planner/expression/bound_cast_expression.hpp"
#include "iresearch/planner/expression/bound_columnref_expression.hpp"
#include "iresearch/planner/expression/bound_comparison_expression.hpp"
#include "iresearch/planner/expression/bound_constant_expression.hpp"
#include "iresearch/planner/expression/bound_function_expression.hpp"
#include "iresearch/planner/expression/bound_operator_expression.hpp"
#include "iresearch/planner/filter/expression_filter.hpp"
#include "iresearch/planner/operator/logical_get.hpp"
#include "iresearch/planner/operator/logical_projection.hpp"

namespace duckdb {

namespace {

optional_ptr<const BoundColumnRefExpression> ComputedColumn(const BoundFunctionExpression &expr) {
	auto &children = expr.GetChildren();
	if (children.empty() || children[0]->GetExpressionType() != ExpressionType::BOUND_COLUMN_REF) {
		return nullptr;
	}
	for (idx_t i = 1; i < children.size(); i++) {
		if (children[i]->GetExpressionClass() != ExpressionClass::BOUND_CONSTANT) {
			return nullptr;
		}
	}
	return &children[0]->Cast<BoundColumnRefExpression>();
}

struct EmptinessFilter {
	TableIndex table_index;
	ProjectionIndex column;
	std::unique_ptr<Expression> original;
};

void EmptinessAsLength(ClientContext &context, LogicalOperator &op, std::vector<EmptinessFilter> &rewritten) {
	for (auto &child : op.children) {
		EmptinessAsLength(context, *child, rewritten);
	}
	if (op.type != LogicalOperatorType::LOGICAL_GET) {
		return;
	}
	auto &get = op.Cast<LogicalGet>();
	if (!get.function.projection_expression_pushdown || get.function.projection_pushdown_keeps_filters) {
		return;
	}
	for (auto &entry : get.table_filters) {
		auto &filter = ExpressionFilter::GetExpressionFilter(entry.Filter(), "EmptinessAsLength");
		const auto emptiness = ExpressionFilter::GetEmptiness(*filter.expr);
		if (!emptiness || emptiness->input->GetExpressionClass() != ExpressionClass::BOUND_REF) {
			continue;
		}
		std::vector<std::unique_ptr<Expression>> arguments;
		arguments.push_back(emptiness->input->Copy());
		auto length = BoundComparisonExpression::Create(
		    emptiness->empty ? ExpressionType::COMPARE_EQUAL : ExpressionType::COMPARE_GREATERTHAN,
		    BindBuiltinScalarFunction(context, OctetLengthFun::Name, std::move(arguments)),
		    std::make_unique<BoundConstantExpression>(Value::BIGINT(0)));
		rewritten.push_back({get.table_index, entry.GetIndex(), std::move(filter.expr)});
		filter.expr = std::move(length);
	}
}

void RestoreUnpushedEmptiness(LogicalOperator &op, std::vector<EmptinessFilter> &rewritten) {
	for (auto &child : op.children) {
		RestoreUnpushedEmptiness(*child, rewritten);
	}
	if (op.type != LogicalOperatorType::LOGICAL_GET) {
		return;
	}
	auto &get = op.Cast<LogicalGet>();
	for (auto &entry : rewritten) {
		if (entry.table_index != get.table_index || !entry.original) {
			continue;
		}
		auto filter = get.table_filters.TryGetFilterByColumnIndexMutable(entry.column);
		if (!filter) {
			continue;
		}
		auto &expression = ExpressionFilter::GetExpressionFilter(*filter, "RestoreUnpushedEmptiness");
		if (!BoundComparisonExpression::IsComparison(*expression.expr)) {
			continue;
		}
		const auto function = ExpressionFilter::GetColumnFunction(
		    BoundComparisonExpression::Left(expression.expr->Cast<BoundFunctionExpression>()));
		if (function && function->kind == ExpressionFilter::ColumnFunction::Kind::OCTET_LENGTH) {
			expression.expr = std::move(entry.original);
		}
	}
}

} // namespace

std::unique_ptr<LogicalOperator> ScalarFnPushdown::Optimize(std::unique_ptr<LogicalOperator> op) {
	std::vector<EmptinessFilter> rewritten;
	EmptinessAsLength(context, *op, rewritten);
	op = PushdownOptimize<ScalarFnCollect, ScalarFnReplace>(context, std::move(op));
	RestoreUnpushedEmptiness(*op, rewritten);
	return op;
}

void ScalarFnCollect::VisitOperator(LogicalOperator &op) {
	if (op.type == LogicalOperatorType::LOGICAL_PROJECTION &&
	    projections.count(op.Cast<LogicalProjection>().table_index)) {
		VisitOperatorChildren(op);
		for (auto &expr : op.expressions) {
			if (expr->GetExpressionType() != ExpressionType::BOUND_COLUMN_REF) {
				VisitExpression(&expr);
			}
		}
		return;
	}
	LogicalOperatorVisitor::VisitOperator(op);
}

std::unique_ptr<Expression> ScalarFnCollect::VisitReplace(BoundColumnRefExpression &expr, std::unique_ptr<Expression> *ptr) {
	if (const auto binding = Resolve(expr.Binding(), analyses, projections)) {
		// Column is used without function applied to it, register a conflict.
		// Not emplace() as we need to update the value if it was present
		binding->analysis.col_to_expr[binding->column_index] = nullptr;
	}
	return std::move(*ptr);
}

std::unique_ptr<Expression> ScalarFnCollect::VisitReplace(BoundFunctionExpression &expr, std::unique_ptr<Expression> *ptr) {
	if (BoundCastExpression::IsCast(expr)) {
		// Casts are handled by the dedicated cast pushdown (CastCollect/CastReplace). Descend into the cast so its
		// child column is registered as a conflict for scalar-function pushdown, matching the pre-function behavior.
		return nullptr;
	}
	const auto bound_col = ComputedColumn(expr);
	if (!bound_col) {
		// Descend into children so e.g. fn(col, other) still sees "col" and
		// registers a conflict
		return nullptr;
	}
	const auto binding = Resolve(bound_col->Binding(), analyses, projections);
	if (!binding) {
		return nullptr;
	}
	auto &col_to_expr = binding->analysis.col_to_expr;

	if (auto it = col_to_expr.find(binding->column_index); it == col_to_expr.end()) {
		// This is the first time we see the column used by a single function.
		const auto checked = null_checked.find(&binding->analysis);
		const bool null_checked_column =
		    checked != null_checked.end() && checked->second.count(binding->column_index) != 0;
		col_to_expr.emplace(binding->column_index,
		                    null_checked_column && !ExpressionFilter::GetColumnFunction(expr) ? nullptr : &expr);
	} else if (it->second == nullptr || !it->second->Equals(expr)) {
		// Either column is used with different function in "expr" or
		// there already is a conflict.
		it->second = nullptr;
	}
	binding->analysis.candidates.insert(&expr);

	return std::move(*ptr);
}

std::unique_ptr<Expression> ScalarFnCollect::VisitReplace(BoundOperatorExpression &expr, std::unique_ptr<Expression> *ptr) {
	if ((expr.GetExpressionType() != ExpressionType::OPERATOR_IS_NULL &&
	     expr.GetExpressionType() != ExpressionType::OPERATOR_IS_NOT_NULL) ||
	    expr.GetChildren().size() != 1 ||
	    expr.GetChildren()[0]->GetExpressionType() != ExpressionType::BOUND_COLUMN_REF) {
		return nullptr;
	}
	const auto binding =
	    Resolve(expr.GetChildren()[0]->Cast<BoundColumnRefExpression>().Binding(), analyses, projections);
	if (!binding) {
		return nullptr;
	}
	auto &col_to_expr = binding->analysis.col_to_expr;
	if (auto it = col_to_expr.find(binding->column_index); it == col_to_expr.end()) {
		null_checked[&binding->analysis].insert(binding->column_index);
	} else if (it->second && !ExpressionFilter::GetColumnFunction(*it->second)) {
		it->second = nullptr;
	}
	return std::move(*ptr);
}

std::unique_ptr<Expression> ScalarFnReplace::VisitReplace(BoundColumnRefExpression &expr, std::unique_ptr<Expression> *ptr) {
	const auto binding = Resolve(expr.Binding(), analyses, projections);
	if (!binding) {
		return std::move(*ptr);
	}

	const auto &[analysis, column_index, projection, projection_column_index] = *binding;
	if (CanPushdownColumn(analysis, column_index)) {
		const LogicalType return_type = analysis.get.returned_types[analysis.StorageIndex(column_index)];
		expr.SetReturnType(return_type);
		if (projection != nullptr && !projection->types.empty()) {
			projection->types[projection_column_index] = return_type;
		}
	}

	return std::move(*ptr);
}

std::unique_ptr<Expression> ScalarFnReplace::VisitReplace(BoundFunctionExpression &expr, std::unique_ptr<Expression> *ptr) {
	if (BoundCastExpression::IsCast(expr)) {
		// Casts are handled by the dedicated cast pushdown (CastCollect/CastReplace).
		return nullptr;
	}
	const auto bound_col = ComputedColumn(expr);
	if (!bound_col) {
		return nullptr; // Same as in ScalarFnCollect::VisitReplace
	}
	std::unique_ptr<Expression> &bound_col_base = expr.GetChildrenMutable()[0];
	const auto binding = Resolve(bound_col->Binding(), analyses, projections);
	if (!binding) {
		return nullptr;
	}

	const auto &[analysis, column_index, projection, projection_column_index] = *binding;
	if (!CanPushdownColumn(analysis, column_index)) {
		return std::move(*ptr);
	}
	if (!analysis.candidates.count(&expr)) {
		return nullptr;
	}

	const LogicalType return_type = analysis.get.returned_types[analysis.StorageIndex(column_index)];
	bound_col_base->SetReturnType(return_type);
	if (projection != nullptr && !projection->types.empty()) {
		projection->types[projection_column_index] = return_type;
	}
	return std::move(bound_col_base);
}

ScalarFnCollect::ScalarFnCollect(Analyses &analyses, const Projections &projections)
    : analyses(analyses), projections(projections) {
}

ScalarFnReplace::ScalarFnReplace(Analyses &analyses, const Projections &projections)
    : analyses(analyses), projections(projections) {
}
} // namespace duckdb
