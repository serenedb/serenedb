#include "iresearch/planner/expression_binder/index_binder.hpp"
#include "iresearch/catalog/catalog.hpp"

#include "iresearch/parser/parsed_data/alter_table_info.hpp"
#include "iresearch/parser/parsed_data/create_index_info.hpp"
#include "iresearch/parser/expression/columnref_expression.hpp"
#include "iresearch/planner/expression/bound_columnref_expression.hpp"
#include "iresearch/planner/column_binding.hpp"
#include "iresearch/planner/expression_iterator.hpp"
#include "iresearch/function/lambda_functions.hpp"
#include "iresearch/main/config.hpp"
#include "iresearch/main/database.hpp"
#include "iresearch/planner/operator/logical_get.hpp"
#include "iresearch/planner/operator/logical_create_index.hpp"
#include "iresearch/planner/operator/logical_filter.hpp"

namespace duckdb {

IndexBinder::IndexBinder(Binder &binder, ClientContext &context) : ExpressionBinder(binder, context) {
}

void IndexBinder::InitCreateIndexInfo(LogicalGet &get, CreateIndexInfo &info) {
	auto &column_ids = get.GetColumnIds();
	for (auto &column_id : column_ids) {
		if (column_id.IsVirtualColumn()) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
			                ERR_MSG("cannot create an index on the virtual column \"",
			                        get.GetColumnName(column_id).GetIdentifierName(), "\""));
		}
		auto col_id = column_id.GetPrimaryIndex();
		info.column_ids.push_back(col_id);
		info.scan_types.push_back(get.returned_types[col_id]);
	}

	info.scan_types.emplace_back(LogicalType::ROW_TYPE);
	info.names = get.names;
	// the index lives in the same (possibly nested) schema as the table it is created on
	info.SetQualifiedName(get.GetTable()->GetQualifiedName(info.GetQualifiedName().Name()));
	get.AddColumnId(COLUMN_IDENTIFIER_ROW_ID);
}

static const Expression &InconsistentPart(const Expression &expr) {
	optional_ptr<const Expression> part;
	ExpressionIterator::EnumerateChildren(expr, [&](const Expression &child) {
		if (!part && !child.IsConsistent()) {
			part = &InconsistentPart(child);
		}
	});
	if (part) {
		return *part;
	}
	if (expr.GetExpressionClass() == ExpressionClass::BOUND_FUNCTION) {
		auto &function = expr.Cast<BoundFunctionExpression>();
		if (function.Function().HasBindLambdaCallback()) {
			auto lambda = function.BindInfo()->Cast<LambdaFunctionData>().GetLambdaExpression();
			if (lambda && !lambda->IsConsistent()) {
				return InconsistentPart(*lambda);
			}
		}
	}
	return expr;
}

std::unique_ptr<Expression> IndexBinder::BindKey(std::unique_ptr<ParsedExpression> &key) {
	// The expressions are bound again when the index is loaded, so they cannot depend on the session or the query
	// they are bound in (e.g. now(), getvariable()) - such functions are folded to constants while binding.
	auto &properties = binder.GetStatementProperties();
	const auto statement_requires_rebind = properties.always_require_rebind;
	properties.always_require_rebind = false;
	auto result = Bind(key);
	const auto key_requires_rebind = properties.always_require_rebind;
	properties.always_require_rebind = statement_requires_rebind;
	if (!result->IsConsistent()) {
		THROW_SQL_ERROR(
		    ERR_CODE(ERRCODE_INVALID_OBJECT_DEFINITION),
		    ERR_MSG("Index keys cannot contain expressions with side effects. Function ",
		            SQLQuotedIdentifier::ToString(InconsistentPart(*result).Cast<BoundFunctionExpression>().Function().GetName()),
		            " is not immutable."));
	}
	if (key_requires_rebind) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_OBJECT_DEFINITION),
		                ERR_MSG("Index keys cannot contain expressions with side effects."));
	}
	return result;
}

BindResult IndexBinder::BindExpression(std::unique_ptr<ParsedExpression> &expr_ptr, idx_t depth, bool root_expression) {
	auto &expr = *expr_ptr;
	switch (expr.GetExpressionClass()) {
	case ExpressionClass::WINDOW:
		return BindResult(ERROR_DATA(ERR_CODE(ERRCODE_WINDOWING_ERROR),
		                             ERR_MSG("window functions are not allowed in index expressions"),
		                             CURSOR_POS(expr.GetQueryLocation())));
	case ExpressionClass::SUBQUERY:
		return BindResult(ERROR_DATA(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
		                             ERR_MSG("cannot use subquery in index expressions"),
		                             CURSOR_POS(expr.GetQueryLocation())));
	case ExpressionClass::COLUMN_REF: {
		const auto &name = expr.Cast<ColumnRefExpression>().GetColumnName();
		for (auto &binding : binder.bind_context.GetMatchingBindings(name)) {
			column_t column_index;
			if (!binding.get().TryGetBindingIndex(name, column_index) || !IsVirtualColumn(column_index)) {
				continue;
			}
			const bool constant_on_every_row =
			    column_index == COLUMN_IDENTIFIER_XMIN || column_index == COLUMN_IDENTIFIER_XMAX ||
			    column_index == COLUMN_IDENTIFIER_CMIN || column_index == COLUMN_IDENTIFIER_CMAX;
			if (!constant_on_every_row) {
				return BindResult(ERROR_DATA(
				    ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
				    ERR_MSG("cannot create an index on the virtual column \"", name.GetIdentifierName(), "\""),
				    CURSOR_POS(expr.GetQueryLocation())));
			}
		}
		return ExpressionBinder::BindExpression(expr_ptr, depth);
	}
	default:
		return ExpressionBinder::BindExpression(expr_ptr, depth);
	}
}

std::string IndexBinder::UnsupportedAggregateMessage() {
	return "aggregate functions are not allowed in index expressions";
}

} // namespace duckdb
