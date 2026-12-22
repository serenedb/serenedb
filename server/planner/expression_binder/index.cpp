#include "server/planner/expression_binder/index.hpp"
#include "server/catalog/catalog.hpp"

#include "server/parser/parsed_data/alter_table_info.hpp"
#include "server/parser/parsed_data/create_index_info.hpp"
#include "server/parser/expression/columnref.hpp"
#include "server/planner/expression/columnref.hpp"
#include "server/planner/column_binding.hpp"
#include "server/planner/expression/iterator.hpp"
#include "server/function/lambda_functions.hpp"
#include "server/database/config.hpp"
#include "server/database/database.hpp"
#include "server/planner/operator/get.hpp"
#include "server/planner/operator/create_index.hpp"
#include "server/planner/operator/filter.hpp"

namespace duckdb {

IndexBinder::IndexBinder(Binder &binder, ClientContext &context) : ExpressionBinder(binder, context) {
}

void IndexBinder::InitCreateIndexInfo(LogicalGet &get, CreateIndexInfo &info) {
	auto &column_ids = get.GetColumnIds();
	for (auto &column_id : column_ids) {
		if (column_id.IsVirtualColumn()) {
			throw BinderException("cannot create an index on the virtual column \"%s\"",
			                      get.GetColumnName(column_id).GetIdentifierName());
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
		throw BinderException("Index keys cannot contain expressions with side effects. Function %s is not immutable.",
		                      InconsistentPart(*result).Cast<BoundFunctionExpression>().Function().GetName());
	}
	if (key_requires_rebind) {
		throw BinderException("Index keys cannot contain expressions with side effects.");
	}
	return result;
}

BindResult IndexBinder::BindExpression(std::unique_ptr<ParsedExpression> &expr_ptr, idx_t depth, bool root_expression) {
	auto &expr = *expr_ptr;
	switch (expr.GetExpressionClass()) {
	case ExpressionClass::WINDOW:
		return BindResult(BinderException::Unsupported(expr, "window functions are not allowed in index expressions"));
	case ExpressionClass::SUBQUERY:
		return BindResult(BinderException::Unsupported(expr, "cannot use subquery in index expressions"));
	default:
		return ExpressionBinder::BindExpression(expr_ptr, depth);
	}
}

std::string IndexBinder::UnsupportedAggregateMessage() {
	return "aggregate functions are not allowed in index expressions";
}

} // namespace duckdb
