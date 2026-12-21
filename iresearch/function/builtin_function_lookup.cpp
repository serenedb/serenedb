#include "iresearch/function/builtin_function_lookup.hpp"

#include "iresearch/catalog/catalog.hpp"
#include "iresearch/catalog/catalog_entry/aggregate_function_catalog_entry.hpp"
#include "iresearch/catalog/catalog_entry/scalar_function_catalog_entry.hpp"
#include "iresearch/catalog/catalog_entry/window_function_catalog_entry.hpp"
#include "iresearch/function/function_binder.hpp"
#include "iresearch/planner/expression/bound_function_expression.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

std::shared_ptr<const ScalarFunction> GetBuiltinScalarFunction(ClientContext &context, const Identifier &name,
                                                          const std::vector<LogicalType> &arguments) {
	auto &entry = Catalog::GetBuiltinEntry<ScalarFunctionCatalogEntry>(context, name);
	return entry.functions.GetFunctionByArguments(context, arguments);
}

std::shared_ptr<const AggregateFunction> GetBuiltinAggregateFunction(ClientContext &context, const Identifier &name,
                                                                const std::vector<LogicalType> &arguments) {
	auto &entry = Catalog::GetBuiltinEntry<AggregateFunctionCatalogEntry>(context, name);
	return entry.functions.GetFunctionByArguments(context, arguments);
}

std::shared_ptr<const AggregateFunction> TryGetBuiltinAggregateFunction(ClientContext &context, const Identifier &name,
                                                                   const std::vector<LogicalType> &arguments) {
	auto &entry = Catalog::GetBuiltinEntry<AggregateFunctionCatalogEntry>(context, name);

	ErrorData error;
	FunctionBinder function_binder(context);
	auto index = function_binder.BindFunction(entry.functions.name, entry.functions, arguments, error);
	if (!index.IsValid()) {
		return nullptr;
	}
	return entry.functions.GetFunctionByOffset(index.GetIndex());
}

std::shared_ptr<const WindowFunction> GetBuiltinWindowFunction(ClientContext &context, const Identifier &name,
                                                          const std::vector<LogicalType> &arguments) {
	auto &entry = Catalog::GetBuiltinEntry<WindowFunctionCatalogEntry>(context, name);
	return entry.functions.GetFunctionByArguments(context, arguments);
}

std::unique_ptr<Expression> BindBuiltinScalarExpression(ClientContext &context, const Identifier &name,
                                                   std::vector<std::unique_ptr<Expression>> children) {
	auto &entry = Catalog::GetBuiltinEntry<ScalarFunctionCatalogEntry>(context, name);

	// Bind the children as the arguments of a call, so that functions that capture the aliases of their arguments
	// (e.g. struct_pack) receive them as named arguments
	std::vector<std::pair<Identifier, std::unique_ptr<Expression>>> arguments;
	arguments.reserve(children.size());
	for (auto &child : children) {
		arguments.emplace_back(Identifier(), std::move(child));
	}

	ErrorData error;
	FunctionBinder function_binder(context);
	auto expr = function_binder.BindScalarFunction(entry, std::move(arguments), error);
	if (!expr) {
		error.Throw();
	}
	return expr;
}

std::unique_ptr<BoundFunctionExpression> BindBuiltinScalarFunction(ClientContext &context, const Identifier &name,
                                                              std::vector<std::unique_ptr<Expression>> children) {
	auto expr = BindBuiltinScalarExpression(context, name, std::move(children));
	if (expr->GetExpressionClass() != ExpressionClass::BOUND_FUNCTION) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("BindBuiltinScalarFunction did not return a BoundFunctionExpression"));
	}
	return irs::utils::downCast<BoundFunctionExpression>(std::move(expr));
}

} // namespace duckdb
