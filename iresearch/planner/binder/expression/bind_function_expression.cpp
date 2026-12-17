#include "iresearch/catalog/catalog.hpp"
#include "iresearch/logging/log_manager.hpp"
#include "iresearch/catalog/catalog_entry/aggregate_function_catalog_entry.hpp"
#include "iresearch/catalog/catalog_entry/scalar_function_catalog_entry.hpp"
#include "iresearch/catalog/catalog_entry/macro_catalog_entry.hpp"
#include "iresearch/catalog/catalog_entry/scalar_macro_catalog_entry.hpp"
#include "iresearch/catalog/catalog_entry/table_function_catalog_entry.hpp"
#include "iresearch/catalog/catalog_entry/table_macro_catalog_entry.hpp"
#include "iresearch/catalog/catalog_entry/window_function_catalog_entry.hpp"
#include "iresearch/common/assert.hpp"
#include "iresearch/common/string_util.hpp"
#include "iresearch/function/function_binder.hpp"
#include "iresearch/parser/expression/constant_expression.hpp"
#include "iresearch/parser/expression/function_expression.hpp"
#include "iresearch/parser/expression/lambda_expression.hpp"
#include "iresearch/parser/srf_utils.hpp"
#include "iresearch/planner/binder.hpp"
#include "iresearch/planner/expression/bound_cast_expression.hpp"
#include "iresearch/planner/expression/bound_constant_expression.hpp"
#include "iresearch/planner/expression/bound_function_expression.hpp"
#include "iresearch/planner/expression/bound_lambda_expression.hpp"
#include "iresearch/planner/expression/bound_reference_expression.hpp"
#include "iresearch/planner/expression_binder.hpp"
#include "iresearch/planner/expression_iterator.hpp"
#include "iresearch/planner/column_qualifier.hpp"
#include "iresearch/planner/expression_binder/select_binder.hpp"
#include "iresearch/main/settings.hpp"
#include "iresearch/utils/pg/error_position.hpp"

#include <absl/algorithm/container.h>
#include <absl/cleanup/cleanup.h>
#include <absl/strings/str_cat.h>

#include <functional>

namespace duckdb {

namespace {

static bool TypeContainsDecimal(const LogicalType &type) {
	switch (type.id()) {
	case LogicalTypeId::DECIMAL:
		return true;
	case LogicalTypeId::LIST:
		return TypeContainsDecimal(ListType::GetChildType(type));
	case LogicalTypeId::ARRAY:
		return TypeContainsDecimal(ArrayType::GetChildType(type));
	case LogicalTypeId::STRUCT:
	case LogicalTypeId::TUPLE: {
		for (const auto &child : StructType::GetChildTypes(type)) {
			if (TypeContainsDecimal(child.second)) {
				return true;
			}
		}
		return false;
	}
	case LogicalTypeId::MAP:
		return TypeContainsDecimal(MapType::KeyType(type)) || TypeContainsDecimal(MapType::ValueType(type));
	case LogicalTypeId::UNION: {
		for (const auto &child : UnionType::CopyMemberTypes(type)) {
			if (TypeContainsDecimal(child.second)) {
				return true;
			}
		}
		return false;
	}
	default:
		return false;
	}
}

class ListReduceBindLambdaContext final : public BindLambdaContext {
public:
	explicit ListReduceBindLambdaContext(LogicalType accumulator_type) : accumulator_type(std::move(accumulator_type)) {
	}

	const LogicalType accumulator_type;
};

LogicalType ListReduceBindLambdaOverride(ClientContext &context, const std::vector<LogicalType> &function_child_types,
                                         const idx_t parameter_idx,
                                         optional_ptr<BindLambdaContext> bind_lambda_context) {
	D_ASSERT(bind_lambda_context);
	auto bind_context = bind_lambda_context->Cast<ListReduceBindLambdaContext>();

	auto list_child_type = function_child_types[0];
	if (list_child_type.id() != LogicalTypeId::SQLNULL && list_child_type.id() != LogicalTypeId::UNKNOWN) {
		if (list_child_type.id() == LogicalTypeId::ARRAY) {
			list_child_type = ArrayType::GetChildType(list_child_type);
		} else if (list_child_type.id() == LogicalTypeId::LIST) {
			list_child_type = ListType::GetChildType(list_child_type);
		} else {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("The first argument must be a list or array type"));
		}
	}
	switch (parameter_idx) {
	case 0:
		return bind_context.accumulator_type;
	case 1:
		return list_child_type;
	case 2:
		return LogicalType::BIGINT;
	default:
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
		                ERR_MSG("This lambda function only supports up to three lambda parameters!"));
	}
}

using bind_lambda_expression_t =
    std::function<BindResult(LambdaExpression &, idx_t, const std::vector<LogicalType> &,
                             optional_ptr<bind_lambda_function_t>, optional_ptr<BindLambdaContext>)>;

struct ListReduceRebindResult {
	bool did_rebind = false;
	std::vector<LogicalType> capture_child_types;
	bind_lambda_function_t override_bind_lambda = nullptr;
	std::unique_ptr<BindLambdaContext> override_bind_lambda_context;
	LogicalType override_accumulator_type_storage;
	bool override_has_accumulator_type = false;
};

ListReduceRebindResult MaybeRebindListReduceLambda(ClientContext &context, idx_t depth,
                                                   const std::vector<LogicalType> &function_child_types,
                                                   bind_lambda_function_t bind_lambda_function,
                                                   BindResult &bind_lambda_result,
                                                   const bind_lambda_expression_t &bind_lambda_expression,
                                                   optional_ptr<BindLambdaContext> bind_lambda_context,
                                                   const std::unique_ptr<ParsedExpression> &lambda_expr_copy) {
	ListReduceRebindResult result;
	result.capture_child_types = function_child_types;

	const bool has_initial = function_child_types.size() == 3;
	auto &bound_lambda_expr = bind_lambda_result.expression->Cast<BoundLambdaExpression>();
	const auto &lambda_return_type = bound_lambda_expr.LambdaExpr()->GetReturnType();

	auto list_child_type = function_child_types[0];
	if (list_child_type.id() != LogicalTypeId::SQLNULL && list_child_type.id() != LogicalTypeId::UNKNOWN) {
		if (list_child_type.id() == LogicalTypeId::ARRAY) {
			list_child_type = ArrayType::GetChildType(list_child_type);
		} else if (list_child_type.id() == LogicalTypeId::LIST) {
			list_child_type = ListType::GetChildType(list_child_type);
		} else {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
			                ERR_MSG("The first argument must be a list or array type"));
		}
	}

	LogicalType accumulator_type;
	if (has_initial) {
		const auto &initial_type = function_child_types[2];
		if (!LogicalType::TryGetMaxLogicalType(context, initial_type, lambda_return_type, accumulator_type)) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
			                ERR_MSG("No common super type between initial value type ", initial_type.ToString(),
			                        " and lambda return type ", lambda_return_type.ToString()));
		}
	} else {
		if (!LogicalType::TryGetMaxLogicalType(context, list_child_type, lambda_return_type, accumulator_type)) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
			                ERR_MSG("No common super type between list element type ", list_child_type.ToString(),
			                        " and lambda return type ", lambda_return_type.ToString()));
		}
	}

	if (has_initial) {
		D_ASSERT(lambda_expr_copy);
		auto rebind_child_types = function_child_types;
		rebind_child_types[2] = accumulator_type;

		if (accumulator_type != function_child_types[2]) {
			auto &lambda_expr_rebind = lambda_expr_copy->Cast<LambdaExpression>();
			bind_lambda_result = bind_lambda_expression(lambda_expr_rebind, depth, rebind_child_types,
			                                            &bind_lambda_function, bind_lambda_context);
			if (bind_lambda_result.HasError()) {
				bind_lambda_result.error.Throw();
			}
		}

		auto &rebound_lambda_expr = bind_lambda_result.expression->Cast<BoundLambdaExpression>();
		// Avoid repeated rebinds for DECIMAL type widening by forcing the lambda return type to the chosen
		// accumulator type when decimals are involved.
		if (TypeContainsDecimal(accumulator_type) ||
		    TypeContainsDecimal(rebound_lambda_expr.LambdaExpr()->GetReturnType())) {
			if (rebound_lambda_expr.LambdaExpr()->GetReturnType() != accumulator_type) {
				const auto old_return_type = rebound_lambda_expr.LambdaExpr()->GetReturnType();
				auto cast_expr = BoundCastExpression::AddCastToType(context, rebound_lambda_expr.LambdaExpr()->Copy(),
				                                                    accumulator_type);
				if (!cast_expr) {
					THROW_SQL_ERROR(ERR_CODE(ERRCODE_CANNOT_COERCE),
					                ERR_MSG("Could not cast lambda return type ", old_return_type.ToString(),
					                        " to accumulator type ", accumulator_type.ToString()));
				}
				rebound_lambda_expr.SetLambdaExpr(std::move(cast_expr));
			}
		}
		result.did_rebind = true;
		result.capture_child_types = std::move(rebind_child_types);
	} else if (accumulator_type != list_child_type) {
		if (!lambda_expr_copy) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("list_reduce lambda copy is missing for rebind"));
		}
		auto &lambda_expr_rebind = lambda_expr_copy->Cast<LambdaExpression>();
		result.override_bind_lambda = &ListReduceBindLambdaOverride;
		result.override_bind_lambda_context = std::make_unique<ListReduceBindLambdaContext>(accumulator_type);
		bind_lambda_result = bind_lambda_expression(lambda_expr_rebind, depth, function_child_types,
		                                            &result.override_bind_lambda, *result.override_bind_lambda_context);
		if (bind_lambda_result.HasError()) {
			bind_lambda_result.error.Throw();
		}
		result.did_rebind = true;
		result.override_accumulator_type_storage = accumulator_type;
		result.override_has_accumulator_type = true;
	}

	return result;
}

bool IsListLiteral(const ParsedExpression &expr) {
	if (expr.GetExpressionClass() != ExpressionClass::FUNCTION) {
		return false;
	}
	auto &function = expr.Cast<FunctionExpression>();
	return !function.IsOperator() && function.GetQualifiedName().Schema().empty() &&
	       function.FunctionName() == "list_value";
}

bool IsLambdaArgument(const FunctionArgument &argument) {
	return ExpressionBinder::HoldsLambda(argument.GetExpression());
}

//! Whether the call passes a lambda, or a list literal holding one, where an overload of the function takes a lambda
//! source, at the parameter's position or by its name, and no overload that takes a lambda there can take the call by
//! its positions and names
bool TakesLambdaSource(ClientContext &context, const FunctionExpression &function,
                       const ScalarFunctionCatalogEntry &func) {
	auto &args = function.GetArguments();
	if (absl::c_none_of(args, IsLambdaArgument)) {
		return false;
	}
	std::vector<LogicalType> positional;
	std::vector<std::pair<Identifier, LogicalType>> named;
	for (auto &arg : args) {
		if (arg.HasName()) {
			named.emplace_back(arg.GetName(), LogicalType::UNKNOWN);
		} else {
			positional.emplace_back(LogicalType::UNKNOWN);
		}
	}
	const auto source_type = FunctionSignature::LambdaSourceType();
	bool source = false;
	for (idx_t i = 0; i < args.size(); i++) {
		if (!IsLambdaArgument(args[i])) {
			continue;
		}
		for (auto &overload : func.functions.functions) {
			auto &signature = overload->GetSignature();
			const auto index = args[i].HasName() ? signature.GetParameterIndexByName(args[i].GetName())
			                   : i < signature.GetPositionalParameterCount() ? optional_idx(i)
			                                                                 : optional_idx();
			if (!index.IsValid()) {
				continue;
			}
			auto &type = signature.GetParameter(index.GetIndex()).GetType();
			if (type == source_type) {
				source = true;
			} else if (type.id() == LogicalTypeId::LAMBDA &&
			           FunctionOverloads::Cost(context, *overload, positional, named).IsValid()) {
				return false;
			}
		}
	}
	return source;
}

constexpr const char *DEPRECATED_LAMBDA_ARROW =
    "Deprecated lambda arrow (->) detected. Please transition to the new lambda syntax, "
    "i.e., lambda x, i: x + i.";

} // namespace

void ExpressionBinder::VerifyLambdaSyntax(LambdaSyntaxType syntax_type) {
	if (syntax_type == LambdaSyntaxType::SINGLE_ARROW) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR), ERR_MSG(DEPRECATED_LAMBDA_ARROW));
	}
}

bool ExpressionBinder::HoldsLambda(const ParsedExpression &expr) {
	if (expr.GetExpressionClass() == ExpressionClass::LAMBDA) {
		return true;
	}
	if (!IsListLiteral(expr)) {
		return false;
	}
	for (auto &element : expr.Cast<FunctionExpression>().GetArguments()) {
		if (HoldsLambda(element.GetExpression())) {
			return true;
		}
	}
	return false;
}

std::unique_ptr<Expression> ExpressionBinder::BindLambdaSource(std::unique_ptr<ParsedExpression> &expr, idx_t depth,
                                                          ErrorData &error) {
	if (expr->GetExpressionClass() == ExpressionClass::LAMBDA) {
		auto &lambda = expr->Cast<LambdaExpression>();
		VerifyLambdaSyntax(lambda.GetLambdaSyntaxType());
		return std::make_unique<BoundConstantExpression>(
		    Value(lambda.ToString()).WithType(FunctionSignature::LambdaSourceType()));
	}
	auto &list = expr->Cast<FunctionExpression>();
	std::vector<std::unique_ptr<Expression>> elements;
	for (auto &element : list.GetArgumentsMutable()) {
		auto &child = element.GetExpressionMutable();
		elements.push_back(HoldsLambda(*child) ? BindLambdaSource(child, depth, error)
		                                       : BindChild(child, depth, error));
		if (!elements.back()) {
			return nullptr;
		}
	}
	FunctionBinder function_binder(binder);
	return function_binder.BindScalarFunction(Identifier::DefaultSchema(), "list_value", std::move(elements), false,
	                                          &binder);
}

BindResult ExpressionBinder::TryBindLambdaOrJson(FunctionExpression &function, idx_t depth, CatalogEntry &func,
                                                 const LambdaSyntaxType syntax_type) {
	if (syntax_type == LambdaSyntaxType::LAMBDA_KEYWORD) {
		// lambda x: x + 1 syntax.
		return BindLambdaFunction(function, func.Cast<ScalarFunctionCatalogEntry>(), depth);
	}

	BindResult lambda_bind_result;
	ErrorData error;
	try {
		lambda_bind_result = BindLambdaFunction(function, func.Cast<ScalarFunctionCatalogEntry>(), depth);
	} catch (const std::exception &ex) {
		error = ErrorData(ex);
	}

	if (error.HasError()) {
		if (error.Code() == ERRCODE_INDETERMINATE_DATATYPE) {
			VerifyLambdaSyntax(syntax_type);
		}
		error.Throw();
	}

	if (!lambda_bind_result.HasError()) {
		VerifyLambdaSyntax(syntax_type);
		return lambda_bind_result;
	}

	auto json_bind_result = BindFunction(function, func.Cast<ScalarFunctionCatalogEntry>(), depth);
	if (!json_bind_result.HasError()) {
		return json_bind_result;
	}

	return BindResult(ERROR_DATA(ERR_CODE(ERRCODE_UNDEFINED_FUNCTION),
	                             ERR_MSG("failed to bind function, either: ", lambda_bind_result.error.RawMessage(),
	                                     "\n or: ", json_bind_result.error.RawMessage()),
	                             CURSOR_POS(function.GetQueryLocation())));
}

CatalogEntryLookup ExpressionBinder::BindFunction(FunctionExpression &function) {
	QueryErrorContext error_context(function.GetQueryLocation());

	ColumnQualifier qualifier(binder);
	auto found = qualifier.QualifyFunction(function);
	if (found.entry) {
		return found;
	}
	// scalar lookup missed - fall back to table function / table macro so the
	// outer switch can route to the unnest rewrite (PG-compat SRF in SELECT)
	// or surface the canonical procedure error.
	EntryLookupInfo table_function_lookup(CatalogType::TABLE_FUNCTION_ENTRY, function.GetQualifiedName(),
	                                      error_context);
	found.entry = GetCatalogEntry(AclMode::NoRights, table_function_lookup, OnEntryNotFound::RETURN_NULL);
	if (!found.entry) {
		// not a table function - rebind to throw a real catalog-missing error
		EntryLookupInfo function_lookup(CatalogType::SCALAR_FUNCTION_ENTRY, function.GetQualifiedName(), error_context);
		found.entry = GetCatalogEntry(AclMode::NoRights, function_lookup, OnEntryNotFound::THROW_EXCEPTION);
	}
	return found;
}

template <class T>
static void CheapestOverload(ClientContext &context, const FunctionSet<T> &functions, const std::vector<LogicalType> &types,
                             optional_idx &cheapest) {
	for (auto &overload : functions.functions) {
		auto cost = FunctionOverloads::Cost(context, *overload, types, {});
		if (cost.IsValid() && (!cheapest.IsValid() || cost.GetIndex() < cheapest.GetIndex())) {
			cheapest = cost;
		}
	}
}

bool ExpressionBinder::PrefersShadowedRoutine(FunctionExpression &function, const EntryLookupInfo &lookup,
                                              const CatalogEntry &builtin, CatalogEntry &routine, idx_t depth) {
	switch (builtin.type) {
	case CatalogType::SCALAR_FUNCTION_ENTRY:
	case CatalogType::AGGREGATE_FUNCTION_ENTRY:
	case CatalogType::TABLE_FUNCTION_ENTRY:
		break;
	default:
		return false;
	}
	std::vector<LogicalType> types;
	ExpressionBinder probe(binder, context);
	probe.lambda_bindings = lambda_bindings;
	for (auto &argument : function.GetArguments()) {
		if (argument.GetExpression().IsNamedParameter()) {
			return false;
		}
		auto copy = argument.GetExpression().Copy();
		const auto correlated_columns = binder.correlated_columns;
		auto bound = probe.BindMacroArgumentType(copy, depth + 1);
		binder.correlated_columns = correlated_columns;
		if (bound.HasError()) {
			return false;
		}
		types.push_back(GetExpressionReturnType(*bound.expression));
	}
	optional_idx builtin_cost;
	if (builtin.type == CatalogType::SCALAR_FUNCTION_ENTRY) {
		CheapestOverload(context, builtin.Cast<ScalarFunctionCatalogEntry>().functions, types, builtin_cost);
	} else if (builtin.type == CatalogType::AGGREGATE_FUNCTION_ENTRY) {
		CheapestOverload(context, builtin.Cast<AggregateFunctionCatalogEntry>().functions, types, builtin_cost);
	} else {
		CheapestOverload(context, builtin.Cast<TableFunctionCatalogEntry>().functions, types, builtin_cost);
	}
	const auto routine_cost = MacroFunction::Cost(context, routine.Cast<MacroCatalogEntry>(), types);
	if (!routine_cost.IsValid() || (builtin_cost.IsValid() && builtin_cost.GetIndex() <= routine_cost.GetIndex())) {
		return false;
	}
	binder.EntryRetriever().Adopt(lookup, routine);
	return true;
}

//! Runs `fun` with the select-list set-returning rewrite disabled, so a nested
//! generate_series resolves to its scalar LIST-returning overload instead of being
//! expanded into rows. Ordinary expression nesting (`generate_series(1,3) + 1`,
//! `abs(generate_series(1,3))`) is unaffected -- PostgreSQL expands those.
template <class FUN>
static BindResult BindWithoutSetReturningExpansionImpl(ExpressionBinder &binder, FUN &&fun) {
	auto *select_binder = dynamic_cast<SelectBinder *>(&binder);
	if (!select_binder) {
		return fun();
	}
	select_binder->function_arg_level++;
	absl::Cleanup restore = [&] {
		select_binder->function_arg_level--;
	};
	return fun();
}

BindResult ExpressionBinder::BindExpression(FunctionExpression &function, idx_t depth,
                                            std::unique_ptr<ParsedExpression> &expr_ptr) {
	const bool whole_row = std::exchange(whole_row_call, false);
	auto found = BindFunction(function);
	std::reference_wrapper<CatalogEntry> func = *found.entry;
	if (found.shadowed &&
	    PrefersShadowedRoutine(function,
	                           EntryLookupInfo(CatalogType::SCALAR_FUNCTION_ENTRY, function.GetQualifiedName(),
	                                           QueryErrorContext(function.GetQueryLocation())),
	                           func.get(), *found.shadowed, depth)) {
		func = *found.shadowed;
	}

	// PG compat: in a SELECT list, if the scalar lookup won but a table
	// function with the same name exists, prefer the table function so it
	// expands to rows via the unnest rewrite below. Only when we're in a
	// SelectBinder (not FROM-clause args) and not inside an UNNEST argument
	// (unnest_level == 0), otherwise the rewrite creates nested UNNESTs.
	auto *select_binder = dynamic_cast<SelectBinder *>(this);
	// PG-compat: for the specific functions PG returns a set for, prefer the
	// TABLE_FUNCTION_ENTRY over the SCALAR_FUNCTION_ENTRY when called in a
	// SELECT list. Other scalar/table dual-name functions like `repeat` keep
	// their scalar semantics.
	if (func.get().type == CatalogType::SCALAR_FUNCTION_ENTRY && depth == 0 && select_binder &&
	    select_binder->unnest_level == 0 && select_binder->function_arg_level == 0 &&
	    IsSelectListSetReturningFunction(function.FunctionName())) {
		QueryErrorContext error_context(function.GetQueryLocation());
		EntryLookupInfo tbl_lookup(CatalogType::TABLE_FUNCTION_ENTRY, function.GetQualifiedName(), error_context);
		auto tbl_func = GetCatalogEntry(AclMode::NoRights, tbl_lookup, OnEntryNotFound::RETURN_NULL);
		if (tbl_func && tbl_func->type == CatalogType::TABLE_FUNCTION_ENTRY) {
			func = *tbl_func;
		}
	}

	switch (func.get().type) {
	case CatalogType::AGGREGATE_FUNCTION_ENTRY:
	case CatalogType::WINDOW_FUNCTION_ENTRY:
	case CatalogType::MACRO_ENTRY:
		break;
	default:
		if (function.Distinct() || function.Filter() || !function.OrderBy()->orders.empty()) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_WRONG_OBJECT_TYPE),
			                ERR_MSG("Function ", SQLQuotedIdentifier::ToString(function.FunctionName()), " is a ",
			                        CatalogTypeToString(func.get().type),
			                        ". \"DISTINCT\", \"FILTER\", and \"ORDER BY\" are only applicable to window and "
			                        "aggregate functions."));
		}
		break;
	}

	switch (func.get().type) {
	case CatalogType::SCALAR_FUNCTION_ENTRY: {
		auto &scalar = func.get().Cast<ScalarFunctionCatalogEntry>();
		if (TakesLambdaSource(context, function, scalar)) {
			std::vector<std::pair<Identifier, std::unique_ptr<Expression>>> arguments;
			ErrorData error;
			for (auto &arg : function.GetArgumentsMutable()) {
				auto child = IsLambdaArgument(arg) ? BindLambdaSource(arg.GetExpressionMutable(), depth, error)
				                                   : BindChild(arg.GetExpressionMutable(), depth, error);
				if (!child) {
					return BindResult(std::move(error));
				}
				if (!arg.GetName().empty()) {
					child->SetAlias(arg.GetName());
				}
				arguments.emplace_back(arg.GetName(), std::move(child));
			}
			FunctionBinder function_binder(binder);
			const irs::ErrorPositionScope position {function.GetQueryLocation().offset,
			                                        function.GetQueryLocation().length};
			auto result =
			    function_binder.BindScalarFunction(scalar, std::move(arguments), error, function.IsOperator(), &binder);
			if (!result) {
				error.AddQueryLocation(function);
				error.Throw();
			}
			return BindResult(std::move(result));
		}
		auto child = function.IsLambdaFunction();
		if (child) {
			auto syntax_type = child->Cast<LambdaExpression>().GetLambdaSyntaxType();
			// A lambda function consumes its argument as a LIST, so a set-returning
			// function there has to stay scalar -- list_apply(generate_series(1, n), ...)
			auto result = BindWithoutSetReturningExpansionImpl(
			    *this, [&]() { return TryBindLambdaOrJson(function, depth, func, syntax_type); });
			return result;
		}
		return BindFunction(function, func.get().Cast<ScalarFunctionCatalogEntry>(), depth);
	}
	case CatalogType::MACRO_ENTRY:
		// macro function
		return BindMacro(function, func.get().Cast<ScalarMacroCatalogEntry>(), depth, expr_ptr);
	case CatalogType::AGGREGATE_FUNCTION_ENTRY: {
		// an aggregate belongs to the innermost query level in which one of its arguments resolves a
		// column of that level, so that the level collecting it is the one the arguments refer to
		if (!binder.GetEnclosingScopes().empty()) {
			auto owner = ResolveAggregateOwner(function, 0);
			if (owner.IsValid() && owner.GetIndex() != 0) {
				return BindAggregateInEnclosingScope(function, owner.GetIndex(), depth, expr_ptr);
			}
		}
		// PostgreSQL forbids a set-returning function in an aggregate argument, so generate_series stays the
		// scalar LIST overload there
		return BindWithoutSetReturningExpansionImpl(
		    *this, [&]() { return BindAggregate(function, func.get().Cast<AggregateFunctionCatalogEntry>(), depth); });
	}
	case CatalogType::WINDOW_FUNCTION_ENTRY:
		// window function
		return BindWindow(function, func.get().Cast<WindowFunctionCatalogEntry>(), depth);
	case CatalogType::TABLE_FUNCTION_ENTRY:
	case CatalogType::TABLE_MACRO_ENTRY: {
		// PG compat: table functions in SELECT -> unnest their results as rows.
		// Routes through SelectBinder::BindUnnest, sharing BoundUnnestNode with other SRFs.
		const bool record = func.get().type == CatalogType::TABLE_MACRO_ENTRY || whole_row;
		auto unnest_func = std::make_unique<FunctionExpression>("unnest", std::vector<std::unique_ptr<ParsedExpression>> {});
		unnest_func->GetArgumentsMutable().push_back(WrapTableFuncAsList(function.Copy(), record));
		if (record) {
			unnest_func->GetArgumentsMutable().emplace_back(Identifier("set_returning"),
			                                                ConstantExpression::Boolean(true));
		}
		unnest_func->SetAlias(function.GetAlias().empty() ? function.FunctionName() : function.GetAlias());
		unnest_func->SetQueryLocation(function.GetQueryLocation());
		expr_ptr = std::move(unnest_func);
		return BindExpression(expr_ptr, depth, false);
	}
	default:
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("Unsupported catalog type when binding function"));
	}
}

BindResult ExpressionBinder::BindAggregateInEnclosingScope(FunctionExpression &aggregate, idx_t owner, idx_t depth,
                                                           std::unique_ptr<ParsedExpression> &expr_ptr) {
	// Bind a copy at each candidate scope. Binding rewrites the nodes it manages to bind - a column
	// reference becomes the qualified form of the scope that owns it - so a failed attempt must not be
	// handed to the next scope out. Moving the original aside also keeps `aggregate` valid throughout,
	// since it aliases the node `expr_ptr` held on entry.
	auto original = std::move(expr_ptr);
	ErrorData bind_error;
	for (optional_idx scope = owner; scope.IsValid(); scope = ResolveAggregateOwner(aggregate, scope.GetIndex() + 1)) {
		expr_ptr = original->Copy();
		auto result = DispatchToScope(scope.GetIndex(), expr_ptr, depth);
		if (!result.HasError()) {
			return result;
		}
		if (!bind_error.HasError()) {
			// report the innermost owner's error: that is the level the arguments actually name
			bind_error = std::move(result.error);
		}
	}
	expr_ptr = std::move(original);
	return BindResult(std::move(bind_error));
}

BindResult ExpressionBinder::BindFunction(FunctionExpression &function, ScalarFunctionCatalogEntry &func, idx_t depth) {
	// bind the children of the function expression
	ErrorData error;

	// bind each child
	std::vector<std::unique_ptr<Expression>> bound_children;
	for (idx_t i = 0; i < function.GetArguments().size(); i++) {
		bound_children.push_back(BindChild(function.GetArgumentsMutable()[i].GetExpressionMutable(), depth, error));
	}

	if (error.HasError()) {
		return BindResult(std::move(error));
	}
	if (binder.GetBindingMode() == BindingMode::EXTRACT_NAMES ||
	    binder.GetBindingMode() == BindingMode::EXTRACT_QUALIFIED_NAMES) {
		return BindResult(std::make_unique<BoundConstantExpression>(Value(LogicalType::SQLNULL)));
	}

	// all children bound successfully - collect them (with their explicit names, if any) into the full argument list.
	// The positional/named split (and, for capturing functions, the alias capture) is resolved later per candidate
	// overload.
	std::vector<std::pair<Identifier, std::unique_ptr<Expression>>> arguments;
	arguments.reserve(function.GetArguments().size());
	for (idx_t i = 0; i < function.GetArgumentsMutable().size(); i++) {
		auto &arg = function.GetArgumentsMutable()[i];
		auto bound_arg = std::move(bound_children[i]);

		// Only override the alias when the argument actually carries a name, otherwise we would clobber the
		// display alias the binding assigned (e.g. clearing a column reference's name to its raw binding).
		if (!arg.GetName().empty()) {
			bound_arg->SetAlias(arg.GetName());
		}
		arguments.emplace_back(arg.GetName(), std::move(bound_arg));
	}

	FunctionBinder function_binder(binder);
	const irs::ErrorPositionScope position {function.GetQueryLocation().offset, function.GetQueryLocation().length};
	auto result = function_binder.BindScalarFunction(func, std::move(arguments), error, function.IsOperator(), &binder);
	if (!result) {
		error.AddQueryLocation(function);
		error.Throw();
	}
	if (result->GetExpressionClass() == ExpressionClass::BOUND_FUNCTION) {
		auto &bound_function = result->Cast<BoundFunctionExpression>();
		if (bound_function.Function().GetStability() == FunctionStability::CONSISTENT_WITHIN_QUERY) {
			binder.SetAlwaysRequireRebind();
		}
	}
	return BindResult(std::move(result));
}

BindResult ExpressionBinder::BindLambdaFunction(FunctionExpression &function, ScalarFunctionCatalogEntry &func,
                                                idx_t depth) {
	// get the callback function for the lambda parameter types
	auto &scalar_function = *func.functions.functions.front();
	auto bind_lambda_function = scalar_function.GetBindLambdaCallback();
	if (!bind_lambda_function) {
		return BindResult(ERROR_DATA(ERR_CODE(ERRCODE_UNDEFINED_FUNCTION),
		                             ERR_MSG("This scalar function does not support lambdas!"),
		                             CURSOR_POS(function.GetQueryLocation())));
	}

	auto &args = function.GetArgumentsMutable();

	// list lambda functions use the existing (list, lambda) shape; invoke is the only lambda
	// function that accepts the lambda expression as the first argument.
	const idx_t lambda_expr_idx = func.name == "invoke" ? 0 : 1;
	if (args.size() <= lambda_expr_idx ||
	    args[lambda_expr_idx].GetExpression().GetExpressionClass() != ExpressionClass::LAMBDA) {
		return BindResult(ERROR_DATA(ERR_CODE(ERRCODE_UNDEFINED_FUNCTION),
		                             ERR_MSG("This scalar function requires a lambda expression!"),
		                             CURSOR_POS(function.GetQueryLocation())));
	}

	std::vector<LogicalType> function_child_types;
	std::vector<std::unique_ptr<Expression>> bound_children(function.GetArguments().size());
	ErrorData error;

	for (idx_t i = 0; i < function.GetArguments().size(); i++) {
		if (i == lambda_expr_idx) {
			function_child_types.push_back(LogicalType::LAMBDA);
			continue;
		}

		if (args[i].GetExpression().GetExpressionClass() == ExpressionClass::LAMBDA) {
			return BindResult(ERROR_DATA(ERR_CODE(ERRCODE_UNDEFINED_FUNCTION),
			                             ERR_MSG("No function matches the given name and argument types: '",
			                                     function.ToString(), "'. You might need to add explicit type casts."),
			                             CURSOR_POS(function.GetQueryLocation())));
		}

		bound_children[i] = BindChild(function.GetArgumentsMutable()[i].GetExpressionMutable(), depth, error);
		if (error.HasError()) {
			return BindResult(std::move(error));
		}

		function_child_types.push_back(bound_children[i]->GetReturnType());
	}

	if (lambda_expr_idx == 1) {
		// get the logical type of the children of the list
		auto &list_child = *bound_children[0];
		if (list_child.GetReturnType().id() != LogicalTypeId::LIST &&
		    list_child.GetReturnType().id() != LogicalTypeId::ARRAY &&
		    list_child.GetReturnType().id() != LogicalTypeId::SQLNULL &&
		    list_child.GetReturnType().id() != LogicalTypeId::UNKNOWN) {
			return BindResult(ERROR_DATA(ERR_CODE(ERRCODE_UNDEFINED_FUNCTION),
			                             ERR_MSG("Invalid LIST argument during lambda function binding!"),
			                             CURSOR_POS(list_child.GetQueryLocation())));
		}
	}

	auto &lambda_expr = args[lambda_expr_idx].GetExpressionMutable()->Cast<LambdaExpression>();
	return BindLambdaFunction(function, func, lambda_expr, lambda_expr_idx, std::move(bound_children),
	                          std::move(function_child_types), depth);
}

BindResult ExpressionBinder::BindLambdaFunction(const FunctionExpression &function, ScalarFunctionCatalogEntry &func,
                                                LambdaExpression &lambda_expr, idx_t lambda_expr_idx,
                                                std::vector<std::unique_ptr<Expression>> bound_children,
                                                std::vector<LogicalType> function_child_types, idx_t depth) {
	auto bind_lambda_function = func.functions.functions.front()->GetBindLambdaCallback();
	ErrorData error;

	std::unique_ptr<ParsedExpression> lambda_expr_copy;
	const bool is_list_reduce = func.name == "list_reduce";
	if (is_list_reduce) {
		// We have to make this copy before binding in case we have to double-bind
		lambda_expr_copy = lambda_expr.Copy();
	}

	BindResult bind_lambda_result =
	    BindExpression(lambda_expr, depth, function_child_types, &bind_lambda_function, nullptr);
	bind_lambda_function_t override_bind_lambda_storage = nullptr;
	optional_ptr<bind_lambda_function_t> capture_bind_lambda = &bind_lambda_function;
	std::unique_ptr<BindLambdaContext> override_bind_lambda_context;
	auto capture_child_types = function_child_types;

	if (bind_lambda_result.HasError()) {
		return BindResult(bind_lambda_result.error);
	}
	auto bind_lambda_expression = [&](LambdaExpression &expr, idx_t lambda_depth, const std::vector<LogicalType> &types,
	                                  optional_ptr<bind_lambda_function_t> bind_lambda_fn,
	                                  optional_ptr<BindLambdaContext> bind_lambda_context) {
		return BindExpression(expr, lambda_depth, types, bind_lambda_fn, bind_lambda_context);
	};

	if (is_list_reduce) {
		// list_reduce requires binding the lambda function a second time as there is a cyclical dependency between its
		// acc parameter type and its return type. This is resolved by initially binding it with acc = initial, and then
		// rebinding it with acc = return type
		auto rebind_result =
		    MaybeRebindListReduceLambda(context, depth, function_child_types, bind_lambda_function, bind_lambda_result,
		                                bind_lambda_expression, nullptr, lambda_expr_copy);
		if (rebind_result.did_rebind) {
			capture_child_types = std::move(rebind_result.capture_child_types);
			override_bind_lambda_context = std::move(rebind_result.override_bind_lambda_context);
			if (rebind_result.override_bind_lambda) {
				override_bind_lambda_storage = rebind_result.override_bind_lambda;
				capture_bind_lambda = &override_bind_lambda_storage;
			} else {
				capture_bind_lambda = &bind_lambda_function;
			}
		}
	}

	// successfully bound: keep the bound lambda alongside the other bound children
	auto alias = lambda_expr.GetAlias();
	bind_lambda_result.expression->SetAlias(alias);

	bound_children[lambda_expr_idx] = std::move(bind_lambda_result.expression);

	if (binder.GetBindingMode() == BindingMode::EXTRACT_NAMES) {
		return BindResult(std::make_unique<BoundConstantExpression>(Value(LogicalType::SQLNULL)));
	}

	// all children bound successfully
	// extract the children and types
	auto children = std::move(bound_children);

	// capture the (lambda) columns
	auto &bound_lambda_expr = children[lambda_expr_idx]->Cast<BoundLambdaExpression>();
	auto captured_body = CaptureLambdaColumns(bound_lambda_expr, bound_lambda_expr.LambdaExprMutable(),
	                                          capture_bind_lambda, override_bind_lambda_context, capture_child_types);
	if (captured_body) {
		bound_lambda_expr.SetLambdaExpr(std::move(captured_body));
	}
	std::vector<bool> used_parameters;
	if (lambda_bindings) {
		const auto parameter_count = bound_lambda_expr.ParameterCount();
		idx_t enclosing_count = 0;
		for (auto &binding : *lambda_bindings) {
			enclosing_count += binding.GetColumnCount();
		}
		used_parameters.resize(enclosing_count, false);
		auto &body = bound_lambda_expr.LambdaExprMutable();
		const auto visit_references = [&](auto &&callback) {
			if (body.GetExpressionClass() == ExpressionClass::BOUND_REF) {
				callback(body.Cast<BoundReferenceExpression>());
				return;
			}
			ExpressionIterator::EnumerateChildren(body, [&](std::unique_ptr<Expression> &child) {
				ExpressionIterator::VisitExpressionMutable<BoundReferenceExpression>(
				    child, [&](BoundReferenceExpression &reference, std::unique_ptr<Expression> &) { callback(reference); });
			});
		};
		visit_references([&](BoundReferenceExpression &reference) {
			const auto index = reference.Index();
			if (index >= parameter_count && index < parameter_count + enclosing_count) {
				used_parameters[index - parameter_count] = true;
			}
		});
		std::vector<idx_t> kept_index(enclosing_count);
		idx_t kept = 0;
		for (idx_t i = 0; i < enclosing_count; i++) {
			kept_index[i] = kept;
			kept += used_parameters[i];
		}
		if (kept != enclosing_count) {
			visit_references([&](BoundReferenceExpression &reference) {
				auto &index = reference.IndexMutable();
				if (index < parameter_count) {
					return;
				}
				index = index < parameter_count + enclosing_count
				            ? parameter_count + kept_index[index - parameter_count]
				            : index - (enclosing_count - kept);
			});
		}
	}

	FunctionBinder function_binder(binder);
	const irs::ErrorPositionScope position {function.GetQueryLocation().offset, function.GetQueryLocation().length};
	std::unique_ptr<Expression> result =
	    function_binder.BindScalarFunction(func, std::move(children), error, function.IsOperator(), &binder);
	if (!result) {
		error.AddQueryLocation(function);
		error.Throw();
	}

	auto &bound_function_expr = result->Cast<BoundFunctionExpression>();

	// the lambda expression stays in the children, so that the argument positions do not shift.
	// it has no runtime value - the expression executor fills its slot with a constant placeholder
	auto &bound_lambda = bound_function_expr.GetChildrenMutable()[lambda_expr_idx]->Cast<BoundLambdaExpression>();

	// push back (in reverse order) any nested lambda parameters so that we can later use them in the lambda
	// expression (rhs). This happens after we bound the lambda expression of this depth. So it is relevant for
	// correctly binding lambdas one level 'out'. Therefore, the current parameter count does not matter here.
	if (lambda_bindings) {
		idx_t offset = 0;

		for (idx_t i = lambda_bindings->size(); i > 0; i--) {
			auto &binding = (*lambda_bindings)[i - 1];
			auto &column_names = binding.GetColumnNames();
			auto &column_types = binding.GetColumnTypes();
			D_ASSERT(column_names.size() == column_types.size());

			for (idx_t column_idx = column_names.size(); column_idx > 0; column_idx--) {
				if (used_parameters[offset]) {
					bound_function_expr.GetChildrenMutable().push_back(std::make_unique<BoundReferenceExpression>(
					    column_names[column_idx - 1], column_types[column_idx - 1], offset));
				}
				offset++;
			}
		}
	}

	// push back the captures into the children vector
	for (auto &capture : bound_lambda.CapturesMutable()) {
		bound_function_expr.GetChildrenMutable().push_back(std::move(capture));
	}
	// the lambda stays in the children, so it must not hold on to the moved-from capture slots
	bound_lambda.CapturesMutable().clear();

	return BindResult(std::move(result));
}

BindResult ExpressionBinder::BindAggregate(FunctionExpression &expr, AggregateFunctionCatalogEntry &function,
                                           idx_t depth) {
	return BindUnsupportedExpression(expr, depth, ERRCODE_GROUPING_ERROR, UnsupportedAggregateMessage());
}

BindResult ExpressionBinder::BindWindow(FunctionExpression &expr, WindowFunctionCatalogEntry &function, idx_t depth) {
	return BindUnsupportedExpression(
	    expr, depth, ERRCODE_WRONG_OBJECT_TYPE,
	    absl::StrCat("window function ", function.name.GetIdentifierName(), " requires an OVER clause"));
}

BindResult ExpressionBinder::BindUnnest(FunctionExpression &expr, idx_t depth, bool root_expression) {
	return BindUnsupportedExpression(expr, depth, ERRCODE_FEATURE_NOT_SUPPORTED, UnsupportedUnnestMessage());
}

BindResult ExpressionBinder::BindStar(StarExpression &expr, idx_t depth, bool root_expression) {
	return BindResult(ERROR_DATA(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
	                             ERR_MSG("STAR expression is not supported here"),
	                             CURSOR_POS(expr.GetQueryLocation())));
}

void ExpressionBinder::ThrowIfUnnestInLambda(const ColumnBinding &column_binding) {
}

std::string ExpressionBinder::UnsupportedAggregateMessage() {
	return "Aggregate functions are not supported here";
}

std::string ExpressionBinder::UnsupportedWindowMessage() {
	return "Window functions are not supported here";
}

std::string ExpressionBinder::UnsupportedUnnestMessage() {
	return "UNNEST not supported here";
}

optional_ptr<CatalogEntry> ExpressionBinder::GetCatalogEntry(AclMode use, const EntryLookupInfo &lookup_info,
                                                             OnEntryNotFound on_entry_not_found) {
	return binder.GetCatalogEntry(use, lookup_info, on_entry_not_found);
}

optional_ptr<CatalogEntry> ExpressionBinder::ProbeCatalogEntry(const EntryLookupInfo &lookup_info) {
	return Catalog::Find(binder.EntryRetriever(), lookup_info, OnEntryNotFound::RETURN_NULL).entry;
}

} // namespace duckdb
