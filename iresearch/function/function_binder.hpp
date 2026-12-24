//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/function/function_binder.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/function/function.hpp"
#include "iresearch/function/scalar_function.hpp"
#include "iresearch/function/aggregate_function.hpp"
#include "iresearch/function/window_function.hpp"
#include "iresearch/function/function_set.hpp"
#include "iresearch/common/error_data.hpp"
#include "iresearch/common/enums/order_type.hpp"
#include "iresearch/planner/bound_statement.hpp"

#include <span>

namespace duckdb {
class AggregateFunctionCatalogEntry;

class WindowFunctionCatalogEntry;

//! One ORDER BY key of an exported ordered aggregate state: the buffered struct column it sorts on and the modifiers.
struct SortedAggregateStateOrder {
	idx_t column;
	OrderType order_type;
	OrderByNullType null_order;
};

//! Overload selection: picks the cheapest matching overload out of a function set, given the argument types of a
//! call. Free-standing so that callers without a ClientContext - which only limits the set of implicit casts
//! considered, can select overloads too.
struct FunctionOverloads {
	//! Cost of an implicit cast from source to target as overload selection prices it, -1 if there is none
	DUCKDB_API static int64_t ImplicitCastCost(optional_ptr<ClientContext> context, const LogicalType &source,
	                                           const LogicalType &target);

	//! Cost of calling this overload with the given arguments, or an invalid index if it does not match
	DUCKDB_API static optional_idx Cost(optional_ptr<ClientContext> context, const SimpleFunction &func,
	                                    const std::vector<LogicalType> &arguments,
	                                    const std::vector<std::pair<Identifier, LogicalType>> &named_arguments);

	//! All overloads that match at the lowest cost. Empty (and error set) if none match.
	template <class T>
	static std::vector<idx_t> Candidates(optional_ptr<ClientContext> context, const Identifier &name,
	                                const FunctionSet<T> &functions, const std::vector<LogicalType> &arguments,
	                                const std::vector<std::pair<Identifier, LogicalType>> &named_arguments, ErrorData &error);

	//! The single best overload. Invalid (and error set) if there is no match or the choice is ambiguous.
	template <class T>
	static optional_idx Select(optional_ptr<ClientContext> context, const Identifier &name,
	                           const FunctionSet<T> &functions, const std::vector<LogicalType> &arguments,
	                           const std::vector<std::pair<Identifier, LogicalType>> &named_arguments, ErrorData &error,
	                           bool infer_parameters = false);
};

//! The FunctionBinder class is responsible for binding functions
class FunctionBinder {
public:
	DUCKDB_API explicit FunctionBinder(Binder &binder);
	DUCKDB_API explicit FunctionBinder(ClientContext &context);

	optional_ptr<Binder> binder;
	ClientContext &context;

public:
	//! Bind a scalar function from the set of functions and input arguments. Returns the index of the chosen function,
	//! returns optional_idx() and sets error if none could be found
	DUCKDB_API optional_idx BindFunction(const Identifier &name, const ScalarFunctionSet &functions,
	                                     const std::vector<LogicalType> &regular_args,
	                                     const std::vector<std::pair<Identifier, LogicalType>> &keyword_args, ErrorData &error);
	DUCKDB_API optional_idx BindFunction(const Identifier &name, const ScalarFunctionSet &functions,
	                                     const std::vector<LogicalType> &regular_args, ErrorData &error) {
		return BindFunction(name, functions, regular_args, {}, error);
	}

	//! Bind an aggregate function from the set of functions and input arguments. Returns the index of the chosen
	//! function, returns optional_idx() and sets error if none could be found
	DUCKDB_API optional_idx BindFunction(const Identifier &name, const AggregateFunctionSet &functions,
	                                     const std::vector<LogicalType> &regular_args,
	                                     const std::vector<std::pair<Identifier, LogicalType>> &keyword_args, ErrorData &error);
	DUCKDB_API optional_idx BindFunction(const Identifier &name, const AggregateFunctionSet &functions,
	                                     const std::vector<LogicalType> &regular_args, ErrorData &error) {
		return BindFunction(name, functions, regular_args, {}, error);
	}

	//! Bind an aggregate function from the set of functions and input arguments. Returns the index of the chosen
	//! function, returns optional_idx() and sets error if none could be found
	DUCKDB_API optional_idx BindFunction(const Identifier &name, const WindowFunctionSet &functions,
	                                     const std::vector<LogicalType> &regular_args,
	                                     const std::vector<std::pair<Identifier, LogicalType>> &keyword_args, ErrorData &error);

	DUCKDB_API optional_idx BindFunction(const Identifier &name, const WindowFunctionSet &functions,
	                                     const std::vector<LogicalType> &regular_args, ErrorData &error) {
		return BindFunction(name, functions, regular_args, {}, error);
	}

	//! Bind a table function from the set of functions and input arguments. Returns the index of the chosen
	//! function, returns optional_idx() and sets error if none could be found
	DUCKDB_API optional_idx BindFunction(const Identifier &name, const TableFunctionSet &functions,
	                                     const std::vector<LogicalType> &regular_args,
	                                     const std::vector<std::pair<Identifier, LogicalType>> &keyword_args, ErrorData &error);
	DUCKDB_API optional_idx BindFunction(const Identifier &name, const TableFunctionSet &functions,
	                                     const std::vector<LogicalType> &regular_args, ErrorData &error) {
		return BindFunction(name, functions, regular_args, {}, error);
	}

	DUCKDB_API optional_idx BindFunction(const Identifier &name, const TableFunctionSet &functions,
	                                     const std::vector<std::unique_ptr<Expression>> &regular_args,
	                                     const std::vector<std::pair<Identifier, std::unique_ptr<Expression>>> &keyword_args,
	                                     ErrorData &error);

	//! Bind a table function: select the overload, check the named arguments against its signature, and cast both
	//! the positional and the named arguments to the types it declares
	DUCKDB_API optional_idx BindFunction(const Identifier &name, const TableFunctionSet &functions,
	                                     std::vector<std::unique_ptr<Expression>> &positional_arguments,
	                                     std::vector<std::pair<Identifier, std::unique_ptr<Expression>>> &named_arguments,
	                                     std::vector<Value> &parameters, named_argument_map_t &named_parameters,
	                                     ErrorData &error);

	//! Casts a constant to the type of the parameter it fills, as an argument of any function is cast - a parameter
	//! whose type is not concrete, such as ANY, takes it as it is
	DUCKDB_API static Value CastToParameterType(ClientContext &context, Value value, const LogicalType &parameter_type);

	//! Bind a table in-out function. Its arguments are the columns of an input table, so there is nothing to place
	//! or fold - only the overload is chosen
	DUCKDB_API optional_idx BindTableInOutFunction(const Identifier &name, const TableFunctionSet &functions,
	                                               const BoundStatement &input, ErrorData &error);

	//! Bind a pragma function from the set of functions and input arguments
	DUCKDB_API optional_idx BindFunction(const Identifier &name, const PragmaFunctionSet &functions,
	                                     std::vector<std::unique_ptr<Expression>> &positional_arguments,
	                                     std::vector<std::pair<Identifier, std::unique_ptr<Expression>>> &named_arguments,
	                                     std::vector<Value> &parameters, named_argument_map_t &named_parameters,
	                                     ErrorData &error);

	DUCKDB_API std::unique_ptr<Expression> BindScalarFunction(const Identifier &schema, const Identifier &name,
	                                                     std::vector<std::unique_ptr<Expression>> children, ErrorData &error,
	                                                     bool is_operator = false,
	                                                     optional_ptr<Binder> binder = nullptr);

	//! Throws the binding error instead of returning nullptr
	DUCKDB_API std::unique_ptr<Expression> BindScalarFunction(const Identifier &schema, const Identifier &name,
	                                                     std::vector<std::unique_ptr<Expression>> children,
	                                                     bool is_operator = false,
	                                                     optional_ptr<Binder> binder = nullptr);

	DUCKDB_API std::unique_ptr<Expression> BindScalarFunction(const ScalarFunctionCatalogEntry &function,
	                                                     std::vector<std::unique_ptr<Expression>> children, ErrorData &error,
	                                                     bool is_operator = false,
	                                                     optional_ptr<Binder> binder = nullptr);

	DUCKDB_API std::unique_ptr<Expression> BindScalarFunction(std::shared_ptr<const ScalarFunction> function,
	                                                     std::vector<std::unique_ptr<Expression>> children,
	                                                     bool is_operator = false,
	                                                     optional_ptr<Binder> binder = nullptr);

	//! Bind a function that does not come from a function set - the function is copied into a definition of its own
	DUCKDB_API std::unique_ptr<Expression> BindScalarFunction(const ScalarFunction &function,
	                                                     std::vector<std::unique_ptr<Expression>> children,
	                                                     bool is_operator = false,
	                                                     optional_ptr<Binder> binder = nullptr);

	//! Bind a scalar function from a catalog entry given the full list of (maybe-named) bound arguments. The
	//! positional/named split is resolved per candidate overload (overloads flagged to capture argument aliases
	//! treat every argument as positional and keep its alias).
	DUCKDB_API std::unique_ptr<Expression> BindScalarFunction(const ScalarFunctionCatalogEntry &function,
	                                                     std::vector<std::pair<Identifier, std::unique_ptr<Expression>>> arguments,
	                                                     ErrorData &error, bool is_operator = false,
	                                                     optional_ptr<Binder> binder = nullptr);

	DUCKDB_API std::unique_ptr<Expression> BindScalarFunction(std::shared_ptr<const ScalarFunction> function,
	                                                     std::vector<std::unique_ptr<Expression>> children,
	                                                     std::vector<std::pair<Identifier, std::unique_ptr<Expression>>> keyword_args,
	                                                     bool is_operator = false,
	                                                     optional_ptr<Binder> binder = nullptr);

	DUCKDB_API std::unique_ptr<BoundAggregateExpression>
	BindAggregateFunction(std::shared_ptr<const AggregateFunction> function, std::vector<std::unique_ptr<Expression>> children,
	                      std::unique_ptr<Expression> filter = nullptr,
	                      AggregateType aggr_type = AggregateType::NON_DISTINCT);

	//! Bind a function that does not come from a function set - the function is copied into a definition of its own
	DUCKDB_API std::unique_ptr<BoundAggregateExpression>
	BindAggregateFunction(const AggregateFunction &function, std::vector<std::unique_ptr<Expression>> children,
	                      std::unique_ptr<Expression> filter = nullptr,
	                      AggregateType aggr_type = AggregateType::NON_DISTINCT);

	DUCKDB_API std::unique_ptr<BoundAggregateExpression>
	BindAggregateFunction(std::shared_ptr<const AggregateFunction> function, std::vector<std::unique_ptr<Expression>> children,
	                      std::vector<std::pair<Identifier, std::unique_ptr<Expression>>> keyword_args, std::unique_ptr<Expression> filter,
	                      AggregateType aggr_type);

	DUCKDB_API std::unique_ptr<BoundAggregateExpression>
	BindAggregateFunction(const AggregateFunctionCatalogEntry &function,
	                      std::vector<std::pair<Identifier, std::unique_ptr<Expression>>> arguments, ErrorData &error,
	                      std::unique_ptr<Expression> filter = nullptr,
	                      AggregateType aggr_type = AggregateType::NON_DISTINCT);

	DUCKDB_API static void BindSortedAggregate(ClientContext &context, BoundAggregateExpression &expr,
	                                           const std::vector<std::unique_ptr<Expression>> &groups,
	                                           optional_ptr<std::vector<GroupingSet>> grouping_sets);
	DUCKDB_API static void BindSortedAggregate(ClientContext &context, BoundWindowExpression &expr);

	//! Computes the exported buffer layout of an ordered aggregate: the struct of buffered columns (arguments first,
	//! then any appended sort keys), the per-key column + modifiers, and the number of leading argument columns.
	//! Mirrors the matching done by the sorted aggregate bind data so the export type matches the runtime buffer.
	DUCKDB_API static void GetSortedAggregateStateLayout(const BoundAggregateExpression &expr,
	                                                     LogicalType &buffer_struct,
	                                                     std::vector<SortedAggregateStateOrder> &orders,
	                                                     idx_t &argument_count);
	//! Reconstructs a sorted aggregate wrapper from an exported buffer state so finalize/combine operate on the buffer:
	//! finalize sorts by the keys and runs the (already re-bound) inner aggregate, combine concatenates buffers.
	//! Returns the wrapper function and its bind data.
	DUCKDB_API static std::pair<AggregateFunction, std::unique_ptr<FunctionData>>
	BindSortedAggregateState(ClientContext &context, const BoundAggregateFunction &inner_function,
	                         std::unique_ptr<FunctionData> inner_bind_info, const LogicalType &buffer_struct,
	                         const std::vector<SortedAggregateStateOrder> &orders, idx_t argument_count);

	DUCKDB_API std::unique_ptr<BoundWindowExpression>
	BindWindowFunction(std::shared_ptr<const WindowFunction> function, std::vector<std::unique_ptr<Expression>> children,
	                   std::vector<std::pair<Identifier, std::unique_ptr<Expression>>> keyword_args, std::vector<LogicalType> &order_types,
	                   std::vector<LogicalType> &arg_order_types);

	DUCKDB_API std::unique_ptr<BoundWindowExpression> BindWindowFunction(const WindowFunction &function,
	                                                                std::vector<std::unique_ptr<Expression>> children,
	                                                                std::vector<LogicalType> &order_types,
	                                                                std::vector<LogicalType> &arg_order_types);

	DUCKDB_API std::unique_ptr<BoundWindowExpression>
	BindWindowFunction(const WindowFunctionCatalogEntry &function,
	                   std::vector<std::pair<Identifier, std::unique_ptr<Expression>>> arguments, ErrorData &error,
	                   std::vector<LogicalType> &order_types, std::vector<LogicalType> &arg_order_types);

	DUCKDB_API std::unique_ptr<Expression> BindScalarWindowFunction(BoundWindowExpression &wexpr,
	                                                           const std::vector<LogicalType> &input_types);

	//! Turn a function into a BoundScalarFunction bound to the given arguments. The function is kept as the
	//! definition of the resulting bound function - see BoundScalarFunction::GetDefinition().
	std::pair<BoundScalarFunction, std::unique_ptr<FunctionData>>
	ResolveFunction(std::shared_ptr<const ScalarFunction> function, std::vector<std::unique_ptr<Expression>> &children,
	                std::vector<std::pair<Identifier, std::unique_ptr<Expression>>> &keyword_args);

	std::pair<BoundScalarFunction, std::unique_ptr<FunctionData>> ResolveFunction(std::shared_ptr<const ScalarFunction> function,
	                                                                    std::vector<std::unique_ptr<Expression>> &children) {
		std::vector<std::pair<Identifier, std::unique_ptr<Expression>>> empty_keyword_args;
		return ResolveFunction(std::move(function), children, empty_keyword_args);
	}

	//! Resolve a function that does not come from a function set - it is copied into a definition of its own
	std::pair<BoundScalarFunction, std::unique_ptr<FunctionData>>
	ResolveFunction(const ScalarFunction &function, std::vector<std::unique_ptr<Expression>> &children,
	                std::vector<std::pair<Identifier, std::unique_ptr<Expression>>> &keyword_args) {
		return ResolveFunction(std::make_shared<ScalarFunction>(function), children, keyword_args);
	}

	std::pair<BoundScalarFunction, std::unique_ptr<FunctionData>> ResolveFunction(const ScalarFunction &function,
	                                                                    std::vector<std::unique_ptr<Expression>> &children) {
		return ResolveFunction(std::make_shared<ScalarFunction>(function), children);
	}

	std::pair<BoundAggregateFunction, std::unique_ptr<FunctionData>>
	ResolveFunction(std::shared_ptr<const AggregateFunction> function, std::vector<std::unique_ptr<Expression>> &children,
	                std::vector<std::pair<Identifier, std::unique_ptr<Expression>>> &keyword_args);

	std::pair<BoundAggregateFunction, std::unique_ptr<FunctionData>> ResolveFunction(std::shared_ptr<const AggregateFunction> function,
	                                                                       std::vector<std::unique_ptr<Expression>> &children) {
		std::vector<std::pair<Identifier, std::unique_ptr<Expression>>> empty_keyword_args;
		return ResolveFunction(std::move(function), children, empty_keyword_args);
	}

	std::pair<BoundAggregateFunction, std::unique_ptr<FunctionData>>
	ResolveFunction(const AggregateFunction &function, std::vector<std::unique_ptr<Expression>> &children,
	                std::vector<std::pair<Identifier, std::unique_ptr<Expression>>> &keyword_args) {
		return ResolveFunction(std::make_shared<AggregateFunction>(function), children, keyword_args);
	}

	std::pair<BoundAggregateFunction, std::unique_ptr<FunctionData>> ResolveFunction(const AggregateFunction &function,
	                                                                       std::vector<std::unique_ptr<Expression>> &children) {
		return ResolveFunction(std::make_shared<AggregateFunction>(function), children);
	}

	std::pair<BoundWindowFunction, std::unique_ptr<FunctionData>>
	ResolveFunction(std::shared_ptr<const WindowFunction> function, std::vector<std::unique_ptr<Expression>> &children,
	                std::vector<std::pair<Identifier, std::unique_ptr<Expression>>> &keyword_args,
	                optional_ptr<std::vector<LogicalType>> order_types = nullptr,
	                optional_ptr<std::vector<LogicalType>> arg_order_types = nullptr);

	std::pair<BoundWindowFunction, std::unique_ptr<FunctionData>> ResolveFunction(std::shared_ptr<const WindowFunction> function,
	                                                                    std::vector<std::unique_ptr<Expression>> &children) {
		std::vector<std::pair<Identifier, std::unique_ptr<Expression>>> empty_keyword_args;
		return ResolveFunction(std::move(function), children, empty_keyword_args);
	}

	std::pair<BoundWindowFunction, std::unique_ptr<FunctionData>>
	ResolveFunction(const WindowFunction &function, std::vector<std::unique_ptr<Expression>> &children,
	                std::vector<std::pair<Identifier, std::unique_ptr<Expression>>> &keyword_args,
	                optional_ptr<std::vector<LogicalType>> order_types = nullptr,
	                optional_ptr<std::vector<LogicalType>> arg_order_types = nullptr) {
		return ResolveFunction(std::make_shared<WindowFunction>(function), children, keyword_args, order_types,
		                       arg_order_types);
	}

	std::pair<BoundWindowFunction, std::unique_ptr<FunctionData>> ResolveFunction(const WindowFunction &function,
	                                                                    std::vector<std::unique_ptr<Expression>> &children) {
		return ResolveFunction(std::make_shared<WindowFunction>(function), children);
	}

private:
	//! Cast a set of expressions to the arguments of this function
	void CastToFunctionArguments(BoundSimpleFunction &function, std::vector<std::unique_ptr<Expression>> &children);

	void ResolveTemplateTypes(BoundSimpleFunction &bound_function, const std::vector<std::unique_ptr<Expression>> &children);
	void CheckTemplateTypesResolved(const BoundSimpleFunction &bound_function);

	template <class T>
	optional_idx BindFunctionFromArguments(const Identifier &name, const FunctionSet<T> &functions,
	                                       const std::vector<LogicalType> &arguments,
	                                       const std::vector<std::pair<Identifier, LogicalType>> &named_arguments,
	                                       ErrorData &error,
	                                       std::span<const optional_ptr<const Value>> constants = {},
	                                       bool infer_parameters = false);

	//! Select the best matching overload for the given full (maybe-named) argument list.
	template <class T>
	optional_idx BindFunctionFromArguments(const Identifier &name, const FunctionSet<T> &functions,
	                                       std::vector<std::pair<Identifier, std::unique_ptr<Expression>>> &arguments,
	                                       ErrorData &error);

	std::pair<std::vector<LogicalType>, std::vector<std::pair<Identifier, LogicalType>>>
	GetArgumentsFromExpressions(const std::vector<std::unique_ptr<Expression>> &regular_arguments,
	                            const std::vector<std::pair<Identifier, std::unique_ptr<Expression>>> &keyword_arguments);
};

} // namespace duckdb
