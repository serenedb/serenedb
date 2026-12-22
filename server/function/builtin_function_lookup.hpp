//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/function/builtin_function_lookup.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/utils/basics.hpp"
#include "iresearch/types/identifier.hpp"
#include "server/parser/tree_delete.hpp"
#include "iresearch/types/logical_type.hpp"
#include <vector>

namespace duckdb {
class AggregateFunction;
class BoundFunctionExpression;
class ClientContext;
class ScalarFunction;
class WindowFunction;

//! Look up a built-in scalar function in the system catalog and select the overload matching the given argument
//! types. Rewrites that introduce a registered built-in resolve it this way so that the bound function keeps the
//! catalog and schema name of its definition, like any function bound from SQL.
std::shared_ptr<const ScalarFunction> GetBuiltinScalarFunction(ClientContext &context, const Identifier &name,
                                                          const std::vector<LogicalType> &arguments);
//! Aggregate counterpart of GetBuiltinScalarFunction
std::shared_ptr<const AggregateFunction> GetBuiltinAggregateFunction(ClientContext &context, const Identifier &name,
                                                                const std::vector<LogicalType> &arguments);
//! Like GetBuiltinAggregateFunction, but returns nullptr instead of throwing when no overload matches
std::shared_ptr<const AggregateFunction> TryGetBuiltinAggregateFunction(ClientContext &context, const Identifier &name,
                                                                   const std::vector<LogicalType> &arguments);

//! Window counterpart of GetBuiltinScalarFunction
std::shared_ptr<const WindowFunction> GetBuiltinWindowFunction(ClientContext &context, const Identifier &name,
                                                          const std::vector<LogicalType> &arguments);

//! Look up a built-in scalar function as GetBuiltinScalarFunction does, and bind it to the given children
//! The result can be any expression, e.g. a constant if the function was folded during binding
std::unique_ptr<Expression> BindBuiltinScalarExpression(ClientContext &context, const Identifier &name,
                                                   std::vector<std::unique_ptr<Expression>> children);
//! As BindBuiltinScalarExpression, but throws if the result is not a BoundFunctionExpression
std::unique_ptr<BoundFunctionExpression> BindBuiltinScalarFunction(ClientContext &context, const Identifier &name,
                                                              std::vector<std::unique_ptr<Expression>> children);

} // namespace duckdb
