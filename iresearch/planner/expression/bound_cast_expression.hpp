////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include "iresearch/function/cast/default_casts.hpp"
#include "iresearch/planner/binder.hpp"
#include "iresearch/planner/expression/bound_function_expression.hpp"

namespace duckdb {

enum class CastFidelity : uint8_t {
  Nothing,
  Order,
  Distinctness,
  UnorderedValue,
  ValueOrError,
  Value,
};

//! The BoundCastExpression has been moved to a function expression (the __cast
//! scalar function). This class exists only as a set of helper methods.
struct BoundCastExpression {
  //! Whether or not the given expression is a bound cast (a function expression
  //! of type OPERATOR_CAST) that callers may look through: a cast to a domain,
  //! bound with the casts of the context, checks the values it converts, so it
  //! is not one
  static bool IsCast(const Expression& expr);

  //! Create a bound cast function expression around the given child using the
  //! provided bound cast
  static std::unique_ptr<Expression> Create(std::unique_ptr<Expression> child,
                                            const LogicalType& target_type,
                                            BoundCastInfo bound_cast,
                                            bool try_cast = false);
  //! Create a bound cast function expression that is rebound using only the
  //! built-in SQL casts
  static std::unique_ptr<Expression> CreateDefault(
    std::unique_ptr<Expression> child, const LogicalType& target_type,
    BoundCastInfo bound_cast, bool try_cast = false);

  //! The expression that is being cast
  static const Expression& Child(const BoundFunctionExpression& cast_expr);
  static std::unique_ptr<Expression>& ChildMutable(
    BoundFunctionExpression& cast_expr);
  //! The type the expression is cast to (equal to the return type of the
  //! expression)
  static const LogicalType& TargetType(
    const BoundFunctionExpression& cast_expr);
  //! The type of the cast source (equal to the return type of the child)
  static LogicalType SourceType(const BoundFunctionExpression& cast_expr);
  //! Whether or not this is a try_cast (cast failures become NULL instead of
  //! throwing an error)
  static bool IsTryCast(const BoundFunctionExpression& cast_expr);
  //! Whether the expression contains the bind data owned by the built-in cast
  //! implementation
  static bool HasValidBindData(const BoundFunctionExpression& cast_expr);
  //! Whether or not this cast is bound using only the built-in SQL casts
  static bool IsDefaultCast(const BoundFunctionExpression& cast_expr);
  static const BoundCastInfo& GetBoundCast(
    const BoundFunctionExpression& cast_expr);
  static BoundCastInfo& GetBoundCastMutable(BoundFunctionExpression& cast_expr);
  static std::unique_ptr<BaseStatistics> PropagateStatistics(
    BoundFunctionExpression& cast_expr, const BaseStatistics& child_stats,
    optional_ptr<ClientContext> context = nullptr);

  //! Cast an expression with the built-in SQL casts only: without a session, a
  //! local time is a time in UTC
  static std::unique_ptr<Expression> AddSessionFreeCastToType(
    std::unique_ptr<Expression> expr, const LogicalType& target_type,
    bool try_cast = false);
  //! Cast an expression to the specified SQL type if required
  static std::unique_ptr<Expression> AddCastToType(
    ClientContext& context, std::unique_ptr<Expression> expr,
    const LogicalType& target_type, bool try_cast = false);
  static std::unique_ptr<Expression> AddCastToType(
    Binder& binder, std::unique_ptr<Expression> expr,
    const LogicalType& target_type, bool try_cast = false);

  //! If the expression returns an array, cast it to return a list with the same
  //! child type. Otherwise do nothing.
  static std::unique_ptr<Expression> AddArrayCastToList(
    ClientContext& context, std::unique_ptr<Expression> expr);

  static CastFidelity GetCastFidelity(const LogicalType& source_type,
                                      const LogicalType& target_type);
  static bool CastKeepsOrder(const LogicalType& source_type,
                             const LogicalType& target_type);
  static bool CanCompareSource(const BoundFunctionExpression& cast_expr,
                               ExpressionType comparison);
  static std::optional<Value> TryInvertConstant(const LogicalType& source_type,
                                                const Value& constant);
  //! Returns true if a cast is invertible (i.e. CAST(s -> t -> s) = s for all
  //! values of s). This is not true for e.g. boolean casts, because that can be
  //! e.g. -1 -> TRUE -> 1. This is necessary to prevent some optimizer bugs.
  static bool CastIsInvertible(const LogicalType& source_type,
                               const LogicalType& target_type);

  //! Returns true if a cast from source_type to target_type can throw a runtime
  //! error
  static bool CastCanThrow(const LogicalType& source_type,
                           const LogicalType& target_type, bool try_cast);

  //! Whether the expression can throw apart from its annotations
  //! (BoundCastInfo::annotates_predicate), which only throw if no index claims
  //! what they annotate
  static bool CanThrowBesidesAnnotations(const Expression& expr);
};

}  // namespace duckdb
