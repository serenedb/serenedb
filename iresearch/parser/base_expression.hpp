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

#include <concepts>
#include <memory>
#include <utility>

#include "iresearch/common/enums/expression_type.hpp"
#include "iresearch/common/exception.hpp"
#include "iresearch/common/identifier.hpp"
#include "iresearch/common/optional_idx.hpp"
#include "iresearch/common/query_location.hpp"

namespace duckdb {

//!  The BaseExpression class is a base class that can represent any expression
//!  part of a SQL statement.
class BaseExpression {
 public:
  //! Create an Expression
  BaseExpression(ExpressionType type, ExpressionClass expression_class)
    : type(type), expression_class(expression_class) {}
  virtual ~BaseExpression() = default;

  //! Returns the class of the expression
  ExpressionClass GetExpressionClass() const { return expression_class; }

  //! Returns the type of the expression
  ExpressionType GetExpressionType() const { return type; }

  //! Sets the type of the expression unsafely. In general expressions are
  //! immutable and should not be changed after creation. Only use this if you
  //! know what you are doing.
  void SetExpressionTypeUnsafe(ExpressionType new_type) { type = new_type; }

  //! Returns the source location in the query (if any). Implicitly converts to
  //! optional_idx (start offset).
  QueryLocation GetQueryLocation() const { return query_location; }

  //! Sets the location in the query
  void SetQueryLocation(optional_idx location) { query_location = location; }

  //! Sets the source location in the query
  void SetQueryLocation(QueryLocation location) { query_location = location; }

  //! Returns true if the expression has a valid query location
  bool HasQueryLocation() const { return query_location.IsValid(); }

  //! Returns true if the expression has a non-empty alias
  bool HasAlias() const { return !alias.empty(); }

  //! Returns the alias of the expression
  const Identifier& GetAlias() const { return alias; }

  //! Sets the alias of the expression
  void SetAlias(Identifier alias_p) { alias = std::move(alias_p); }

  //! Clears the alias of the expression
  void ClearAlias() { alias.clear(); }

 protected:
  //! The alias of the expression,
  Identifier alias;

  //! The source location in the query (if any)
  QueryLocation query_location;

  //! Type of the expression
  ExpressionType type;

  //! The expression class of the node
  ExpressionClass expression_class;

 protected:
  //! Sets the class of the expression unsafely. In general expressions are
  //! immutable and should not be changed after creation. Only use this if you
  //! know what you are doing.
  void SetExpressionClassUnsafe(ExpressionClass new_class) {
    expression_class = new_class;
  }

 public:
  //! Returns true if this expression is an aggregate or not.
  /*!
   Examples:

   (1) SUM(a) + 1 -- True

   (2) a + 1 -- False
   */
  virtual bool IsAggregate() const = 0;
  //! Returns true if the expression has a window function or not
  virtual bool IsWindow() const = 0;
  //! Returns true if the query contains a subquery
  virtual bool HasSubquery() const = 0;
  //! Returns true if expression does not contain a group ref or col ref or
  //! parameter
  virtual bool IsScalar() const = 0;
  //! Returns true if the expression has a parameter
  virtual bool HasParameter() const = 0;

  //! Get the name of the expression
  virtual Identifier GetName() const;
  //! The name a SELECT result column gets when no name can be derived from the
  //! expression
  static constexpr const char* ANONYMOUS_COLUMN_NAME = "?column?";
  //! PG-compatible target-list column name (port of FigureColname), used
  //! for SELECT and RETURNING result column headers -- falls back to
  //! "?column?" when no name can be derived.
  std::string GetColumnName() const;
  //! Convert the Expression to a String
  virtual std::string ToString() const = 0;

  //! Returns true if this expression is equal to another expression
  virtual bool Equals(const BaseExpression& other) const;

  static bool Equals(const BaseExpression& left, const BaseExpression& right) {
    return left.Equals(right);
  }
  bool operator==(const BaseExpression& rhs) const { return Equals(rhs); }

  template<typename H, std::derived_from<BaseExpression> T>
  friend H AbslHashValue(H state, const std::unique_ptr<T>& expr) {
    return expr ? H::combine(std::move(state), true, *expr)
                : H::combine(std::move(state), false);
  }

  virtual void Verify() const;

 public:
  template<typename TARGET>
  TARGET& Cast() {
    if (expression_class != TARGET::TYPE) {
      throw InternalException(
        "Failed to cast expression to type - expression type mismatch");
    }
    return reinterpret_cast<TARGET&>(*this);
  }

  template<typename TARGET>
  const TARGET& Cast() const {
    if (expression_class != TARGET::TYPE) {
      throw InternalException(
        "Failed to cast expression to type - expression type mismatch");
    }
    return reinterpret_cast<const TARGET&>(*this);
  }
};

struct ExpressionNameFormatter {
  void operator()(std::string* out, const auto& expression) const {
    out->append(expression->GetName().GetIdentifierName());
  }
};

}  // namespace duckdb
