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

#include <absl/container/inlined_vector.h>
#include <absl/hash/hash.h>

#include <cstdint>
#include <memory>
#include <vector>

#include "iresearch/common/limits.hpp"
#include "iresearch/common/tree_delete.hpp"
#include "iresearch/parser/base_expression.hpp"
#include "iresearch/parser/qualified_name.hpp"

namespace duckdb {

class Deserializer;
class ParsedExpression;
class Serializer;

template<typename Child>
class ChildrenOf {
 public:
  struct Iterator {
    Child* const* position;

    Child& operator*() const { return **position; }
    Iterator& operator++() {
      ++position;
      return *this;
    }
    bool operator==(const Iterator&) const = default;
  };

  void Append(Child& child) { children.push_back(&child); }
  Iterator begin() const { return {children.data()}; }
  Iterator end() const { return {children.data() + children.size()}; }
  idx_t size() const { return children.size(); }
  bool empty() const { return children.empty(); }

 private:
  absl::InlinedVector<Child*, 8> children;
};

using ConstChildrenView = ChildrenOf<const ParsedExpression>;
using ChildrenView = ChildrenOf<std::unique_ptr<ParsedExpression>>;

//!  The ParsedExpression class is a base class that can represent any
//!  expression part of a SQL statement.
/*!
 The ParsedExpression class is a base class that can represent any expression
 part of a SQL statement. This is, for example, a column reference in a SELECT
 clause, but also operators, aggregates or filters. The Expression is emitted by
 the parser and does not contain any information about bindings to the catalog
 or to the types. ParsedExpressions are transformed into regular Expressions in
 the Binder.
 */
class ParsedExpression : public BaseExpression {
 public:
  //! Create an Expression
  ParsedExpression(ExpressionType type, ExpressionClass expression_class)
    : BaseExpression(type, expression_class) {}

 public:
  bool IsAggregate() const override;
  bool IsWindow() const override;
  bool HasSubquery() const override;
  bool IsScalar() const override;
  bool HasParameter() const override;

  bool Equals(const BaseExpression& other) const override;
  virtual bool Equals(const ParsedExpression& other) const;
  template<typename H>
  friend H AbslHashValue(H state, const ParsedExpression& expr) {
    expr.HashTo(absl::HashState::Create(&state));
    return state;
  }
  virtual absl::HashState HashTo(absl::HashState state) const;
  hash_t Hash() const;
  idx_t CountNodes(idx_t limit = NumericLimits<idx_t>::Maximum()) const;

  //! Create a copy of this expression
  virtual std::unique_ptr<ParsedExpression> Copy() const = 0;

  //! Returns a read-only view over all direct ParsedExpression children of this
  //! expression
  ConstChildrenView Children() const;
  //! Returns a mutable view over all direct ParsedExpression children (as
  //! unique_ptr references)
  ChildrenView ChildrenMutable();

  virtual void Serialize(Serializer& serializer) const;
  static std::unique_ptr<ParsedExpression> Deserialize(
    Deserializer& deserializer);

  //! Copies the base class properties (type, expression_class, alias,
  //! query_location) from other into this
  void CopyBase(const ParsedExpression& other);

  static bool Equals(const std::unique_ptr<ParsedExpression>& left,
                     const std::unique_ptr<ParsedExpression>& right);
  static bool ListEquals(
    const std::vector<std::unique_ptr<ParsedExpression>>& left,
    const std::vector<std::unique_ptr<ParsedExpression>>& right);
  static bool NamedListEquals(
    const std::vector<std::unique_ptr<ParsedExpression>>& left,
    const std::vector<std::unique_ptr<ParsedExpression>>& right);

  static constexpr uint32_t kNodeBits = 24;
  static constexpr uint32_t kScopeBits = 8;

  uint16_t parts_behind = 0;
  uint32_t node : kNodeBits = 0;
  uint32_t scope : kScopeBits = 0;

 protected:
};

}  // namespace duckdb
