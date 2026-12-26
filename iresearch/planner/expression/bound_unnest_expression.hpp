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

#include "iresearch/planner/expression.hpp"

namespace duckdb {

//! Represents a function call that has been bound to a base function
class BoundUnnestExpression : public Expression {
 public:
  static constexpr const ExpressionClass TYPE = ExpressionClass::BOUND_UNNEST;

 public:
  explicit BoundUnnestExpression(LogicalType return_type);

 public:
  const std::unique_ptr<Expression>& Child() const { return child; }
  std::unique_ptr<Expression>& ChildMutable() { return child; }
  bool IsFoldable() const override;
  std::string ToString() const override;

  using Expression::Hash;
  bool Equals(const BaseExpression& other) const override;

  std::unique_ptr<Expression> Copy() const override;

  void Serialize(Serializer& serializer) const override;

 protected:
  hash_t NodeHash() const override;

 private:
  std::unique_ptr<Expression> child;
};

}  // namespace duckdb
