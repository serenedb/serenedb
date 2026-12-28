////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include "server/planner/expression/expression.hpp"

namespace duckdb {

//! A BoundReferenceExpression represents a physical index into a DataChunk
class BoundReferenceExpression : public Expression {
 public:
  static constexpr const ExpressionClass TYPE = ExpressionClass::BOUND_REF;

 public:
  BoundReferenceExpression(Identifier alias, LogicalType type, idx_t index);
  BoundReferenceExpression(LogicalType type, storage_t index);

 public:
  idx_t Index() const { return index; }
  idx_t& IndexMutable() { return index; }
  bool IsScalar() const override { return false; }
  bool IsFoldable() const override { return false; }

  std::string ToString() const override;

  using Expression::Hash;
  bool Equals(const BaseExpression& other) const override;

  std::unique_ptr<Expression> Copy() const override;

  void Serialize(Serializer& serializer) const override;
  static std::unique_ptr<Expression> Deserialize(Deserializer& deserializer);

 protected:
  hash_t NodeHash() const override;

 private:
  //! Index used to access data in the chunks
  storage_t index;
};

}  // namespace duckdb
