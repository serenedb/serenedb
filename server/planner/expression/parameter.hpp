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

#include "server/planner/bound_parameter_data.hpp"
#include "server/planner/expression/expression.hpp"

namespace duckdb {

class BoundParameterExpression : public Expression {
 public:
  static constexpr const ExpressionClass TYPE =
    ExpressionClass::BOUND_PARAMETER;

 public:
  explicit BoundParameterExpression(const duckdb::Identifier& identifier);

  static std::unique_ptr<Expression> OfResult(const duckdb::Identifier& name,
                                              const LogicalType& type);
  static bool IsUntyped(const Expression& expr);
  static void TakeKnownType(Expression& expr);
  static void TakeType(Expression& expr, const LogicalType& type);

 public:
  const duckdb::Identifier& Identifier() const { return identifier; }
  duckdb::Identifier& IdentifierMutable() { return identifier; }
  const std::shared_ptr<BoundParameterData>& ParameterData() const {
    return parameter_data;
  }
  std::shared_ptr<BoundParameterData>& ParameterDataMutable() {
    return parameter_data;
  }

  bool IsScalar() const override { return true; }
  bool HasParameter() const override { return true; }

  std::string ToString() const override {
    return absl::StrCat("$", identifier.GetIdentifierName());
  }

  bool Equals(const BaseExpression& other) const override;
  void HashNode(absl::Hasher& hasher) const override;
  std::unique_ptr<Expression> Copy() const override;

  void Serialize(Serializer& serializer) const override;

 private:
  duckdb::Identifier identifier;
  std::shared_ptr<BoundParameterData> parameter_data;
};

}  // namespace duckdb
