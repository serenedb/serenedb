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

#include "server/parser/parsed_expression.hpp"

namespace duckdb {

//! Represents the default value of a column
class DefaultExpression : public ParsedExpression {
 public:
  static constexpr const ExpressionClass TYPE = ExpressionClass::DEFAULT;

 public:
  DefaultExpression()
    : ParsedExpression(ExpressionType::VALUE_DEFAULT,
                       ExpressionClass::DEFAULT) {}

 public:
  bool IsScalar() const override { return false; }

  std::string ToString() const override { return "DEFAULT"; }
  bool Equals(const ParsedExpression& other) const override;

  std::unique_ptr<ParsedExpression> Copy() const override;

  void Serialize(Serializer& serializer) const override;
  static std::unique_ptr<ParsedExpression> Deserialize(
    Deserializer& deserializer);
};

}  // namespace duckdb
