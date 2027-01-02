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

// Parameters come in three different types:
// auto-increment:
// token: '?'
// name: -
// number: 0
// positional:
// token: '$<number>'
// name: -
// number: <number>
// named:
// token: '$<name>'
// name: <name>
// number: 0
enum class PreparedParamType : uint8_t {
  AUTO_INCREMENT,
  POSITIONAL,
  NAMED,
  INVALID,
};

class ParameterExpression : public ParsedExpression {
 public:
  static constexpr const ExpressionClass TYPE = ExpressionClass::PARAMETER;

 public:
  ParameterExpression()
    : ParsedExpression(ExpressionType::VALUE_PARAMETER,
                       ExpressionClass::PARAMETER) {}

 public:
  const duckdb::Identifier& Identifier() const { return identifier; }
  duckdb::Identifier& IdentifierMutable() { return identifier; }
  bool IsScalar() const override { return true; }
  bool HasParameter() const override { return true; }

  std::string ToString() const override {
    return absl::StrCat("$", identifier.GetIdentifierName());
  }

  bool Equals(const ParsedExpression& other) const override;
  absl::HashState HashTo(absl::HashState state) const override;

  std::unique_ptr<ParsedExpression> Copy() const override;

  void Serialize(Serializer& serializer) const override;
  static std::unique_ptr<ParsedExpression> Deserialize(
    Deserializer& deserializer);

 private:
  duckdb::Identifier identifier;
};

}  // namespace duckdb
