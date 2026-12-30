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

class PositionalReferenceExpression : public ParsedExpression {
 public:
  static constexpr const ExpressionClass TYPE =
    ExpressionClass::POSITIONAL_REFERENCE;

 public:
  explicit PositionalReferenceExpression(idx_t index)
    : ParsedExpression(ExpressionType::POSITIONAL_REFERENCE,
                       ExpressionClass::POSITIONAL_REFERENCE),
      index(index) {}

 public:
  idx_t Index() const { return index; }
  idx_t& IndexMutable() { return index; }
  bool IsScalar() const override { return false; }

  std::string ToString() const override { return absl::StrCat("#", index); }

  bool Equals(const ParsedExpression& other) const override;
  absl::HashState HashTo(absl::HashState state) const override;
  std::unique_ptr<ParsedExpression> Copy() const override;

  void Serialize(Serializer& serializer) const override;
  static std::unique_ptr<ParsedExpression> Deserialize(
    Deserializer& deserializer);

 private:
  idx_t index;

 private:
  PositionalReferenceExpression()
    : ParsedExpression(ExpressionType::POSITIONAL_REFERENCE,
                       ExpressionClass::POSITIONAL_REFERENCE) {}
};

}  // namespace duckdb
