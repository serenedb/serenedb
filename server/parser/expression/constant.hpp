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

#include <utility>

#include "iresearch/types/logical_type.hpp"
#include "server/parser/literal.hpp"
#include "server/parser/parsed_expression.hpp"
#include "server/parser/reference.hpp"

namespace duckdb {

class Value;

//! ConstantExpression represents a literal atom in the query text
class ConstantExpression : public ParsedExpression {
 public:
  static constexpr const ExpressionClass TYPE = ExpressionClass::CONSTANT;

 public:
  explicit ConstantExpression(Literal literal_p)
    : ParsedExpression(ExpressionType::VALUE_CONSTANT,
                       ExpressionClass::CONSTANT),
      literal(std::move(literal_p)) {}
  template<typename Make>
  ConstantExpression(std::in_place_t, Make make)
    : ParsedExpression(ExpressionType::VALUE_CONSTANT,
                       ExpressionClass::CONSTANT),
      literal(make()) {}
  //! Values are not literals - use ConstantExpression::FromValue
  explicit ConstantExpression(const Value& value) = delete;

  const Literal& GetLiteral() const { return literal; }
  Literal& GetLiteralMutable() { return literal; }

 public:
  static std::unique_ptr<ConstantExpression> Null();
  static std::unique_ptr<ConstantExpression> Boolean(bool value);
  static std::unique_ptr<ConstantExpression> Integer(int64_t value);
  static std::unique_ptr<ConstantExpression> Number(std::string_view text);
  static std::unique_ptr<ConstantExpression> String(std::string text);
  static std::unique_ptr<ConstantExpression> Hex(std::string text);
  static std::unique_ptr<ConstantExpression> Bit(std::string text);
  static std::unique_ptr<ConstantExpression> FromLiteral(Literal literal);

  //! Builds the parsed expression for a value: a literal when it re-binds to
  //! the same value, the constructor call the parser produces for a nested
  //! value, or a cast otherwise
  static std::unique_ptr<ParsedExpression> FromValue(const Value& value);
  //! Whether SQL needs a value constructor to preserve the type's metadata
  static bool RequiresTypeWitness(const LogicalType& type);

 public:
  std::string ToString() const override { return literal.ToString(); }

  bool Equals(const ParsedExpression& other) const override;
  absl::HashState HashTo(absl::HashState state) const override;

  std::unique_ptr<ParsedExpression> Copy() const override;

  void Serialize(Serializer& serializer) const override;
  static std::unique_ptr<ParsedExpression> Deserialize(
    Deserializer& deserializer);

  ObjectMark Reference() const {
    if (literal.names_label) {
      return {};
    }
    return {.oid = literal.named_oid, .builtin = literal.named_builtin};
  }

 private:
  ConstantExpression()
    : ParsedExpression(ExpressionType::VALUE_CONSTANT,
                       ExpressionClass::CONSTANT) {}

  //! The literal as written in the query
  Literal literal;
};

}  // namespace duckdb
