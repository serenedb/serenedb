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

//! CollateExpression represents a COLLATE statement
class CollateExpression : public ParsedExpression {
 public:
  static constexpr const ExpressionClass TYPE = ExpressionClass::COLLATE;

 public:
  CollateExpression(std::string collation,
                    std::unique_ptr<ParsedExpression> child);

 public:
  const ParsedExpression& Child() const { return *child; }
  std::unique_ptr<ParsedExpression>& ChildMutable() { return child; }
  const std::string& Collation() const { return collation; }

  std::string ToString() const override;

  bool Equals(const ParsedExpression& other) const override;
  absl::HashState HashTo(absl::HashState state) const override;

  std::unique_ptr<ParsedExpression> Copy() const override;

  void Serialize(Serializer& serializer) const override;
  static std::unique_ptr<ParsedExpression> Deserialize(
    Deserializer& deserializer);

 private:
  //! The child of the cast expression
  std::unique_ptr<ParsedExpression> child;
  //! The collation clause
  std::string collation;

 private:
  CollateExpression()
    : ParsedExpression(ExpressionType::COLLATE, ExpressionClass::COLLATE) {}
};

}  // namespace duckdb
