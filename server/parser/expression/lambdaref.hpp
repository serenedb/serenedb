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

//! Represents a reference to a lambda parameter
class LambdaRefExpression : public ParsedExpression {
 public:
  static constexpr const ExpressionClass TYPE = ExpressionClass::LAMBDA_REF;

 public:
  //! Constructs a LambdaRefExpression from a lambda_idx and a column_name. We
  //! do not specify a table name, because we use dummy tables to bind lambda
  //! parameters
  LambdaRefExpression(idx_t lambda_idx, Identifier column_name_p);

 public:
  idx_t LambdaIndex() const { return lambda_idx; }
  idx_t& LambdaIndexMutable() { return lambda_idx; }
  const Identifier& ColumnName() const { return column_name; }
  Identifier& ColumnNameMutable() { return column_name; }

  bool IsScalar() const override;
  Identifier GetName() const override;
  std::string ToString() const override;
  bool Equals(const ParsedExpression& other) const override;
  absl::HashState HashTo(absl::HashState state) const override;
  std::unique_ptr<ParsedExpression> Copy() const override;

  void Serialize(Serializer& serializer) const override;
  static std::unique_ptr<ParsedExpression> Deserialize(
    Deserializer& deserializer);
  void VerifyTransient(const Deserializer& deserializer) const;

 private:
  //! The index of the lambda parameter in the lambda_bindings vector
  idx_t lambda_idx;
  //! The name of the lambda parameter (in a specific Binding in
  //! lambda_bindings)
  Identifier column_name;
};

}  // namespace duckdb
