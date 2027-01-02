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

#include <vector>

#include "iresearch/utils/containers/node_hash_set.hpp"
#include "server/parser/expression/columnref.hpp"
#include "server/parser/parsed_expression.hpp"

namespace duckdb {

class LambdaExpression : public ParsedExpression {
 public:
  static constexpr const ExpressionClass TYPE = ExpressionClass::LAMBDA;

 public:
  LambdaExpression(std::vector<std::string> named_parameters_p,
                   std::unique_ptr<ParsedExpression> expr);

 public:
  const ParsedExpression& Left() const { return *lhs; }
  std::unique_ptr<ParsedExpression>& LeftMutable() { return lhs; }
  const ParsedExpression& Right() const { return *expr; }
  std::unique_ptr<ParsedExpression>& RightMutable() { return expr; }

  std::vector<std::reference_wrapper<const ColumnRefExpression>>
  ExtractColumnRefExpressions() const;
  identifier_set_t ParameterNames() const;
  void RenameParameter(const Identifier& from, const Identifier& to);
  static const Identifier* FindParameter(
    const std::vector<identifier_set_t>& lambda_params,
    const Identifier& written);
  static bool IsLambdaParameter(
    const std::vector<identifier_set_t>& lambda_params,
    const Identifier& parameter_name) {
    return FindParameter(lambda_params, parameter_name) != nullptr;
  }
  static bool IsLambdaParameter(
    const std::vector<identifier_set_t>& lambda_params,
    const ColumnRefExpression& column);

  std::string ToString() const override;
  bool Equals(const ParsedExpression& other) const override;
  absl::HashState HashTo(absl::HashState state) const override;
  std::unique_ptr<ParsedExpression> Copy() const override;

  void Serialize(Serializer& serializer) const override;
  static std::unique_ptr<ParsedExpression> Deserialize(
    Deserializer& deserializer);

 private:
  std::unique_ptr<ParsedExpression> lhs;
  std::unique_ptr<ParsedExpression> expr;

 private:
  LambdaExpression()
    : ParsedExpression(ExpressionType::LAMBDA, ExpressionClass::LAMBDA) {}
};

}  // namespace duckdb
