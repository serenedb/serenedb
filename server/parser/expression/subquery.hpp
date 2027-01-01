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

#include "server/parser/expression/subquery_type.hpp"
#include "server/parser/parsed_expression.hpp"
#include "server/parser/statement/select.hpp"

namespace duckdb {

//! Represents a subquery
class SubqueryExpression : public ParsedExpression {
 public:
  static constexpr const ExpressionClass TYPE = ExpressionClass::SUBQUERY;

 public:
  SubqueryExpression()
    : ParsedExpression(ExpressionType::SUBQUERY, ExpressionClass::SUBQUERY) {}

  static std::unique_ptr<SubqueryExpression> Scalar(
    std::unique_ptr<QueryNode> node);
  std::unique_ptr<SubqueryExpression> ArrayAsScalar() const;

 public:
  const std::unique_ptr<SelectStatement>& Subquery() const { return subquery; }
  std::unique_ptr<SelectStatement>& SubqueryMutable() { return subquery; }
  SubqueryType GetSubqueryType() const { return subquery_type; }
  SubqueryType& GetSubqueryTypeMutable() { return subquery_type; }
  const std::unique_ptr<ParsedExpression>& GetChild() const { return child; }
  std::unique_ptr<ParsedExpression>& GetChildMutable() { return child; }
  ExpressionType GetComparisonType() const { return comparison_type; }
  ExpressionType& GetComparisonTypeMutable() { return comparison_type; }
  bool IsPerCall() const { return per_call; }
  void SetPerCall() { per_call = true; }
  bool IsOfBody() const { return of_body; }
  void SetOfBody() {
    per_call = true;
    of_body = true;
  }

  bool HasSubquery() const override { return true; }
  bool IsScalar() const override { return false; }

  std::string ToString() const override;

  bool Equals(const ParsedExpression& other) const override;
  absl::HashState HashTo(absl::HashState state) const override;

  std::unique_ptr<ParsedExpression> Copy() const override;

  void Serialize(Serializer& serializer) const override;
  static std::unique_ptr<ParsedExpression> Deserialize(
    Deserializer& deserializer);

 private:
  void VerifyChild(const Deserializer& deserializer) const;

  //! The subquery type
  SubqueryType subquery_type{SubqueryType::INVALID};
  //! The comparison type of the child expression with the subquery (in case of
  //! ANY, ALL operators), empty otherwise
  ExpressionType comparison_type{ExpressionType::INVALID};
  bool per_call = false;
  bool of_body = false;
  //! The actual subquery
  std::unique_ptr<SelectStatement> subquery;
  //! the child expression to compare with (in case of IN, ANY, ALL operators,
  //! empty for EXISTS queries and scalar subquery)
  std::unique_ptr<ParsedExpression> child;
};

}  // namespace duckdb
