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

#include <absl/strings/str_cat.h>

#include "iresearch/utils/system/stack_depth.hpp"
#include "server/parser/parsed_expression.hpp"

namespace duckdb {

//! ComparisonExpression represents a boolean comparison (e.g. =, >=, <>).
//! Always returns a boolean and has two children.
class ComparisonExpression : public ParsedExpression {
 public:
  static constexpr const ExpressionClass TYPE = ExpressionClass::COMPARISON;

 public:
  ComparisonExpression(ExpressionType type,
                       std::unique_ptr<ParsedExpression> left,
                       std::unique_ptr<ParsedExpression> right)
    : ParsedExpression(type, ExpressionClass::COMPARISON),
      left(std::move(left)),
      right(std::move(right)) {}

 public:
  const ParsedExpression& Left() const { return *left; }
  std::unique_ptr<ParsedExpression>& LeftMutable() { return left; }
  const ParsedExpression& Right() const { return *right; }
  std::unique_ptr<ParsedExpression>& RightMutable() { return right; }
  std::string ToString() const override {
    return ToString<ParsedExpression>(type, Left(), Right());
  }

  bool Equals(const ParsedExpression& other) const override;
  absl::HashState HashTo(absl::HashState state) const override;

  std::unique_ptr<ParsedExpression> Copy() const override;

  void Serialize(Serializer& serializer) const override;
  static std::unique_ptr<ParsedExpression> Deserialize(
    Deserializer& deserializer);

 public:
  static bool IsRowConstructor(const ParsedExpression& expression);
  static ExpressionType ValueComparison(ExpressionType type,
                                        const ParsedExpression& left,
                                        const ParsedExpression& right);

  template<typename T>
  static std::string ToString(ExpressionType type, const T& left,
                              const T& right) {
    StackDepth::Check();
    return absl::StrCat("(", left.ToString(), " ",
                        ExpressionTypeToOperator(type), " ", right.ToString(),
                        ")");
  }

 private:
  std::unique_ptr<ParsedExpression> left;
  std::unique_ptr<ParsedExpression> right;

 private:
  explicit ComparisonExpression(ExpressionType type)
    : ParsedExpression(type, ExpressionClass::COMPARISON) {}
  ComparisonExpression()
    : ParsedExpression(ExpressionType::INVALID, ExpressionClass::COMPARISON) {}

  void VerifyType(const Deserializer& deserializer) const;
};

}  // namespace duckdb
