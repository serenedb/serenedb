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
#include <absl/strings/str_join.h>

#include <vector>

#include "iresearch/utils/string/util.hpp"
#include "iresearch/utils/system/stack_depth.hpp"
#include "server/parser/parsed_expression.hpp"

namespace duckdb {

//! Represents a conjunction (AND/OR)
class ConjunctionExpression : public ParsedExpression {
 public:
  static constexpr const ExpressionClass TYPE = ExpressionClass::CONJUNCTION;

 public:
  explicit ConjunctionExpression(ExpressionType type)
    : ParsedExpression(type, ExpressionClass::CONJUNCTION) {}
  ConjunctionExpression(
    ExpressionType type,
    std::vector<std::unique_ptr<ParsedExpression>> children);
  ConjunctionExpression(ExpressionType type,
                        std::unique_ptr<ParsedExpression> left,
                        std::unique_ptr<ParsedExpression> right);

 public:
  const std::vector<std::unique_ptr<ParsedExpression>>& GetChildren() const {
    return children;
  }
  std::vector<std::unique_ptr<ParsedExpression>>& GetChildrenMutable() {
    return children;
  }
  void AddExpression(std::unique_ptr<ParsedExpression> expr);
  static std::unique_ptr<ParsedExpression> Conjoin(
    std::unique_ptr<ParsedExpression> left,
    std::unique_ptr<ParsedExpression> right);
  static std::unique_ptr<ParsedExpression> Conjoin(
    std::vector<std::unique_ptr<ParsedExpression>> predicates);

  std::string ToString() const override {
    return ToString<ConjunctionExpression, ParsedExpression>(*this);
  }

  bool Equals(const ParsedExpression& other) const override;
  absl::HashState HashTo(absl::HashState state) const override;

  std::unique_ptr<ParsedExpression> Copy() const override;

  void Serialize(Serializer& serializer) const override;
  static std::unique_ptr<ParsedExpression> Deserialize(
    Deserializer& deserializer);

 private:
  ConjunctionExpression()
    : ParsedExpression(ExpressionType::INVALID, ExpressionClass::CONJUNCTION) {}

  void VerifyType(const Deserializer& deserializer) const;

 private:
  std::vector<std::unique_ptr<ParsedExpression>> children;

 public:
  template<typename T, typename BASE>
  static std::string ToString(const T& entry) {
    StackDepth::Check();
    auto& children = entry.GetChildren();
    const auto separator = absl::StrCat(
      " ", ExpressionTypeToOperator(entry.GetExpressionType()), " ");
    return absl::StrCat(
      "(", absl::StrJoin(children, separator, ToStringFormatter()), ")");
  }
};

}  // namespace duckdb
