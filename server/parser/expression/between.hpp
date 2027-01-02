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

class BetweenExpression : public ParsedExpression {
 public:
  static constexpr const ExpressionClass TYPE = ExpressionClass::BETWEEN;

 public:
  BetweenExpression(std::unique_ptr<ParsedExpression> input_p,
                    std::unique_ptr<ParsedExpression> lower_p,
                    std::unique_ptr<ParsedExpression> upper_p,
                    bool symmetric_p = false)
    : ParsedExpression(ExpressionType::COMPARE_BETWEEN,
                       ExpressionClass::BETWEEN),
      input(std::move(input_p)),
      lower(std::move(lower_p)),
      upper(std::move(upper_p)),
      symmetric(symmetric_p) {}

 public:
  std::string ToString() const override {
    return ToString<ParsedExpression>(Input(), LowerBound(), UpperBound(),
                                      symmetric);
  }

  bool Equals(const ParsedExpression& other) const override;
  absl::HashState HashTo(absl::HashState state) const override;

  std::unique_ptr<ParsedExpression> Copy() const override;

  void Serialize(Serializer& serializer) const override;
  static std::unique_ptr<ParsedExpression> Deserialize(
    Deserializer& deserializer);

  const ParsedExpression& Input() const { return *input; }
  const ParsedExpression& LowerBound() const { return *lower; }
  const ParsedExpression& UpperBound() const { return *upper; }
  std::unique_ptr<ParsedExpression>& InputMutable() { return input; }
  std::unique_ptr<ParsedExpression>& LowerBoundMutable() { return lower; }
  std::unique_ptr<ParsedExpression>& UpperBoundMutable() { return upper; }
  bool Symmetric() const { return symmetric; }

 public:
  template<typename T>
  static std::string ToString(const T& input, const T& lower, const T& upper,
                              bool symmetric = false) {
    StackDepth::Check();
    return absl::StrCat("(", input.ToString(), " BETWEEN ",
                        symmetric ? "SYMMETRIC " : "", lower.ToString(),
                        " AND ", upper.ToString(), ")");
  }

 private:
  BetweenExpression() : BetweenExpression(nullptr, nullptr, nullptr) {}

 private:
  std::unique_ptr<ParsedExpression> input;
  std::unique_ptr<ParsedExpression> lower;
  std::unique_ptr<ParsedExpression> upper;
  bool symmetric;
};

}  // namespace duckdb
