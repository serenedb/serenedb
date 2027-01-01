////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
///
/// Licensed under the Apache License, Version 2.0 (the "License");
/// you may not use this file except in compliance with the License.
/// You may obtain a copy of the License at
///
///     http://www.apache.org/licenses/LICENSE-2.0
///
/// Unless required by applicable law or agreed to in writing, software
/// distributed under the License is distributed on an "AS IS" BASIS,
/// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
/// See the License for the specific language governing permissions and
/// limitations under the License.
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <cstdint>
#include <memory>
#include <string>
#include <string_view>

#include "iresearch/utils/system/stack_depth.hpp"
#include "server/parser/parsed_expression.hpp"

namespace duckdb {

enum class ArrayQuantifier : uint8_t {
  Any,
  All,
};

class ArrayOperatorExpression final : public ParsedExpression {
 public:
  static constexpr ExpressionClass TYPE = ExpressionClass::ARRAY_OPERATOR;

  ArrayOperatorExpression(std::string op, ArrayQuantifier quantifier,
                          std::unique_ptr<ParsedExpression> left,
                          std::unique_ptr<ParsedExpression> array)
    : ParsedExpression{ExpressionType::ARRAY_OPERATOR,
                       ExpressionClass::ARRAY_OPERATOR},
      _quantifier{quantifier},
      _op{std::move(op)},
      _left{std::move(left)},
      _array{std::move(array)} {}

  const std::string& Operator() const { return _op; }
  std::string& OperatorMutable() { return _op; }
  ArrayQuantifier Quantifier() const { return _quantifier; }
  const ParsedExpression& Left() const { return *_left; }
  std::unique_ptr<ParsedExpression>& LeftMutable() { return _left; }
  const ParsedExpression& Array() const { return *_array; }
  std::unique_ptr<ParsedExpression>& ArrayMutable() { return _array; }

  static std::string ToString(std::string_view left, std::string_view op,
                              ArrayQuantifier quantifier,
                              std::string_view array);
  std::string ToString() const final {
    StackDepth::Check();
    return ToString(_left->ToString(), _op, _quantifier, _array->ToString());
  }
  bool Equals(const ParsedExpression& other) const final;
  absl::HashState HashTo(absl::HashState state) const final;
  std::unique_ptr<ParsedExpression> Copy() const final;
  void Serialize(Serializer& serializer) const final;
  static std::unique_ptr<ParsedExpression> Deserialize(
    Deserializer& deserializer);

 private:
  ArrayOperatorExpression()
    : ArrayOperatorExpression{{}, ArrayQuantifier::Any, nullptr, nullptr} {}

  ArrayQuantifier _quantifier;
  std::string _op;
  std::unique_ptr<ParsedExpression> _left;
  std::unique_ptr<ParsedExpression> _array;
};

}  // namespace duckdb
