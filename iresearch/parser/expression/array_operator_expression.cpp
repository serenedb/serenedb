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

#include "iresearch/parser/expression/array_operator_expression.hpp"

#include <absl/strings/str_cat.h>

#include <utility>

namespace duckdb {

ArrayOperatorExpression::ArrayOperatorExpression(
  std::string op, ArrayQuantifier quantifier,
  std::unique_ptr<ParsedExpression> left,
  std::unique_ptr<ParsedExpression> array)
  : ParsedExpression{ExpressionType::ARRAY_OPERATOR,
                     ExpressionClass::ARRAY_OPERATOR},
    _quantifier{quantifier},
    _op{std::move(op)},
    _left{std::move(left)},
    _array{std::move(array)} {}

ArrayOperatorExpression::ArrayOperatorExpression()
  : ArrayOperatorExpression{{}, ArrayQuantifier::Any, nullptr, nullptr} {}

std::string ArrayOperatorExpression::ToString(std::string_view left,
                                              std::string_view op,
                                              ArrayQuantifier quantifier,
                                              std::string_view array) {
  return absl::StrCat("(", left, " ", op,
                      quantifier == ArrayQuantifier::Any ? " ANY (" : " ALL (",
                      array, "))");
}

std::string ArrayOperatorExpression::ToString() const {
  return ToString(_left->ToString(), _op, _quantifier, _array->ToString());
}

}  // namespace duckdb
