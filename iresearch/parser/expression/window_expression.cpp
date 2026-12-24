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

#include "iresearch/parser/expression/window_expression.hpp"

#include <memory>

#include "iresearch/common/sql_identifier.hpp"
#include "iresearch/parser/expression/star_expression.hpp"

namespace duckdb {

WindowExpression::WindowExpression()
  : ParsedExpression{ExpressionType::WINDOW_FUNCTION, ExpressionClass::WINDOW} {
}

WindowExpression::WindowExpression(QualifiedName function_name)
  : ParsedExpression{ExpressionType::WINDOW_FUNCTION, ExpressionClass::WINDOW},
    qualified_name{std::move(function_name)} {}

std::unique_ptr<WindowExpression> WindowExpression::Builtin(
  Identifier name, sdb::catalog::Kind kind) {
  auto result = std::make_unique<WindowExpression>(std::move(name));
  result->reference.builtin = kind;
  return result;
}

std::string WindowExpression::ToString() const {
  if (IsBuiltin() && qualified_name.name == "count_star" && arguments.empty()) {
    const auto written = Copy();
    auto& window = written->Cast<WindowExpression>();
    window.arguments.emplace_back(std::make_unique<StarExpression>());
    return ToString<WindowExpression>(window, "count");
  }
  return ToString<WindowExpression>(
    *this, IsBuiltin() ? SQLIdentifier::ToString(qualified_name.name)
                       : qualified_name.ToString());
}

}  // namespace duckdb
