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

#include "iresearch/parser/statement/set_statement.hpp"

#include <absl/strings/str_cat.h>

#include <string_view>

#include "catalog/search_path.hpp"
#include "iresearch/common/sql_identifier.hpp"
#include "iresearch/parser/expression/constant_expression.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {
namespace {

std::string_view PrefixOf(SetScope scope) noexcept {
  switch (scope) {
    case SetScope::AUTOMATIC:
      return "";
    case SetScope::LOCAL:
      return "LOCAL ";
    case SetScope::SESSION:
      return "SESSION ";
    case SetScope::GLOBAL:
      return "GLOBAL ";
    case SetScope::VARIABLE:
      return "VARIABLE ";
  }
}

std::string_view PathOf(const Identifier& name, const ParsedExpression& value) {
  if (name.GetIdentifierName() != "search_path" ||
      value.GetExpressionClass() != ExpressionClass::CONSTANT) {
    return {};
  }
  const auto& literal = downCast<ConstantExpression>(value).GetLiteral();
  return literal.kind == LiteralKind::STRING ? std::string_view{literal.text}
                                             : std::string_view{};
}

}  // namespace

std::string SetVariableStatement::ToString() const {
  const auto path = PathOf(name, *value);
  return absl::StrCat(
    "SET ", PrefixOf(scope), SQLIdentifier::ToString(name), " TO ",
    path.empty() ? value->ToString()
                 : sdb::catalog::ToString(sdb::catalog::ParseSearchPath(path)),
    ";");
}

std::string SetTransactionStatement::ToString() const {
  return absl::StrCat(scope == SetScope::LOCAL
                        ? "SET TRANSACTION"
                        : "SET SESSION CHARACTERISTICS AS TRANSACTION",
                      modes.ModesToString(), ";");
}

std::string ResetVariableStatement::ToString() const {
  const bool is_reset = set_type == SetType::RESET;
  return absl::StrCat(is_reset ? "RESET " : "SET ", PrefixOf(scope),
                      name.empty() ? "ALL" : SQLIdentifier::ToString(name),
                      is_reset ? ";" : " TO DEFAULT;");
}

}  // namespace duckdb
