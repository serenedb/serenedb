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

#include "iresearch/parser/expression/function_expression.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>
#include <absl/strings/str_replace.h>

#include <iterator>
#include <string_view>
#include <utility>

#include "iresearch/common/string_util.hpp"
#include "iresearch/utils/assert.hpp"

namespace duckdb {
namespace {

struct FunctionWord {
  std::string_view word;
  std::string_view name;
};

constexpr FunctionWord kFunctionWords[]{
  {"current_catalog", "current_database"},
  {"current_date", "current_date"},
  {"current_role", "current_role"},
  {"current_schema", "current_schema"},
  {"current_time", "get_current_time"},
  {"current_timestamp", "get_current_timestamp"},
  {"current_user", "current_user"},
  {"localtime", "current_localtime"},
  {"localtimestamp", "current_localtimestamp"},
  {"session_user", "session_user"},
  {"system_user", "system_user"},
  {"user", "current_user"},
};

}  // namespace

FunctionExpression::FunctionExpression()
  : ParsedExpression{ExpressionType::FUNCTION, ExpressionClass::FUNCTION} {}

FunctionExpression::FunctionExpression(QualifiedName function_name,
                                       std::vector<FunctionArgument> children,
                                       std::unique_ptr<ParsedExpression> filter,
                                       std::unique_ptr<OrderModifier> order_bys,
                                       bool distinct, bool is_operator,
                                       bool export_state)
  : ParsedExpression{ExpressionType::FUNCTION, ExpressionClass::FUNCTION},
    is_operator{is_operator},
    distinct{distinct},
    export_state{export_state},
    qualified_name{std::move(function_name)},
    arguments{std::move(children)},
    filter{std::move(filter)},
    order_bys{std::move(order_bys)} {
  SDB_ASSERT(!qualified_name.name.empty());
  if (!this->order_bys) {
    this->order_bys = std::make_unique<OrderModifier>();
  }
}

FunctionExpression::FunctionExpression(
  QualifiedName function_name,
  std::vector<std::unique_ptr<ParsedExpression>> children,
  std::unique_ptr<ParsedExpression> filter,
  std::unique_ptr<OrderModifier> order_bys, bool distinct, bool is_operator,
  bool export_state)
  : FunctionExpression{std::move(function_name),
                       std::vector<FunctionArgument>{
                         std::make_move_iterator(children.begin()),
                         std::make_move_iterator(children.end())},
                       std::move(filter),
                       std::move(order_bys),
                       distinct,
                       is_operator,
                       export_state} {}

std::unique_ptr<FunctionExpression> FunctionExpression::Builtin(
  Identifier name, std::vector<std::unique_ptr<ParsedExpression>> children,
  sdb::catalog::Kind kind) {
  auto result =
    std::make_unique<FunctionExpression>(std::move(name), std::move(children));
  result->reference.builtin = kind;
  return result;
}

std::unique_ptr<FunctionExpression> FunctionExpression::Builtin(
  Identifier name, std::vector<FunctionArgument> arguments,
  sdb::catalog::Kind kind) {
  auto result =
    std::make_unique<FunctionExpression>(std::move(name), std::move(arguments));
  result->reference.builtin = kind;
  return result;
}

std::unique_ptr<FunctionExpression> FunctionExpression::OfKeyword(
  std::string_view word) {
  const auto* entry =
    absl::c_find_if(kFunctionWords, [&](const FunctionWord& function) {
      return function.word == word;
    });
  if (entry == std::end(kFunctionWords)) {
    return nullptr;
  }
  auto result = Builtin(Identifier{entry->name},
                        std::vector<std::unique_ptr<ParsedExpression>>{});
  result->from_keyword = true;
  if (entry->name != word) {
    result->SetAlias(Identifier{word});
  }
  return result;
}

std::string FunctionExpression::ToString() const {
  const std::string_view name = qualified_name.name;
  if (from_keyword) {
    return absl::AsciiStrToUpper(
      absl::c_find_if(kFunctionWords, [&](const FunctionWord& function) {
        return function.name == name;
      })->word);
  }
  if (is_operator) {
    SDB_ASSERT(!distinct);
    if (arguments.size() == 1) {
      if (absl::StrContains(name, "__postfix")) {
        return absl::StrCat("((", arguments[0].ToString(), ")",
                            absl::StrReplaceAll(name, {{"__postfix", ""}}),
                            ")");
      }
      return absl::StrCat("(", name, "(", arguments[0].ToString(), "))");
    }
    if (arguments.size() == 2) {
      return absl::StrCat("(", arguments[0].ToString(), " ", name, " ",
                          arguments[1].ToString(), ")");
    }
  }
  const bool ordered = order_bys && !order_bys->orders.empty();
  const bool counts_rows =
    IsBuiltin() && name == "count_star" && arguments.empty();
  return absl::StrCat(
    counts_rows   ? "count"
    : IsBuiltin() ? qualified_name.ToBuiltinString()
                  : qualified_name.ToString(),
    "(", distinct ? "DISTINCT " : "", counts_rows ? "*" : "",
    absl::StrJoin(arguments, ", ", ToStringFormatter()),
    ordered && arguments.empty() ? ") WITHIN GROUP (" : "",
    ordered ? " ORDER BY " : "",
    ordered ? absl::StrJoin(order_bys->orders, ", ", ToStringFormatter())
            : std::string{},
    ")", filter ? " FILTER (WHERE " : "",
    filter ? filter->ToString() : std::string{}, filter ? ")" : "",
    export_state ? " EXPORT_STATE" : "");
}

optional_ptr<ParsedExpression> FunctionExpression::IsLambdaFunction() {
  for (auto& argument : arguments) {
    if (argument.GetExpression().GetExpressionClass() ==
        ExpressionClass::LAMBDA) {
      return *argument.GetExpressionMutable();
    }
  }
  return nullptr;
}

idx_t FunctionExpression::PositionalArgumentCount() const {
  const bool named_or_star =
    absl::c_any_of(arguments, [](const FunctionArgument& argument) {
      return argument.HasName() ||
             argument.GetExpression().GetExpressionClass() ==
               ExpressionClass::STAR;
    });
  return named_or_star ? DConstants::INVALID_INDEX : arguments.size();
}

}  // namespace duckdb
