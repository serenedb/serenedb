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

#include "server/parser/expression/function.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include <iterator>
#include <string_view>
#include <utility>

#include "iresearch/types/name/quoting.hpp"
#include "iresearch/utils/containers/find.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/serializer/deserializer.hpp"
#include "iresearch/utils/string/util.hpp"
#include "iresearch/utils/system/stack_depth.hpp"
#include "server/function/match_recognize.hpp"
#include "server/parser/expression/constant.hpp"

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

constexpr OperatorFunction kOperatorFunctions[]{
  {.symbol = "~", .function = "regexp_matches"},
  {.symbol = "~*", .function = "regexp_matches", .flag = "i"},
  {.symbol = "#>", .function = "pg_json_extract_path"},
  {.symbol = "#>>", .function = "pg_json_extract_path_text"},
  {.symbol = "LIKE", .function = "like_escape", .operands = 3},
  {.symbol = "ILIKE", .function = "ilike_escape", .operands = 3},
  {.symbol = "!~~", .function = "not_like_escape", .operands = 3},
  {.symbol = "!~~*", .function = "not_ilike_escape", .operands = 3},
  {.symbol = "FINAL", .function = MATCH_RECOGNIZE_FINAL_MARKER, .operands = 1},
  {.symbol = "RUNNING",
   .function = MATCH_RECOGNIZE_RUNNING_MARKER,
   .operands = 1},
};

constexpr std::string_view kSyntaxOnly[]{"greatest", "least", "nullif", "row",
                                         "trim"};

constexpr FunctionWord kOrderedSetWords[]{
  {"mode", "mode"},
  {"percentile_cont", "quantile_cont"},
  {"percentile_disc", "quantile_disc"},
};

constexpr std::string_view kHypotheticalSets[]{"cume_dist", "dense_rank",
                                               "percent_rank", "rank"};

constexpr std::string_view kSimilar = "SIMILAR TO";
constexpr std::string_view kSimilarFunction = "regexp_full_match";
constexpr std::string_view kSimilarPattern = "similar_to_escape";

const std::vector<FunctionArgument>* ArgumentsOf(
  const FunctionArgument& argument, std::string_view function) {
  const auto& expression = argument.GetExpression();
  if (expression.GetExpressionClass() != ExpressionClass::FUNCTION) {
    return nullptr;
  }
  const auto& call = downCast<FunctionExpression>(expression);
  return call.FunctionName() == function ? &call.GetArguments() : nullptr;
}

std::string SimilarToString(const std::vector<FunctionArgument>& operands) {
  if (operands.size() != 2) {
    return {};
  }
  const auto* sides = ArgumentsOf(operands.back(), "||");
  const auto* pattern = sides && sides->size() == 2
                          ? ArgumentsOf(sides->back(), kSimilarPattern)
                          : nullptr;
  if (!pattern || pattern->empty()) {
    return {};
  }
  return absl::StrCat("(", operands.front().ToString(), " ", kSimilar, " ",
                      absl::StrJoin(*pattern, " ESCAPE ", ToStringFormatter()),
                      ")");
}

std::string AsOperator(const FunctionExpression& call) {
  const auto& arguments = call.GetArguments();
  if (call.FunctionName() == kSimilarFunction) {
    return SimilarToString(arguments);
  }
  std::vector<std::string> operands;
  operands.reserve(arguments.size());
  for (const auto& argument : arguments) {
    operands.push_back(argument.ToString());
  }
  return OperatorToString(call.GetQualifiedName(), operands);
}

const FunctionWord* FindWord(std::span<const FunctionWord> words,
                             std::string_view name) {
  return irs::FindBy(words, &FunctionWord::name, name);
}

}  // namespace

const OperatorFunction* FindOperatorFunction(std::string_view symbol,
                                             size_t operands) {
  return irs::FindIf(kOperatorFunctions, [&](const OperatorFunction& entry) {
    return entry.symbol == symbol && entry.operands == operands;
  });
}

std::string OperatorToString(const QualifiedName& function,
                             std::span<const std::string> operands) {
  const auto* known =
    absl::c_find_if(kOperatorFunctions, [&](const OperatorFunction& entry) {
      return entry.function == function.name &&
             operands.size() == entry.operands + !entry.flag.empty() &&
             (entry.flag.empty() ||
              operands.back() == SQLString::ToString(entry.flag));
    });
  if (known != std::end(kOperatorFunctions)) {
    if (known->operands == 1) {
      return absl::StrCat("(", known->symbol, " ", operands[0], ")");
    }
    const bool has_escape = known->operands == 3;
    return absl::StrCat("(", operands[0], " ", known->symbol, " ", operands[1],
                        has_escape ? " ESCAPE " : "",
                        has_escape ? operands[2] : std::string{}, ")");
  }
  if (operands.size() > 2 || function.name == kSimilarFunction) {
    return {};
  }
  const auto symbol = [&] -> std::string {
    if (!function.IsQualified()) {
      return function.name.GetIdentifierName();
    }
    QualifiedNameView holder{function};
    holder.name = {};
    return absl::StrCat("OPERATOR(", holder.ToString(), ".",
                        function.name.GetIdentifierName(), ")");
  }();
  return operands.size() == 1
           ? absl::StrCat("(", symbol, "(", operands[0], "))")
           : absl::StrCat("(", operands[0], " ", symbol, " ", operands[1], ")");
}

FunctionExpression::FunctionExpression()
  : ParsedExpression{ExpressionType::FUNCTION, ExpressionClass::FUNCTION},
    order_bys{std::make_unique<OrderModifier>()} {}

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
  : FunctionExpression{
      std::move(function_name),
      std::vector<FunctionArgument>{std::make_move_iterator(children.begin()),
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
  const auto* entry = absl::c_find_if(
    kFunctionWords,
    [&](const FunctionWord& function) { return function.word == word; });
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

std::unique_ptr<FunctionExpression> FunctionExpression::SimilarPattern(
  std::vector<std::unique_ptr<ParsedExpression>> pattern) {
  std::vector<std::unique_ptr<ParsedExpression>> sides;
  sides.push_back(ConstantExpression::String("(?s)"));
  sides.push_back(Builtin(Identifier{kSimilarPattern}, std::move(pattern)));
  auto result = Builtin(Identifier{"||"}, std::move(sides));
  result->is_operator = true;
  return result;
}

std::unique_ptr<FunctionExpression> FunctionExpression::OfOperator(
  std::string_view symbol,
  std::span<std::unique_ptr<ParsedExpression>> operands) {
  auto result = [&] {
    std::vector<FunctionArgument> arguments;
    if (symbol == kSimilar) {
      std::vector<std::unique_ptr<ParsedExpression>> pattern{
        std::make_move_iterator(operands.begin() + 1),
        std::make_move_iterator(operands.end())};
      arguments.reserve(2);
      arguments.emplace_back(std::move(operands.front()));
      arguments.emplace_back(SimilarPattern(std::move(pattern)));
      return Builtin(Identifier{kSimilarFunction}, std::move(arguments));
    }
    const auto* known = FindOperatorFunction(symbol, operands.size());
    const bool has_flag = known && !known->flag.empty();
    arguments.reserve(operands.size() + has_flag);
    for (auto& operand : operands) {
      arguments.emplace_back(std::move(operand));
    }
    if (!known) {
      return std::make_unique<FunctionExpression>(Identifier{symbol},
                                                  std::move(arguments));
    }
    if (has_flag) {
      arguments.emplace_back(
        ConstantExpression::String(std::string{known->flag}));
    }
    return Builtin(Identifier{known->function}, std::move(arguments));
  }();
  result->is_operator = true;
  return result;
}

void FunctionExpression::VerifyCall(const Deserializer& deserializer) const {
  if (is_operator && (distinct || arguments.empty())) {
    deserializer.ThrowInvalid(
      absl::StrCat("Operator ", qualified_name.name.GetIdentifierName(),
                   " can't have ", distinct ? "DISTINCT" : "0 operands"));
  }
}

bool FunctionExpression::NamesHypotheticalSet(std::string_view name) {
  return absl::c_contains(kHypotheticalSets, name);
}

std::string FunctionExpression::ToString() const {
  StackDepth::Check();
  const std::string_view name = qualified_name.name;
  if (from_keyword) {
    return absl::AsciiStrToUpper(FindWord(kFunctionWords, name)->word);
  }
  if (is_operator) {
    SDB_ASSERT(!distinct);
    if (auto text = AsOperator(*this); !text.empty()) {
      return text;
    }
  }
  const bool is_ours =
    IsBuiltin() || (reference.oid == 0 && !qualified_name.IsQualified());
  const bool ordered = order_bys && !order_bys->orders.empty();
  const auto* ordered_set =
    is_ours && ordered && arguments.size() == (name == "mode" ? 0 : 1)
      ? FindWord(kOrderedSetWords, name)
      : nullptr;
  const bool within_group = ordered_set || (is_ours && IsHypotheticalSet());
  const bool counts_rows =
    IsBuiltin() && name == "count_star" && arguments.empty();
  const bool trims_characters =
    is_ours && name == "trim" && PositionalArgumentCount() == 2;
  return absl::StrCat(
    ordered_set   ? std::string{ordered_set->word}
    : counts_rows ? "count"
    : is_ours && absl::c_contains(kSyntaxOnly, name)
      ? absl::AsciiStrToUpper(name)
    : IsBuiltin() ? qualified_name.ToBuiltinString()
                  : qualified_name.ToString(),
    "(", distinct ? "DISTINCT " : "", counts_rows && !ordered ? "*" : "",
    trims_characters ? absl::StrCat("BOTH ", arguments[1].ToString(), " FROM ",
                                    arguments[0].ToString())
                     : absl::StrJoin(arguments, ", ", ToStringFormatter()),
    within_group                    ? ") WITHIN GROUP ("
    : ordered && !arguments.empty() ? " "
                                    : "",
    ordered ? "ORDER BY " : "",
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
