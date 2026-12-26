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

#include "iresearch/planner/routine.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>

#include <optional>
#include <utility>

#include "catalog/print.h"
#include "catalog/rights.h"
#include "iresearch/common/sql_identifier.hpp"
#include "iresearch/function/cast/cast_function_set.hpp"
#include "iresearch/function/default_types.hpp"
#include "iresearch/parser/expression/cast_expression.hpp"
#include "iresearch/pg/catalog/builtin_types.hpp"
#include "iresearch/planner/binder.hpp"
#include "iresearch/planner/expression/bound_cast_expression.hpp"
#include "iresearch/planner/expression_binder.hpp"

namespace duckdb {
namespace {

namespace catalog = sdb::catalog;

constexpr idx_t kUntypedCost = 1000000;

struct Argument {
  std::unique_ptr<ParsedExpression> expression;
  std::unique_ptr<Expression> bound;
};

optional_idx CostOf(CastFunctionSet& casts, const LogicalType& argument,
                    const catalog::Parameter& parameter) {
  if (!parameter.type) {
    return kUntypedCost;
  }
  const auto& type = *parameter.type;
  const bool plain_integer = argument.id() == LogicalTypeId::INTEGER_LITERAL &&
                             type.IsIntegral() && type.IsSigned() &&
                             !type.Base().IsNamed();
  const auto cost = casts.ImplicitCastCost(
    plain_integer ? IntegerLiteral::GetType(argument) : argument, type);
  return cost < 0 ? optional_idx{} : optional_idx{static_cast<idx_t>(cost)};
}

optional_idx CostOf(CastFunctionSet& casts,
                    const catalog::FunctionDefinition& function,
                    const catalog::ArgumentPlaces& places,
                    std::span<const LogicalType> types) {
  idx_t cost = 0;
  for (size_t i = 0; i < places.size(); ++i) {
    if (places[i] == catalog::kOmittedArgument) {
      continue;
    }
    const auto argument =
      CostOf(casts, types[places[i]], function.parameters[i]);
    if (!argument.IsValid()) {
      return {};
    }
    cost += argument.GetIndex();
  }
  return cost;
}

std::string CandidateOf(const catalog::CatalogView& view,
                        const catalog::Object& function) {
  const catalog::Printer printer{view, view.PlaceOf(function)};
  const auto& definition = function.As<catalog::FunctionDefinition>();
  const auto names = InputNamesOf(definition);
  auto text = absl::StrCat(SQLIdentifier::ToString(function.header.name), "(");
  idx_t position = 0;
  for (const auto& parameter : InputsOf(definition)) {
    absl::StrAppend(&text, position == 0 ? "" : ", ",
                    names[position].GetIdentifierName());
    ++position;
    if (parameter.type) {
      absl::StrAppend(&text, " ", parameter.type->ToString());
    }
    if (parameter.default_value) {
      absl::StrAppend(&text,
                      " := ", printer.Expression(*parameter.default_value));
    }
  }
  return absl::StrCat(text, ")");
}

[[noreturn]] void ThrowNoSingleMatch(
  Binder& binder, const FunctionExpression& call,
  std::span<const catalog::Object* const> overloads,
  std::span<const catalog::Object* const> matches) {
  const bool none = matches.empty();
  const auto& view = binder.View();
  std::string candidates;
  for (const auto* function : none ? overloads : matches) {
    if (catalog::Sees(view, binder.Role(), *function)) {
      absl::StrAppend(&candidates, "\n\t", CandidateOf(view, *function));
    }
  }
  THROW_SQL_ERROR(
    ERR_CODE(none ? ERRCODE_UNDEFINED_FUNCTION : ERRCODE_AMBIGUOUS_FUNCTION),
    ERR_MSG("Macro ", SQLIdentifier::ToString(overloads.front()->header.name),
            none ? "() does not support the supplied arguments. You might need "
                   "to add explicit type casts."
                 : "() has multiple overloads that match the supplied "
                   "arguments.\nIn order to select one, please supply all "
                   "arguments by name, and/or add explicit type casts.",
            "\nCandidate macros:", candidates),
    CURSOR_POS(call.GetQueryLocation().CursorPosition()));
}

}  // namespace

WrittenArguments::WrittenArguments(std::span<const FunctionArgument> arguments,
                                   uint32_t more)
  : count{static_cast<uint32_t>(arguments.size()) + more} {
  for (const auto& argument : arguments) {
    if (argument.HasName()) {
      names.push_back(argument.GetName());
    }
  }
}

std::vector<Identifier> InputNamesOf(
  const catalog::FunctionDefinition& function) {
  std::vector<Identifier> names;
  names.reserve(function.parameters.size());
  for (const auto& parameter : InputsOf(function)) {
    names.emplace_back(parameter.name.empty()
                         ? absl::StrCat("$", names.size() + 1)
                         : parameter.name);
  }
  return names;
}

std::vector<LogicalType> InputTypesOf(
  const catalog::FunctionDefinition& function) {
  std::vector<LogicalType> types;
  types.reserve(function.parameters.size());
  for (const auto& parameter : InputsOf(function)) {
    types.push_back(parameter.type.value_or(LogicalType::UNKNOWN));
  }
  return types;
}

bool TakesTypes(std::span<const catalog::Object* const> overloads) {
  return absl::c_any_of(overloads, [](const catalog::Object* function) {
    return absl::c_any_of(
      function->As<catalog::FunctionDefinition>().parameters,
      [](const auto& parameter) {
        return parameter.IsInput() && parameter.type;
      });
  });
}

LogicalType ResultTypeOf(const catalog::FunctionDefinition& function) {
  if (function.result.empty()) {
    return LogicalType::INVALID;
  }
  if (function.result.size() == 1) {
    return function.result.front().type;
  }
  child_list_t<LogicalType> fields;
  fields.reserve(function.result.size());
  for (const auto& column : function.result) {
    fields.emplace_back(column.name, column.type);
  }
  return LogicalType::STRUCT(std::move(fields));
}

LogicalType WithoutModifiers(const LogicalType& type) {
  if (type.IsNamed()) {
    return type;
  }
  switch (type.id()) {
    case LogicalTypeId::DECIMAL:
      return DefaultNumericType();
    case LogicalTypeId::TIMESTAMP_SEC:
    case LogicalTypeId::TIMESTAMP_MS:
    case LogicalTypeId::TIMESTAMP_NS:
      return LogicalType::TIMESTAMP;
    case LogicalTypeId::LIST:
      return LogicalType::LIST(WithoutModifiers(ListType::GetChildType(type)));
    case LogicalTypeId::ARRAY:
      return LogicalType::ARRAY(WithoutModifiers(ArrayType::GetChildType(type)),
                                ArrayType::GetSize(type));
    default:
      return type;
  }
}

bool IsVoid(const LogicalType& type) noexcept {
  return type.Oid() == irs::pg::kVoid;
}

bool IsRowType(const LogicalType& type) noexcept {
  return type.id() == LogicalTypeId::STRUCT &&
         !catalog::IsBuiltin(type.BaseOid());
}

bool ResultNeedsCast(const LogicalType& result, const LogicalType& declared) {
  if (result == declared || declared.id() == LogicalTypeId::ANY ||
      IsVoid(declared)) {
    return false;
  }
  return WithoutModifiers(result) != WithoutModifiers(declared);
}

optional_idx CostOf(std::span<const catalog::Object* const> overloads,
                    const catalog::ArgumentNames& arguments,
                    std::span<const LogicalType> types) {
  auto& casts = CastFunctionSet::Get();
  optional_idx result;
  for (const auto* function : overloads) {
    const auto& definition = function->As<catalog::FunctionDefinition>();
    const auto places = catalog::PlacesOf(definition, arguments);
    const auto cost =
      places ? CostOf(casts, definition, *places, types) : optional_idx{};
    if (cost.IsValid() &&
        (!result.IsValid() || cost.GetIndex() < result.GetIndex())) {
      result = cost;
    }
  }
  return result;
}

bool KeepsCall(optional_idx earlier, idx_t later) noexcept {
  return earlier.IsValid() && (earlier.GetIndex() <= later ||
                               earlier.GetIndex() >= kUntypedCost);
}

RoutineCall ChooseRoutine(Binder& binder,
                          std::span<const catalog::Object* const> overloads,
                          FunctionExpression& call, idx_t depth,
                          const RoutineArguments& how) {
  const auto& name = overloads.front()->header.name;
  const bool typed = TakesTypes(overloads);

  ExpressionBinder expression_binder{binder, binder.context};
  expression_binder.lambda_bindings = how.lambda_bindings;

  const WrittenArguments written{call.GetArguments()};
  std::vector<Argument> arguments;
  arguments.reserve(written.count);
  std::vector<LogicalType> types;
  types.reserve(written.count);
  size_t named = 0;
  for (auto& each : call.GetArgumentsMutable()) {
    const auto index = arguments.size();
    auto& argument = arguments.emplace_back();
    auto& type = types.emplace_back(LogicalType::UNKNOWN);
    auto& expression = each.GetExpressionMutable();
    if (typed && how.binder && index < how.bind_in_place.size() &&
        how.bind_in_place[index] && !expression->HasParameter()) {
      ErrorData error;
      auto copy = expression->Copy();
      argument.bound =
        how.binder.get_mutable()->BindChild(copy, depth, error);
      if (argument.bound) {
        type = ExpressionBinder::GetExpressionReturnType(*argument.bound);
      }
    } else if (typed) {
      const auto correlated_columns = binder.correlated_columns;
      auto copy = expression->Copy();
      const auto bound =
        expression_binder.BindMacroArgumentType(copy, depth + 1);
      binder.correlated_columns = correlated_columns;
      if (!bound.HasError()) {
        type = ExpressionBinder::GetExpressionReturnType(*bound.expression);
      }
    }
    argument.expression = std::move(expression);
    if (!each.HasName()) {
      if (named != 0) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_SYNTAX_ERROR),
          ERR_MSG("Macro ", SQLQuotedIdentifier::ToString(name),
                  "() has positional argument following named argument"),
          CURSOR_POS(call.GetQueryLocation().CursorPosition()));
      }
      continue;
    }
    if (absl::c_linear_search(std::span{written.names}.first(named),
                              each.GetName())) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_SYNTAX_ERROR),
        ERR_MSG("Macro ", SQLQuotedIdentifier::ToString(name),
                "() has named argument repeated ",
                SQLQuotedIdentifier::ToString(each.GetName())),
        CURSOR_POS(call.GetQueryLocation().CursorPosition()));
    }
    ++named;
  }

  auto& casts = CastFunctionSet::Get();
  idx_t lowest = 0;
  catalog::Functions matches;
  catalog::ArgumentPlaces places;
  for (const auto* function : overloads) {
    const auto& definition = function->As<catalog::FunctionDefinition>();
    auto fits = catalog::PlacesOf(definition, written);
    if (!fits) {
      continue;
    }
    const auto valid = CostOf(casts, definition, *fits, types);
    if (!valid.IsValid()) {
      continue;
    }
    const auto cost = valid.GetIndex();
    if (!matches.empty()) {
      const bool is_later =
        matches.front()->header.parent != function->header.parent;
      if (is_later ? KeepsCall(lowest, cost) : lowest < cost) {
        continue;
      }
      if (cost < lowest) {
        matches.clear();
      }
    }
    if (matches.empty()) {
      lowest = cost;
      places = std::move(*fits);
    }
    matches.push_back(function);
  }
  if (matches.size() != 1) {
    ThrowNoSingleMatch(binder, call, overloads, matches);
  }

  RoutineCall result{
    .function = matches.front(),
    .positional = written.count - named,
  };
  const auto& definition = result.function->As<catalog::FunctionDefinition>();
  result.arguments.reserve(definition.parameters.size());
  result.bound.reserve(definition.parameters.size());
  for (size_t i = 0; i < places.size(); ++i) {
    const auto& parameter = definition.parameters[i];
    if (!parameter.IsInput()) {
      continue;
    }
    auto* argument = places[i] == catalog::kOmittedArgument
                       ? nullptr
                       : &arguments[places[i]];
    auto expression =
      argument ? std::move(argument->expression)
               : expression_binder.DefaultArgument(
                   *result.function, *parameter.default_value,
                   parameter.type.value_or(LogicalType{}));
    if (argument) {
      binder.NoteCaller(*expression);
    }
    auto bound = argument ? std::move(argument->bound) : nullptr;
    if (parameter.type) {
      expression = std::make_unique<CastExpression>(*parameter.type,
                                                    std::move(expression));
      if (bound) {
        bound = BoundCastExpression::AddCastToType(binder, std::move(bound),
                                                   *parameter.type);
      }
    }
    result.arguments.push_back(std::move(expression));
    result.bound.push_back(std::move(bound));
  }
  return result;
}

std::unique_ptr<DummyBinding> BindParameters(
  const catalog::Object& function,
  std::vector<std::unique_ptr<ParsedExpression>>& arguments) {
  const auto& definition = function.As<catalog::FunctionDefinition>();
  auto binding = std::make_unique<DummyBinding>(InputTypesOf(definition),
                                                InputNamesOf(definition),
                                                function.header.name);
  binding->arguments = &arguments;
  binding->function = function.header.oid;
  return binding;
}

}  // namespace duckdb
