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

#include "iresearch/function/function_overloads.hpp"

#include <absl/algorithm/container.h>
#include <absl/container/btree_map.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include <algorithm>
#include <limits>
#include <ranges>
#include <string>
#include <utility>

#include "iresearch/common/exception/binder_exception.hpp"
#include "iresearch/common/string_util.hpp"
#include "iresearch/function/cast/cast_function_set.hpp"
#include "iresearch/function/cast_rules.hpp"
#include "iresearch/planner/expression/bound_constant_expression.hpp"
#include "iresearch/utils/down_cast.hpp"
#include "iresearch/utils/pg/errcodes.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

namespace duckdb {
namespace {

idx_t PositionalCount(std::span<const ArgumentType> arguments) {
  return static_cast<idx_t>(absl::c_find_if(arguments,
                                            [](const ArgumentType& argument) {
                                              return !argument.name.empty();
                                            }) -
                            arguments.begin());
}

bool HoldsNamedType(const LogicalType& type) {
  return type.IsNamed() || (type.id() == LogicalTypeId::LIST &&
                            HoldsNamedType(ListType::GetChildType(type)));
}

int64_t CastCost(const ArgumentType& argument, const LogicalType& to) {
  return argument.integer
           ? CastRules::ImplicitCastOfInteger(*argument.integer, to)
           : CastFunctionSet::Get().ImplicitCastCost(*argument.type, to);
}

bool HasParameterOf(const FunctionSignature& signature,
                    const LogicalType& argument) {
  const auto plain = argument.Base();
  if (!HoldsNamedType(plain)) {
    return false;
  }
  const bool is_list = !plain.IsNamed();
  return absl::c_any_of(
    signature.GetParameters(), [&](const FunctionParameter& parameter) {
      const auto& type = parameter.GetType();
      return type == plain ||
             (is_list && type.IsNamed() &&
              CastFunctionSet::Get().ImplicitCastCost(plain, type) >= 0);
    });
}

bool IsInScope(const FunctionSignature& signature,
               std::span<const ArgumentType> arguments) {
  return !signature.IsTypeScoped() ||
         absl::c_any_of(arguments, [&](const ArgumentType& argument) {
           return HasParameterOf(signature, *argument.type);
         });
}

const LogicalType& TypeAt(const FunctionSignature& signature, idx_t position) {
  return (position < signature.GetPositionalParameterCount()
            ? signature.GetParameter(position)
            : *signature.GetArgs())
    .GetType();
}

optional_idx OnlyCheapest(std::span<const FunctionSignature* const> signatures,
                          std::span<const ArgumentType> arguments) {
  optional_idx cheapest;
  auto lowest = kNoMatch;
  for (idx_t i = 0; i < signatures.size(); ++i) {
    const auto cost = OverloadCost(*signatures[i], arguments);
    if (cost == kNoMatch || cost > lowest) {
      continue;
    }
    cheapest = cost < lowest ? optional_idx{i} : optional_idx{};
    lowest = cost;
  }
  return cheapest;
}

LogicalType SharedType(std::span<const ArgumentType> arguments) {
  LogicalType shared;
  for (const auto& argument : arguments) {
    if (argument.type->IsUnknown()) {
      continue;
    }
    auto type = LogicalType::NormalizeType(*argument.type);
    if (!shared.IsValid()) {
      shared = std::move(type);
    } else if (shared != type) {
      return LogicalType::INVALID;
    }
  }
  return shared;
}

bool IsTextOrList(const LogicalType& type) {
  return type == LogicalType::VARCHAR ||
         (type.id() == LogicalTypeId::LIST &&
          IsTextOrList(ListType::GetChildType(type)));
}

const LogicalType* AgreedType(
  std::span<const FunctionSignature* const> signatures, idx_t position) {
  const LogicalType* text = nullptr;
  for (const auto* signature : signatures) {
    const auto& type = TypeAt(*signature, position);
    if (type == LogicalType::VARCHAR) {
      return &type;
    }
    if (!text && IsTextOrList(type)) {
      text = &type;
    }
  }
  if (text) {
    return text;
  }
  const auto& type = TypeAt(*signatures.front(), position);
  const bool agreed =
    absl::c_all_of(signatures, [&](const FunctionSignature* signature) {
      return TypeAt(*signature, position) == type;
    });
  return agreed && type.id() != LogicalTypeId::ANY && !type.IsTemplated()
           ? &type
           : nullptr;
}

optional_idx InferAndChoose(
  std::span<const FunctionSignature* const> signatures,
  std::span<const ArgumentType> arguments) {
  const auto positional = PositionalCount(arguments);
  const auto shared = SharedType(arguments.first(positional));
  ArgumentTypes assumed{arguments.begin(), arguments.end()};
  if (shared.IsValid()) {
    for (auto& argument : assumed) {
      if (argument.name.empty() && argument.type->IsUnknown()) {
        argument.type = &shared;
      }
    }
    const auto chosen = OnlyCheapest(signatures, assumed);
    if (chosen.IsValid()) {
      return chosen;
    }
  }
  for (idx_t i = 0; i < positional; ++i) {
    if (!arguments[i].type->IsUnknown()) {
      continue;
    }
    assumed[i].type = AgreedType(signatures, i);
    if (!assumed[i].type) {
      return {};
    }
  }
  return OnlyCheapest(signatures, assumed);
}

ArgumentTypes WithoutConstants(std::span<const ArgumentType> arguments) {
  static const LogicalType kUnknown{LogicalTypeId::UNKNOWN};
  ArgumentTypes unknown{arguments.begin(), arguments.end()};
  for (auto& argument : unknown) {
    if (argument.untyped) {
      argument.type = &kUnknown;
    }
  }
  return unknown;
}

using Signatures = absl::InlinedVector<const FunctionSignature*, 8>;

template<typename Keep>
std::pair<Signatures, OverloadIndexes> Fitting(
  std::span<const SimpleFunction* const> functions,
  std::span<const ArgumentType> arguments, Keep&& keep) {
  std::pair<Signatures, OverloadIndexes> fitting;
  for (uint32_t i = 0; i < functions.size(); ++i) {
    const auto& signature = functions[i]->GetSignature();
    if (OverloadCost(signature, arguments) != kNoMatch && keep(signature)) {
      fitting.first.push_back(&signature);
      fitting.second.push_back(i);
    }
  }
  return fitting;
}

template<typename Keep>
void KeepOnly(Signatures& signatures, OverloadIndexes& indexes, Keep&& keep) {
  size_t kept = 0;
  for (size_t i = 0; i < signatures.size(); ++i) {
    if (keep(*signatures[i])) {
      signatures[kept] = signatures[i];
      indexes[kept++] = indexes[i];
    }
  }
  signatures.resize(kept);
  indexes.resize(kept);
}

void KeepBestForTyped(std::span<const ArgumentType> arguments,
                      Signatures& signatures, OverloadIndexes& indexes) {
  const auto cost_of = [&](const FunctionSignature& signature) {
    int64_t cost = 0;
    for (idx_t i = 0; i < PositionalCount(arguments); ++i) {
      if (!arguments[i].untyped && !arguments[i].type->IsUnknown()) {
        cost += CastCost(arguments[i], TypeAt(signature, i));
      }
    }
    return cost;
  };
  auto lowest = std::numeric_limits<int64_t>::max();
  for (const auto* signature : signatures) {
    lowest = std::min(lowest, cost_of(*signature));
  }
  KeepOnly(signatures, indexes, [&](const FunctionSignature& signature) {
    return cost_of(signature) == lowest;
  });
}

void KeepPreferred(std::span<const ArgumentType> arguments,
                   Signatures& signatures, OverloadIndexes& indexes) {
  for (idx_t i = 0; i < PositionalCount(arguments); ++i) {
    const auto type_at = [i](const FunctionSignature* signature) {
      return TypeAt(*signature, i).id();
    };
    if (arguments[i].untyped &&
        absl::c_all_of(signatures,
                       [&](const FunctionSignature* signature) {
                         return TypeAt(*signature, i).IsNumeric();
                       }) &&
        absl::c_linear_search(signatures | std::views::transform(type_at),
                              LogicalTypeId::DOUBLE)) {
      KeepOnly(signatures, indexes, [&](const FunctionSignature& signature) {
        return type_at(&signature) == LogicalTypeId::DOUBLE;
      });
    }
  }
}

std::string ClosestParameter(std::span<const SimpleFunction* const> functions,
                             std::string_view name) {
  std::vector<std::string> names;
  for (const auto* function : functions) {
    for (const auto& parameter : function->GetSignature().GetParameters()) {
      if (parameter.HasDefaultValue()) {
        names.push_back(parameter.GetName().GetIdentifierName());
      }
    }
  }
  const auto closest = StringUtil::TopNJaroWinkler(names, name, 1);
  return closest.empty()
           ? std::string{}
           : absl::StrCat("Did you mean \"", closest.front(), "\"?");
}

std::string UnknownParameterHint(
  std::span<const SimpleFunction* const> functions,
  std::span<const ArgumentType> arguments) {
  for (const auto& argument : arguments) {
    if (argument.name.empty() ||
        absl::c_any_of(functions, [&](const SimpleFunction* function) {
          return TakesName(function->GetSignature(), argument.name);
        })) {
      continue;
    }
    auto hint = ClosestParameter(functions, argument.name);
    if (!hint.empty()) {
      return hint;
    }
  }
  return {};
}

}  // namespace

ArgumentType ArgumentTypeOf(std::string_view name, const LogicalType& type,
                            const Value& constant) {
  static const LogicalType kText{LogicalTypeId::STRING_LITERAL};
  if (type == LogicalType::VARCHAR && StringType::GetCollation(type).empty()) {
    return {.name = name, .type = &kText, .untyped = &constant};
  }
  const bool is_integer = type.IsIntegral() && !constant.IsNull();
  return {
    .name = name,
    .type = &type,
    .integer = is_integer ? &constant : nullptr,
    .untyped = type.id() == LogicalTypeId::SQLNULL ? &constant : nullptr,
  };
}

ArgumentType ArgumentTypeOf(std::string_view name, const Expression& argument) {
  const auto& type = argument.GetReturnType();
  return argument.GetExpressionClass() == ExpressionClass::BOUND_CONSTANT
           ? ArgumentTypeOf(
               name, type,
               downCast<BoundConstantExpression>(argument).GetValue())
           : ArgumentType{.name = name, .type = &type};
}

ArgumentTypes ArgumentTypesOf(std::span<const LogicalType> types) {
  ArgumentTypes arguments;
  arguments.reserve(types.size());
  for (const auto& type : types) {
    arguments.push_back({.name = {}, .type = &type});
  }
  return arguments;
}

LogicalType ToLogicalType(const ArgumentType& argument) {
  return argument.integer ? LogicalType::INTEGER_LITERAL(*argument.integer)
                          : *argument.type;
}

CallTypes ToCallTypes(std::span<const ArgumentType> arguments) {
  CallTypes types;
  for (const auto& argument : arguments) {
    if (argument.name.empty()) {
      types.positional.push_back(ToLogicalType(argument));
    } else {
      types.named.emplace_back(argument.name, ToLogicalType(argument));
    }
  }
  return types;
}

bool HasNamedType(std::span<const ArgumentType> arguments) {
  return absl::c_any_of(arguments, [](const ArgumentType& argument) {
    return HoldsNamedType(*argument.type);
  });
}

bool HasUnknownPosition(std::span<const ArgumentType> arguments) {
  return absl::c_any_of(arguments, [](const ArgumentType& argument) {
    return argument.name.empty() && argument.type->IsUnknown();
  });
}

bool HasUntypedBesideTyped(std::span<const ArgumentType> arguments) {
  bool typed = false;
  bool untyped = false;
  for (const auto& argument : arguments) {
    if (!argument.name.empty()) {
      break;
    }
    (argument.untyped ? untyped : typed) = true;
    if (typed && untyped) {
      return true;
    }
  }
  return false;
}

bool ReadsAs(ClientContext& context, const Value& constant,
             const LogicalType& type) {
  if (constant.IsNull() || type.id() == LogicalTypeId::VARCHAR ||
      !type.IsComplete()) {
    return true;
  }
  const bool any_size =
    type.id() == LogicalTypeId::ARRAY && ArrayType::IsAnySize(type);
  return constant
    .TryCastAs(context, any_size ? ArrayType::ConvertToList(type) : type)
    .has_value();
}

bool ReadsConstants(ClientContext& context, const FunctionSignature& signature,
                    std::span<const ArgumentType> arguments) {
  for (idx_t i = 0; i < arguments.size() && arguments[i].name.empty(); ++i) {
    const auto* constant = arguments[i].untyped;
    if (constant && !ReadsAs(context, *constant, TypeAt(signature, i))) {
      return false;
    }
  }
  return true;
}

idx_t OverloadCost(const FunctionSignature& signature,
                   std::span<const ArgumentType> arguments) {
  const auto& parameters = signature.GetParameters();
  const auto* args = signature.GetArgs();
  const auto* kwargs = signature.GetKwargs();
  const auto places = signature.GetPositionalParameterCount();
  const auto positional = PositionalCount(arguments);
  const auto named = arguments.subspan(positional);
  if ((positional > places && !args) ||
      (arguments.size() > parameters.size() && !args && !kwargs) ||
      !IsInScope(signature, arguments)) {
    return kNoMatch;
  }
  for (idx_t i = std::min(positional, places); i < parameters.size(); ++i) {
    const auto& parameter = parameters[i];
    if (!parameter.IsVariadic() && !parameter.HasDefaultValue() &&
        !(parameter.AcceptsName() &&
          absl::c_any_of(named, [&](const ArgumentType& argument) {
            return argument.name == parameter.GetName();
          }))) {
      return kNoMatch;
    }
  }

  idx_t cost = 0;
  bool has_unknown = false;
  for (idx_t i = 0; i < positional; ++i) {
    if (arguments[i].type->IsUnknown()) {
      has_unknown = true;
      continue;
    }
    const auto cast =
      CastCost(arguments[i], (i < places ? parameters[i] : *args).GetType());
    if (cast < 0) {
      return kNoMatch;
    }
    cost += static_cast<idx_t>(cast);
  }
  for (const auto& argument : named) {
    const auto index = signature.GetParameterIndexByName(argument.name);
    if (!index.IsValid() && !kwargs) {
      return kNoMatch;
    }
    const auto& parameter =
      index.IsValid() ? parameters[index.GetIndex()] : *kwargs;
    if (parameter.AcceptsPosition() && index.GetIndex() < positional) {
      continue;
    }
    const auto cast = CastCost(argument, parameter.GetType());
    if (cast < 0) {
      return kNoMatch;
    }
    cost += static_cast<idx_t>(cast);
  }
  return has_unknown ? 0 : cost;
}

idx_t ChooseForParameters(std::span<const FunctionSignature* const> cheapest,
                          std::span<const ArgumentType> arguments,
                          bool infer_parameters) {
  const auto chosen =
    infer_parameters ? InferAndChoose(cheapest, arguments) : optional_idx{};
  if (!chosen.IsValid()) {
    throw ParameterNotResolvedException();
  }
  return chosen.GetIndex();
}

optional_idx ChooseSameType(ClientContext& context,
                            std::span<const SimpleFunction* const> functions,
                            std::span<const ArgumentType> arguments) {
  const auto shared = SharedType(WithoutConstants(arguments));
  if (!shared.IsValid() || shared.id() == LogicalTypeId::DECIMAL ||
      HoldsNamedType(shared) ||
      PositionalCount(arguments) != arguments.size()) {
    return {};
  }
  for (uint32_t i = 0; i < functions.size(); ++i) {
    const auto& signature = functions[i]->GetSignature();
    if (OverloadCost(signature, arguments) != kNoMatch &&
        absl::c_all_of(std::views::iota(size_t{0}, arguments.size()),
                       [&](size_t position) {
                         return TypeAt(signature, position) == shared;
                       }) &&
        ReadsConstants(context, signature, arguments)) {
      return i;
    }
  }
  return {};
}

optional_idx ChooseForConstants(
  ClientContext& context, std::span<const SimpleFunction* const> functions,
  std::span<const ArgumentType> arguments) {
  auto [readable, indexes] =
    Fitting(functions, arguments, [&](const FunctionSignature& signature) {
      return ReadsConstants(context, signature, arguments);
    });
  if (readable.empty()) {
    return {};
  }
  auto chosen = OnlyCheapest(readable, arguments);
  if (!chosen.IsValid()) {
    KeepBestForTyped(arguments, readable, indexes);
    KeepPreferred(arguments, readable, indexes);
    chosen = readable.size() == 1
               ? optional_idx{0}
               : InferAndChoose(readable, WithoutConstants(arguments));
  }
  return chosen.IsValid() ? optional_idx{indexes[chosen.GetIndex()]} : chosen;
}

optional_idx ChoosePreferred(std::span<const SimpleFunction* const> functions,
                             std::span<const ArgumentType> arguments) {
  auto [signatures, indexes] = Fitting(
    functions, arguments, [](const FunctionSignature&) { return true; });
  KeepPreferred(arguments, signatures, indexes);
  return indexes.size() == 1 ? optional_idx{indexes.front()} : optional_idx{};
}

ErrorData OverloadError(const Identifier& name,
                        std::span<const SimpleFunction* const> functions,
                        std::span<const ArgumentType> arguments,
                        std::span<const uint32_t> cheapest) {
  const auto types = ToCallTypes(arguments);
  if (cheapest.empty()) {
    std::vector<std::string> candidates;
    for (const auto* function : functions) {
      if (IsInScope(function->GetSignature(), arguments)) {
        candidates.push_back(function->ToString());
      }
    }
    return BinderException::NoMatchingFunction(
      name, types.positional, types.named, candidates,
      UnknownParameterHint(functions, arguments));
  }
  auto text = absl::StrCat(
    "Could not choose a best candidate function for the function call \"",
    Function::CallToString(name, types.positional, types.named),
    "\". In order to select one, please add explicit type "
    "casts.\n\tCandidate functions:\n");
  const auto add = [&](uint32_t index) {
    absl::StrAppend(&text, "\t", functions[index]->ToString(), "\n");
  };
  absl::c_for_each(cheapest.subspan(1), add);
  add(cheapest.front());
  return BinderException(
    Exception::InitializeExtraInfo("AMBIGUOUS_FUNCTION", QueryLocation()),
    text);
}

void ThrowUnknownParameter(const Identifier& name,
                           std::span<const SimpleFunction* const> functions,
                           const Identifier& argument, QueryLocation location) {
  absl::btree_map<std::string_view, const LogicalType*> parameters;
  for (const auto* function : functions) {
    for (const auto& parameter : function->GetSignature().GetParameters()) {
      if (parameter.HasDefaultValue()) {
        parameters.insert_or_assign(parameter.GetName(), &parameter.GetType());
      }
    }
  }
  const auto closest = ClosestParameter(functions, argument);
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_UNDEFINED_FUNCTION),
    ERR_MSG("Invalid named parameter \"", argument, "\" for function ", name,
            "\n", closest, closest.empty() ? "" : "\n",
            parameters.empty()
              ? "Function does not accept any named parameters."
              : absl::StrCat("Candidates:\n",
                             absl::StrJoin(
                               parameters, "",
                               [](std::string* out, const auto& each) {
                                 absl::StrAppend(out, "    ", each.first, " ",
                                                 each.second->ToString(), "\n");
                               }))),
    CURSOR_POS(location.CursorPosition()));
}

NamedPlaces::NamedPlaces(const FunctionSignature& signature, idx_t positional,
                         idx_t named)
  : _signature{signature},
    _positional{std::min(positional, signature.GetPositionalParameterCount())} {
  _names.reserve(named);
}

NamedPlace NamedPlaces::Take(std::string_view name) {
  NamedPlace place{.parameter = _signature.GetParameterIndexByName(name)};
  if (const auto* options = _signature.GetTypedKwargs();
      options && !place.parameter.IsValid()) {
    place.option = options->Find(name);
  }
  if (!_names.insert(place.option ? std::string_view{place.option->name} : name)
         .second) {
    place.conflict = NameConflict::GivenTwice;
  } else if (place.parameter.IsValid() &&
             place.parameter.GetIndex() < _positional) {
    place.conflict = NameConflict::GivenByPosition;
  }
  return place;
}

}  // namespace duckdb
