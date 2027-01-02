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

#include "server/function/overloads.hpp"

#include <absl/algorithm/container.h>
#include <absl/container/btree_map.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include <algorithm>
#include <functional>
#include <iterator>
#include <string>

#include "iresearch/types/cast/function_set.hpp"
#include "iresearch/types/cast/rules.hpp"
#include "iresearch/types/type_visitor.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/string/util.hpp"
#include "server/planner/expression/constant.hpp"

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

LogicalTypeId PreferredType(const LogicalType& type) {
  return type.IsNumeric()    ? LogicalTypeId::DOUBLE
         : type.IsTemporal() ? LogicalTypeId::TIMESTAMP_TZ
                             : LogicalTypeId::INVALID;
}

bool TakeAlike(std::span<const FunctionSignature* const> signatures,
               idx_t position) {
  const auto& type = TypeAt(*signatures.front(), position);
  return absl::c_all_of(signatures, [&](const FunctionSignature* signature) {
    return TypeAt(*signature, position) == type;
  });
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
  if (TakeAlike(signatures, position)) {
    const auto& type = TypeAt(*signatures.front(), position);
    return type.id() != LogicalTypeId::ANY && !type.IsTemplated() ? &type
                                                                  : nullptr;
  }
  const auto preferred = PreferredType(TypeAt(*signatures.front(), position));
  const LogicalType* chosen = nullptr;
  for (const auto* signature : signatures) {
    const auto& type = TypeAt(*signature, position);
    if (PreferredType(type) != preferred) {
      return nullptr;
    }
    if (type.id() == preferred) {
      chosen = &type;
    }
  }
  return chosen;
}

bool KnownTypesDecide(std::span<const FunctionSignature* const> signatures,
                      std::span<const ArgumentType> arguments) {
  for (idx_t i = 0; i < arguments.size(); ++i) {
    if (!arguments[i].type->IsUnknown() && !TakeAlike(signatures, i)) {
      return true;
    }
  }
  return false;
}

optional_idx InferAndChoose(
  std::span<const FunctionSignature* const> signatures,
  std::span<const ArgumentType> arguments, Inference inference) {
  const auto positional = PositionalCount(arguments);
  const auto shared = SharedType(arguments.first(positional));
  const auto choose_by_shared = [&]() -> optional_idx {
    if (!shared.IsValid()) {
      return {};
    }
    ArgumentTypes assumed{arguments.begin(), arguments.end()};
    for (auto& argument : assumed) {
      if (argument.name.empty() && argument.type->IsUnknown()) {
        argument.type = &shared;
      }
    }
    return OnlyCheapest(signatures, assumed);
  };
  const bool shared_first =
    inference == Inference::Operator ||
    KnownTypesDecide(signatures, arguments.first(positional));
  if (shared_first) {
    if (const auto chosen = choose_by_shared(); chosen.IsValid()) {
      return chosen;
    }
  }
  ArgumentTypes assumed{arguments.begin(), arguments.end()};
  for (idx_t i = 0; i < positional; ++i) {
    if (!arguments[i].type->IsUnknown()) {
      continue;
    }
    assumed[i].type = AgreedType(signatures, i);
    if (!assumed[i].type) {
      return shared_first ? optional_idx{} : choose_by_shared();
    }
  }
  return OnlyCheapest(signatures, assumed);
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
  return StringUtil::DidYouMean(StringUtil::TopNJaroWinkler(names, name, 1));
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

bool TakesOneOf(const FunctionSignature& signature,
                std::span<const ArgumentType> arguments) {
  const auto count = signature.GetPositionalParameterCount();
  idx_t position = 0;
  return absl::c_any_of(arguments, [&](const ArgumentType& argument) {
    if (!argument.name.empty()) {
      return false;
    }
    const auto at = position++;
    if ((at >= count && !signature.GetArgs()) || argument.type->IsUnknown()) {
      return false;
    }
    const auto taken = TypeAt(signature, at).id();
    return taken == LogicalTypeId::ANY || taken == LogicalTypeId::TEMPLATE ||
           taken == LogicalType::NormalizeType(*argument.type).id();
  });
}

std::string CandidateList(std::span<const SimpleFunction* const> candidates) {
  return absl::StrCat(
    "Candidate functions:",
    absl::StrJoin(candidates, "",
                  [](std::string* out, const SimpleFunction* candidate) {
                    absl::StrAppend(out, "\n\t", candidate->ToString());
                  }));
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
  const auto* value = BoundConstantExpression::TryGet(argument);
  return value ? ArgumentTypeOf(name, type, *value)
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
  if (TypeVisitor::Contains(type, LogicalTypeId::SQLNULL)) {
    return false;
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
                          Inference inference) {
  const auto chosen = inference == Inference::None
                        ? optional_idx{}
                        : InferAndChoose(cheapest, arguments, inference);
  if (!chosen.IsValid()) {
    LogicalType::ThrowUnresolved();
  }
  return chosen.GetIndex();
}

optional_idx ChooseForConstants(ClientContext& context, uint32_t count,
                                SignatureAt signature_at,
                                std::span<const ArgumentType> arguments,
                                std::span<const uint32_t> cheapest) {
  static const LogicalType kUnknown{LogicalTypeId::UNKNOWN};
  const auto positional = PositionalCount(arguments);
  ArgumentTypes typed{arguments.begin(), arguments.end()};
  OverloadIndexes constants;
  for (uint32_t i = 0; i < positional; ++i) {
    if (arguments[i].untyped) {
      typed[i].type = &kUnknown;
      constants.push_back(i);
    }
  }
  const auto shared = SharedType(std::span{typed}.first(positional));
  const bool only_constants = constants.size() == positional;
  const auto fits = [&](uint32_t version) {
    const auto& signature = signature_at(version);
    return OverloadCost(signature, arguments) != kNoMatch &&
           (only_constants || ReadsConstants(context, signature, arguments));
  };

  if (shared.IsValid() && shared.id() != LogicalTypeId::DECIMAL &&
      !HoldsNamedType(shared) && positional == arguments.size()) {
    const auto takes_only_shared = [&](const FunctionSignature& signature) {
      if (positional > signature.GetPositionalParameterCount() &&
          !signature.GetArgs()) {
        return false;
      }
      for (idx_t i = 0; i < positional; ++i) {
        if (TypeAt(signature, i) != shared) {
          return false;
        }
      }
      return true;
    };
    for (uint32_t version = 0; version < count; ++version) {
      if (takes_only_shared(signature_at(version)) && fits(version)) {
        return version;
      }
    }
  }
  if (cheapest.size() == 1 &&
      ReadsConstants(context, signature_at(cheapest.front()), arguments)) {
    return cheapest.front();
  }

  std::vector<uint32_t> left;
  for (uint32_t version = 0; version < count; ++version) {
    if (fits(version)) {
      left.push_back(version);
    }
  }
  const auto keep_lowest = [&](auto&& measure) {
    std::vector<idx_t> measures;
    for (const auto version : left) {
      measures.push_back(measure(signature_at(version)));
    }
    const auto lowest = absl::c_min_element(measures);
    std::erase_if(left, [&, i = size_t{0}](uint32_t) mutable {
      return measures[i++] != *lowest;
    });
  };
  if (!only_constants) {
    keep_lowest([&](const FunctionSignature& signature) {
      return OverloadCost(signature, arguments);
    });
  }
  keep_lowest([&](const FunctionSignature& signature) {
    idx_t cost = 0;
    for (idx_t i = 0; i < positional; ++i) {
      if (!typed[i].type->IsUnknown()) {
        cost += static_cast<idx_t>(CastCost(typed[i], TypeAt(signature, i)));
      }
    }
    return cost;
  });
  for (const auto i : constants) {
    if (absl::c_all_of(left, [&](uint32_t version) {
          return TypeAt(signature_at(version), i).IsNumeric();
        })) {
      keep_lowest([&](const FunctionSignature& signature) {
        return TypeAt(signature, i).id() != LogicalTypeId::DOUBLE;
      });
    }
  }
  if (shared.IsValid()) {
    for (const auto i : constants) {
      typed[i].type = &shared;
    }
    keep_lowest([&](const FunctionSignature& signature) {
      return OverloadCost(signature, typed);
    });
  }
  for (const auto i : constants) {
    keep_lowest([&](const FunctionSignature& signature) -> idx_t {
      const auto& type = TypeAt(signature, i);
      return type == LogicalType::VARCHAR ? 0 : IsTextOrList(type) ? 1 : 2;
    });
  }
  return left.size() == 1 ? optional_idx{left.front()} : optional_idx{};
}

irs::pg::SqlErrorData OverloadError(
  const Identifier& name, std::span<const SimpleFunction* const> functions,
  std::span<const ArgumentType> arguments, std::span<const uint32_t> cheapest) {
  const auto types = ToCallTypes(arguments);
  const auto call = Function::CallToString(name, types.positional, types.named);
  std::vector<const SimpleFunction*> candidates;
  if (!cheapest.empty()) {
    for (const auto index : cheapest) {
      candidates.push_back(functions[index]);
    }
    return SQL_ERROR_DATA(
      ERR_CODE(ERRCODE_AMBIGUOUS_FUNCTION),
      ERR_MSG("Could not choose a best candidate function for the function "
              "call \"",
              call, "\""),
      ERR_DETAIL(CandidateList(candidates)),
      ERR_HINT("In order to select one, please add explicit type casts."));
  }
  absl::c_copy_if(functions, std::back_inserter(candidates),
                  [&](const SimpleFunction* function) {
                    return IsInScope(function->GetSignature(), arguments);
                  });
  const auto takes_one = [&](const SimpleFunction* function) {
    return TakesOneOf(function->GetSignature(), arguments);
  };
  if (absl::c_any_of(candidates, takes_one)) {
    std::erase_if(candidates, std::not_fn(takes_one));
  }
  const auto hint = UnknownParameterHint(functions, arguments);
  return SQL_ERROR_DATA(
    ERR_CODE(ERRCODE_UNDEFINED_FUNCTION),
    ERR_MSG("No function matches the given name and argument types '", call,
            "'"),
    ERR_DETAIL(candidates.empty() ? std::string{} : CandidateList(candidates)),
    ERR_HINT("You might need to add explicit type casts.",
             hint.empty() ? "" : " ", hint));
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
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_UNDEFINED_FUNCTION),
    ERR_MSG("Invalid named parameter \"", argument, "\" for function ", name),
    ERR_DETAIL(
      parameters.empty()
        ? "Function does not accept any named parameters."
        : absl::StrCat("Candidates:",
                       absl::StrJoin(parameters, "",
                                     [](std::string* out, const auto& each) {
                                       absl::StrAppend(out, "\n\t", each.first,
                                                       " ",
                                                       each.second->ToString());
                                     }))),
    ERR_HINT(ClosestParameter(functions, argument)), CURSOR_POS(location));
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
