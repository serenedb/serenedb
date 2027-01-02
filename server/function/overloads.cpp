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
#include <string>

#include "iresearch/types/cast/function_set.hpp"
#include "iresearch/types/cast/rules.hpp"
#include "iresearch/types/type_visitor.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/string/util.hpp"
#include "server/function/types/geometric.hpp"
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

bool HasOwnOverloads(const LogicalType& type) {
  return type.IsNamed() || GeoType::IsGeo(type) ||
         (type.id() == LogicalTypeId::LIST &&
          HasOwnOverloads(ListType::GetChildType(type)));
}

bool IsShapeOrBox(const LogicalType& type) {
  const auto box = irs::pg::GeometricOf(type);
  return GeoType::IsGeo(type) || box == irs::pg::Geometric::Box2d ||
         box == irs::pg::Geometric::Box3d;
}

bool MayHoldAnyShape(const ArgumentType& argument) {
  const auto& type = *argument.type;
  return type.IsJSONType() ||
         (type.id() == LogicalTypeId::BLOB && !type.IsNamed());
}

int64_t CastCost(const ArgumentType& argument, const LogicalType& to,
                 bool prefers_plane) {
  if (argument.integer) {
    return CastRules::ImplicitCastOfInteger(*argument.integer, to);
  }
  const auto& type = *argument.type;
  const bool is_written = type.id() == LogicalTypeId::STRING_LITERAL;
  const bool is_text = type.id() == LogicalTypeId::VARCHAR && !type.IsNamed();
  const bool may_hold_shape = is_text || MayHoldAnyShape(argument);
  if ((may_hold_shape || (is_written && !prefers_plane)) &&
      GeoType::IsGeo(to)) {
    constexpr int64_t kReadShape = 1000;
    return kReadShape +
           (prefers_plane && to.id() == LogicalTypeId::GEOGRAPHY ? 1 : 0);
  }
  if (may_hold_shape && IsShapeOrBox(to)) {
    return -1;
  }
  return CastFunctionSet::Get().ImplicitCastCost(type, to);
}

bool HasParameterOf(const FunctionSignature& signature,
                    const LogicalType& argument) {
  const auto plain = argument.Base();
  if (!HasOwnOverloads(plain)) {
    return false;
  }
  const auto& parameters = signature.GetParameters();
  if (GeoType::IsGeo(plain) &&
      absl::c_any_of(parameters, [](const FunctionParameter& parameter) {
        return parameter.GetType().IsNamed();
      })) {
    return false;
  }
  return absl::c_any_of(parameters, [&](const FunctionParameter& parameter) {
    const auto& type = parameter.GetType();
    const bool takes_shapes = GeoType::IsGeo(type);
    const bool may_convert =
      takes_shapes
        ? plain.IsNamed()
        : type.IsNamed() && (!plain.IsNamed() || plain.id() == type.id());
    return type == plain || (takes_shapes && type.id() == plain.id()) ||
           (may_convert &&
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

ArgumentTypes ForgetUntyped(std::span<const ArgumentType> arguments) {
  static const LogicalType kUnknown{LogicalTypeId::UNKNOWN};
  ArgumentTypes known{arguments.begin(), arguments.end()};
  for (auto& argument : known) {
    if (argument.untyped) {
      argument.type = &kUnknown;
    }
  }
  return known;
}

OverloadIndexes BestForKnown(
  std::span<const FunctionSignature* const> signatures,
  std::span<const ArgumentType> arguments) {
  const auto known = ForgetUntyped(arguments);
  OverloadIndexes best;
  auto lowest = kNoMatch;
  for (uint32_t i = 0; i < signatures.size(); ++i) {
    const auto cost = CostOfKnown(*signatures[i], known);
    if (cost == kNoMatch || cost > lowest) {
      continue;
    }
    if (cost < lowest) {
      lowest = cost;
      best.clear();
    }
    best.push_back(i);
  }
  return best;
}

optional_idx ChooseByAssumption(
  std::span<const FunctionSignature* const> signatures,
  std::span<const ArgumentType> arguments, Inference inference) {
  const auto positional = PositionalCount(arguments);
  const auto shared = SharedType(arguments.first(positional));
  const auto choose_by_shared = [&] {
    return shared.IsValid()
             ? OnlyCheapest(signatures, AssumeType(arguments, shared))
             : optional_idx{};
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

optional_idx InferAndChoose(std::span<const FunctionSignature* const> readable,
                            std::span<const ArgumentType> arguments,
                            Inference inference) {
  const auto best = BestForKnown(readable, arguments);
  if (best.size() < 2) {
    return best.empty() ? optional_idx{} : optional_idx{best.front()};
  }
  absl::InlinedVector<const FunctionSignature*, 8> signatures;
  for (const auto i : best) {
    signatures.push_back(readable[i]);
  }
  const auto chosen = ChooseByAssumption(signatures, arguments, inference);
  return chosen.IsValid() ? optional_idx{best[chosen.GetIndex()]} : chosen;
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

irs::pg::SqlErrorData NoMatchingFunction(
  const Identifier& name, const CallTypes& types,
  std::span<const std::string> candidates, std::string_view hint) {
  return SQL_ERROR_DATA(
    ERR_CODE(ERRCODE_UNDEFINED_FUNCTION),
    ERR_MSG(
      "No function matches the given name and argument types '",
      Function::CallToString(name, types.positional, types.named),
      "'. You might need to add explicit type casts.\n\tCandidate functions:\n",
      absl::StrJoin(candidates, "",
                    [](std::string* out, const std::string& candidate) {
                      absl::StrAppend(out, "\t", candidate, "\n");
                    }),
      hint.empty() ? "" : "\n", hint));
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

bool HaveOwnOverloads(std::span<const ArgumentType> arguments) {
  return absl::c_any_of(arguments, [](const ArgumentType& argument) {
    return HasOwnOverloads(*argument.type);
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

bool MisreadsShape(ClientContext& context, const FunctionSignature& signature,
                   std::span<const ArgumentType> arguments) {
  for (idx_t i = 0; i < arguments.size() && arguments[i].name.empty(); ++i) {
    const auto* constant = arguments[i].untyped;
    if (constant) {
      const auto& type = TypeAt(signature, i);
      if (IsShapeOrBox(type) && !ReadsAs(context, *constant, type)) {
        return true;
      }
    }
  }
  return false;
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

ArgumentTypes AssumeType(std::span<const ArgumentType> arguments,
                         const LogicalType& type) {
  ArgumentTypes assumed{arguments.begin(), arguments.end()};
  if (type.IsValid()) {
    for (auto& argument : assumed) {
      if (argument.name.empty() && argument.type->IsUnknown()) {
        argument.type = &type;
      }
    }
  }
  return assumed;
}

idx_t CostOfKnown(const FunctionSignature& signature,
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

  const bool prefers_plane = absl::c_none_of(arguments, MayHoldAnyShape);
  idx_t cost = 0;
  for (idx_t i = 0; i < positional; ++i) {
    if (arguments[i].type->IsUnknown()) {
      continue;
    }
    const auto cast =
      CastCost(arguments[i], (i < places ? parameters[i] : *args).GetType(),
               prefers_plane);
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
    const auto cast = CastCost(argument, parameter.GetType(), prefers_plane);
    if (cast < 0) {
      return kNoMatch;
    }
    cost += static_cast<idx_t>(cast);
  }
  return cost;
}

idx_t OverloadCost(const FunctionSignature& signature,
                   std::span<const ArgumentType> arguments) {
  const auto cost = CostOfKnown(signature, arguments);
  return cost != kNoMatch && HasUnknownPosition(arguments) ? 0 : cost;
}

idx_t ChooseForParameters(std::span<const FunctionSignature* const> cheapest,
                          std::span<const ArgumentType> arguments,
                          Inference inference) {
  const auto chosen = inference == Inference::None
                        ? optional_idx{}
                        : InferAndChoose(cheapest, arguments, inference);
  if (!chosen.IsValid()) {
    throw irs::ParameterNotResolved{};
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
      !HasOwnOverloads(shared) && positional == arguments.size()) {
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
  const bool prefers_plane = absl::c_none_of(arguments, MayHoldAnyShape);
  keep_lowest([&](const FunctionSignature& signature) {
    idx_t cost = 0;
    for (idx_t i = 0; i < positional; ++i) {
      if (!typed[i].type->IsUnknown()) {
        cost += static_cast<idx_t>(
          CastCost(typed[i], TypeAt(signature, i), prefers_plane));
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
  if (left.size() > 1 && only_constants) {
    std::erase_if(left, [&](uint32_t version) {
      return MisreadsShape(context, signature_at(version), arguments);
    });
  }
  return left.size() == 1 ? optional_idx{left.front()} : optional_idx{};
}

irs::pg::SqlErrorData OverloadError(
  const Identifier& name, std::span<const SimpleFunction* const> functions,
  std::span<const ArgumentType> arguments, std::span<const uint32_t> cheapest) {
  const auto types = ToCallTypes(arguments);
  if (cheapest.empty()) {
    std::vector<std::string> candidates;
    for (const auto* function : functions) {
      if (IsInScope(function->GetSignature(), arguments)) {
        candidates.push_back(function->ToString());
      }
    }
    return NoMatchingFunction(name, types, candidates,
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
  return SQL_ERROR_DATA(ERR_CODE(ERRCODE_AMBIGUOUS_FUNCTION), ERR_MSG(text));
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
    CURSOR_POS(location));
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
