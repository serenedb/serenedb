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

#include "server/planner/routine.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>

#include <functional>
#include <limits>
#include <optional>
#include <utility>

#include "iresearch/types/cast/function_set.hpp"
#include "iresearch/types/name/quoting.hpp"
#include "iresearch/types/type_visitor.hpp"
#include "server/catalog/definition/print.hpp"
#include "server/catalog/rights/rights.hpp"
#include "server/catalog/types/builtin.hpp"
#include "server/catalog/types/mapping.hpp"
#include "server/function/binder.hpp"
#include "server/function/builtin/types.hpp"
#include "server/function/type_constructor.hpp"
#include "server/parser/expression/cast.hpp"
#include "server/planner/binder.hpp"
#include "server/planner/expression/cast.hpp"
#include "server/planner/expression_binder.hpp"

namespace duckdb {
namespace {

namespace catalog = sdb::catalog;

constexpr idx_t kUntypedCost = 1000000;
constexpr char kTextCategory = 'S';

struct Argument {
  std::unique_ptr<ParsedExpression> expression;
  std::unique_ptr<Expression> bound;
};

struct ListedType {
  bool HasType() const noexcept { return type.id() != LogicalTypeId::INVALID; }

  LogicalType type;
  char category = 0;
  bool preferred = false;
};

using ListedTypes = absl::InlinedVector<ListedType, 4>;

struct Candidate {
  const catalog::Object* function = nullptr;
  catalog::ArgumentPlaces places;
  ListedTypes types;
  idx_t cost = 0;
};

using Candidates = absl::InlinedVector<Candidate, 2>;

ListedType ListedTypeOf(const LogicalType& type) {
  const auto* row = irs::pg::FindBaseType(irs::pg::CatalogTypeOid(type.Base()));
  const char category = [&] {
    if (row) {
      return row->category;
    }
    switch (type.id()) {
      case LogicalTypeId::ENUM:
        return 'E';
      case LogicalTypeId::STRUCT:
        return 'C';
      case LogicalTypeId::LIST:
      case LogicalTypeId::ARRAY:
        return 'A';
      default:
        return 'U';
    }
  }();
  return {
    .type = WithoutModifiers(type),
    .category = category,
    .preferred = row && row->preferred && !type.HasBase(),
  };
}

bool HasNoType(const LogicalType& type) noexcept {
  return type.id() == LogicalTypeId::UNKNOWN ||
         type.id() == LogicalTypeId::SQLNULL ||
         type.id() == LogicalTypeId::STRING_LITERAL;
}

template<typename Key>
void KeepLowest(Candidates& candidates, const Key& key) {
  auto lowest = std::numeric_limits<size_t>::max();
  for (const auto& candidate : candidates) {
    lowest = std::min<size_t>(lowest, key(candidate));
  }
  absl::erase_if(candidates, [&](const Candidate& candidate) {
    return key(candidate) != lowest;
  });
}

void KeepAsPostgres(CastFunctionSet& casts, std::span<const LogicalType> types,
                    Candidates& candidates) {
  ListedTypes given(types.size());
  for (size_t i = 0; i < types.size(); ++i) {
    const auto& type = types[i];
    if (!HasNoType(type)) {
      given[i] = ListedTypeOf(type.id() == LogicalTypeId::INTEGER_LITERAL
                                ? IntegerLiteral::GetType(type)
                                : type.Base());
    }
  }
  for (auto& candidate : candidates) {
    const auto& parameters =
      candidate.function->As<catalog::FunctionDefinition>().parameters;
    candidate.types.resize(types.size());
    for (size_t i = 0; i < parameters.size(); ++i) {
      if (candidate.places[i] != catalog::kOmittedArgument &&
          parameters[i].type) {
        candidate.types[candidate.places[i]] =
          ListedTypeOf(*parameters[i].type);
      }
    }
  }
  const auto count = [&](const Candidate& candidate, const auto& counts) {
    size_t result = 0;
    for (size_t i = 0; i < given.size(); ++i) {
      result += counts(given[i], candidate.types[i]) ? 1 : 0;
    }
    return result;
  };
  const auto is_converted = [](const ListedType& from, const ListedType& to) {
    return from.HasType() && from.type != to.type;
  };
  KeepLowest(candidates, [&](const Candidate& candidate) {
    return count(candidate, is_converted);
  });
  KeepLowest(candidates, [&](const Candidate& candidate) {
    return count(candidate, [&](const ListedType& from, const ListedType& to) {
      return is_converted(from, to) &&
             !(to.preferred && to.category == from.category);
    });
  });
  if (candidates.size() == 1 || absl::c_none_of(types, HasNoType)) {
    return;
  }

  bool agree = true;
  for (size_t i = 0; i < given.size(); ++i) {
    if (given[i].HasType()) {
      continue;
    }
    const auto any_of = [&](char category, bool preferred) {
      return absl::c_any_of(candidates, [&](const Candidate& candidate) {
        const auto& type = candidate.types[i];
        return type.category == category && (type.preferred || !preferred);
      });
    };
    auto& wanted = given[i];
    wanted.category = any_of(kTextCategory, false)
                        ? kTextCategory
                        : candidates.front().types[i].category;
    wanted.preferred = any_of(wanted.category, true);
    agree =
      agree && (wanted.category == kTextCategory ||
                absl::c_all_of(candidates, [&](const Candidate& candidate) {
                  return candidate.types[i].category == wanted.category;
                }));
  }
  const auto keep_if_any = [&](const auto& takes) {
    const auto fits = [&](const Candidate& candidate) {
      return count(candidate,
                   [&](const ListedType& from, const ListedType& to) {
                     return !from.HasType() && !takes(from, to);
                   }) == 0;
    };
    if (absl::c_any_of(candidates, fits)) {
      absl::erase_if(candidates, std::not_fn(fits));
    }
  };
  if (agree) {
    keep_if_any([](const ListedType& from, const ListedType& to) {
      return to.category == from.category && (to.preferred || !from.preferred);
    });
  }
  const auto known = absl::c_find_if(
    given, [](const ListedType& type) { return type.HasType(); });
  if (known != given.end() &&
      absl::c_all_of(given, [&](const ListedType& type) {
        return !type.HasType() || type.type == known->type;
      })) {
    keep_if_any([&](const ListedType&, const ListedType& to) {
      return to.HasType() && casts.ImplicitCastCost(known->type, to.type) >= 0;
    });
  }
}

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

Candidates CandidatesOf(std::span<const catalog::Object* const> overloads,
                        const catalog::ArgumentNames& written,
                        std::span<const LogicalType> types) {
  auto& casts = CastFunctionSet::Get();
  Candidates candidates;
  for (const auto* function : overloads) {
    if (!candidates.empty() &&
        candidates.back().function->header.parent != function->header.parent &&
        absl::c_all_of(candidates, [](const Candidate& candidate) {
          return candidate.cost >= kUntypedCost;
        })) {
      break;
    }
    const auto& definition = function->As<catalog::FunctionDefinition>();
    auto places = catalog::PlacesOf(definition, written);
    const auto cost =
      places ? CostOf(casts, definition, *places, types) : optional_idx{};
    if (cost.IsValid()) {
      candidates.push_back({
        .function = function,
        .places = std::move(*places),
        .cost = cost.GetIndex(),
      });
    }
  }
  if (candidates.size() < 2) {
    return candidates;
  }
  KeepLowest(candidates, [](const Candidate& candidate) {
    return candidate.cost / kUntypedCost;
  });
  const bool fits_as_written =
    absl::c_none_of(types, HasNoType) &&
    absl::c_any_of(candidates, [](const Candidate& candidate) {
      return candidate.cost == 0;
    });
  if (!fits_as_written) {
    KeepAsPostgres(casts, types, candidates);
  }
  KeepLowest(candidates,
             [](const Candidate& candidate) { return candidate.cost; });
  const auto schema = candidates.front().function->header.parent;
  absl::erase_if(candidates, [&](const Candidate& candidate) {
    return candidate.function->header.parent != schema;
  });
  return candidates;
}

std::string_view KindOf(const catalog::Object& routine) {
  const auto& definition = routine.As<catalog::FunctionDefinition>();
  if (definition.type == catalog::FunctionDefinition::Type::Procedure) {
    return "Procedure";
  }
  return IsMacro(definition) && !catalog::IsBuiltin(routine.header.oid)
           ? "Macro"
           : "Function";
}

[[noreturn]] void ThrowNoSingleMatch(
  Binder& binder, const FunctionExpression& call,
  std::span<const catalog::Object* const> overloads,
  std::span<const Candidate> matches) {
  const bool none = matches.empty();
  catalog::Functions listed;
  if (none) {
    listed.assign(overloads.begin(), overloads.end());
  }
  for (const auto& match : matches) {
    listed.push_back(match.function);
  }
  const auto& view = binder.View();
  std::string candidates;
  for (const auto* function : listed) {
    if (catalog::Sees(view, binder.Role(), *function)) {
      absl::StrAppend(&candidates, "\n\t", CandidateOf(view, *function));
    }
  }
  const auto kind = KindOf(*overloads.front());
  THROW_SQL_ERROR(
    ERR_CODE(none ? ERRCODE_UNDEFINED_FUNCTION : ERRCODE_AMBIGUOUS_FUNCTION),
    ERR_MSG(kind, " ", SQLIdentifier::ToString(overloads.front()->header.name),
            none ? "() does not support the supplied arguments"
                 : "() has multiple overloads that match the supplied "
                   "arguments"),
    ERR_DETAIL("Candidate ", absl::AsciiStrToLower(kind), "s:", candidates),
    ERR_HINT(none ? "You might need to add explicit type casts."
                  : "In order to select one, please supply all arguments by "
                    "name, and/or add explicit type casts."),
    CURSOR_POS(call.GetQueryLocation()));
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

bool IsExactType(const LogicalType& result) {
  return result.IsValid() &&
         !TypeVisitor::Contains(result, [](const LogicalType& type) {
           switch (type.id()) {
             case LogicalTypeId::SQLNULL:
             case LogicalTypeId::UNKNOWN:
             case LogicalTypeId::ANY:
             case LogicalTypeId::TEMPLATE:
             case LogicalTypeId::UNBOUND:
             case LogicalTypeId::DECIMAL:
             case LogicalTypeId::TIMESTAMP:
             case LogicalTypeId::TIMESTAMP_SEC:
             case LogicalTypeId::TIMESTAMP_MS:
             case LogicalTypeId::TIMESTAMP_NS:
               return true;
             default:
               return false;
           }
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
  return TypeVisitor::Replace(
    type, [](const LogicalType& part) -> std::optional<LogicalType> {
      if (part.IsNamed()) {
        return part;
      }
      switch (part.id()) {
        case LogicalTypeId::DECIMAL:
          return DefaultNumericType();
        case LogicalTypeId::TIMESTAMP_SEC:
        case LogicalTypeId::TIMESTAMP_MS:
        case LogicalTypeId::TIMESTAMP_NS:
          return LogicalType::TIMESTAMP;
        case LogicalTypeId::LIST:
        case LogicalTypeId::ARRAY:
          return std::nullopt;
        default:
          return part;
      }
    });
}

LogicalType CurrentType(Binder& binder, const LogicalType& type) {
  return TypeVisitor::Replace(
    type, [&](const LogicalType& part) -> std::optional<LogicalType> {
      if (catalog::IsBuiltin(part.Oid())) {
        return std::nullopt;
      }
      if (!binder.View().Holding(part.Oid())) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_UNDEFINED_OBJECT),
          ERR_MSG("type \"", part.Name(),
                  "\" of a parameter was dropped or replaced after the "
                  "statement was prepared"),
          ERR_HINT("Prepare the statement again."));
      }
      const auto found =
        binder.GetType(Identifier{part.Name()}, {.oid = part.Oid()}, {});
      return TypeOf(*found.object);
    });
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
                    const catalog::ArgumentNames& written,
                    std::span<const LogicalType> types) {
  auto& casts = CastFunctionSet::Get();
  optional_idx result;
  for (const auto* function : overloads) {
    const auto& definition = function->As<catalog::FunctionDefinition>();
    const auto places = catalog::PlacesOf(definition, written);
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
  return earlier.IsValid() &&
         (earlier.GetIndex() <= later || earlier.GetIndex() >= kUntypedCost);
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
      std::unique_ptr<irs::pg::SqlErrorData> error;
      auto copy = expression->Copy();
      argument.bound = how.binder.get_mutable()->BindChild(copy, depth, error);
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
          ERR_MSG(KindOf(*overloads.front()), " ",
                  SQLQuotedIdentifier::ToString(name),
                  "() has positional argument following named argument"),
          CURSOR_POS(call.GetQueryLocation()));
      }
      continue;
    }
    if (absl::c_linear_search(std::span{written.names}.first(named),
                              each.GetName())) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                      ERR_MSG(KindOf(*overloads.front()), " ",
                              SQLQuotedIdentifier::ToString(name),
                              "() has named argument repeated ",
                              SQLQuotedIdentifier::ToString(each.GetName())),
                      CURSOR_POS(call.GetQueryLocation()));
    }
    ++named;
  }

  const auto candidates = CandidatesOf(overloads, written, types);
  if (candidates.size() != 1) {
    ThrowNoSingleMatch(binder, call, overloads, candidates);
  }
  const auto& places = candidates.front().places;

  RoutineCall result{
    .function = candidates.front().function,
    .positional = written.count - named,
  };
  const auto& definition = result.function->As<catalog::FunctionDefinition>();
  result.arguments.reserve(definition.parameters.size());
  result.bound.reserve(definition.parameters.size());
  for (size_t i = 0; i < places.size(); ++i) {
    const auto& parameter = definition.parameters[i];
    auto* argument =
      places[i] == catalog::kOmittedArgument ? nullptr : &arguments[places[i]];
    if (!parameter.IsInput()) {
      if (argument && argument->expression->HasParameter()) {
        std::unique_ptr<ParsedExpression> placeholder =
          std::make_unique<CastExpression>(*parameter.type,
                                           std::move(argument->expression));
        expression_binder.Bind(placeholder);
      }
      continue;
    }
    auto expression = argument ? std::move(argument->expression)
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
        const auto type = FunctionBinder::KeepCollations(bound->GetReturnType(),
                                                         *parameter.type);
        bound =
          BoundCastExpression::AddCastToType(binder, std::move(bound), type);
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
  auto binding = std::make_unique<DummyBinding>(
    InputTypesOf(definition), InputNamesOf(definition), function.header.name);
  binding->arguments = &arguments;
  binding->function = function.header.oid;
  return binding;
}

}  // namespace duckdb
