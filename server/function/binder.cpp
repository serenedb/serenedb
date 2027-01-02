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

#include "server/function/binder.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>

#include <algorithm>
#include <optional>
#include <span>
#include <string>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/runtime/settings.hpp"
#include "iresearch/types/geometry_crs.hpp"
#include "iresearch/types/name/lookup.hpp"
#include "iresearch/types/name/quoting.hpp"
#include "iresearch/types/type_visitor.hpp"
#include "iresearch/utils/distance/string_distance.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/string/util.hpp"
#include "server/catalog/builtin.hpp"
#include "server/catalog/rights/rights.hpp"
#include "server/catalog/types/mapping.hpp"
#include "server/catalog/view.hpp"
#include "server/execution/expression/executor.hpp"
#include "server/function/aggregate/distributive/functions.hpp"
#include "server/function/builtin/lookup.hpp"
#include "server/planner/binder.hpp"
#include "server/planner/bound_parameter_map.hpp"
#include "server/planner/expression/aggregate.hpp"
#include "server/planner/expression/cast.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/expression/function.hpp"
#include "server/planner/expression/iterator.hpp"
#include "server/planner/expression/parameter.hpp"
#include "server/planner/expression_binder.hpp"
#include "server/planner/routine.hpp"
#include "server/session/connection_context.hpp"
#include "server/session/settings/settings.hpp"

namespace duckdb {
namespace {

namespace catalog = sdb::catalog;

struct Call {
  explicit Call(std::vector<std::unique_ptr<Expression>> children)
    : positional{std::move(children)} {}
  explicit Call(
    std::vector<std::pair<Identifier, std::unique_ptr<Expression>>> arguments) {
    const auto first_named = absl::c_find_if(
      arguments, [](const auto& argument) { return !argument.first.empty(); });
    positional.reserve(static_cast<size_t>(first_named - arguments.begin()));
    std::for_each(arguments.begin(), first_named, [&](auto& argument) {
      positional.push_back(std::move(argument.second));
    });
    named.assign(std::make_move_iterator(first_named),
                 std::make_move_iterator(arguments.end()));
  }
  Call(std::vector<std::unique_ptr<Expression>> arguments,
       std::span<const Identifier> names)
    : positional{std::move(arguments)} {
    SDB_ASSERT(names.size() <= positional.size());
    const auto first_named = positional.size() - names.size();
    named.reserve(names.size());
    for (size_t i = 0; i < names.size(); ++i) {
      named.emplace_back(names[i], std::move(positional[first_named + i]));
    }
    positional.resize(first_named);
  }

  std::vector<std::unique_ptr<Expression>> positional;
  std::vector<std::pair<Identifier, std::unique_ptr<Expression>>> named;
};

struct Collations {
  Collations& Field(const Identifier& name) {
    auto& field = fields[name];
    if (!field) {
      field = std::make_unique<Collations>();
    }
    return *field;
  }

  std::string collation;
  identifier_map_t<std::unique_ptr<Collations>> fields;
};

void Execute(ClientContext& context, optional_ptr<Binder> binder,
             const catalog::Object& function) {
  if (binder) {
    binder->Execute(function);
    return;
  }
  catalog::Check(sdb::ConnectionContext::Get(context).View(),
                 sdb::ConnectionContext::Get(context).Role(), function,
                 catalog::AclMode::Execute)
    .Require();
}

bool HasAnUnknownValue(const Expression& argument) {
  return argument.GetReturnType().IsUnknown() &&
         argument.GetExpressionClass() != ExpressionClass::BOUND_PARAMETER;
}

Inference InferenceOf(bool is_operator) {
  return is_operator ? Inference::Operator : Inference::Function;
}

template<typename T>
optional_idx ChooseForCall(
  ClientContext& context, const FunctionSet<T>& functions,
  const std::vector<std::pair<Identifier, std::unique_ptr<Expression>>>&
    arguments,
  std::unique_ptr<irs::pg::SqlErrorData>& error,
  Inference inference = Inference::Function) {
  ArgumentTypes types;
  types.reserve(arguments.size());
  for (const auto& [name, argument] : arguments) {
    if (name.empty() && !types.empty() && !types.back().name.empty()) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_SYNTAX_ERROR),
        ERR_MSG("Positional argument '", argument->ToString(),
                "' cannot follow named arguments in function call."),
        CURSOR_POS(argument->GetQueryLocation()));
    }
    types.push_back(ArgumentTypeOf(name, *argument));
    if (HasAnUnknownValue(*argument)) {
      inference = Inference::None;
    }
  }
  return ChooseOverload(context, functions.name, functions, types, error,
                        inference);
}

bool TakesAliasesAsNames(const ScalarFunctionSet& functions) {
  return absl::c_any_of(functions.functions, [](const auto& function) {
    return function->GetProperties().GetCaptureArgumentAliases();
  });
}

bool IsPlannerOnly(const Expression& expr) {
  return expr.GetExpressionClass() == ExpressionClass::BOUND_FUNCTION &&
         downCast<BoundFunctionExpression>(expr).Function().IsPlannerOnly();
}

std::unique_ptr<Expression> ConstantInsteadOf(const Expression& expr,
                                              Value value) {
  auto constant = std::make_unique<BoundConstantExpression>(std::move(value));
  constant->SetAlias(expr.GetAlias());
  constant->SetQueryLocation(expr.GetQueryLocation());
  return constant;
}

enum class Inputs : uint8_t {
  Foldable,
  Failing,
  PlannerOnly,
};

Inputs FoldInputs(ClientContext& context, Expression& expr, bool foldable) {
  auto inputs = Inputs::Foldable;
  idx_t input_no = 0;
  ExpressionIterator::EnumerateChildren(
    expr, [&](std::unique_ptr<Expression>& input) {
      const bool is_guarded =
        ExpressionIterator::IsGuarded(expr, *input, input_no++);
      if (BoundConstantExpression::TryGet(*input) ||
          input->GetReturnType().id() == LogicalTypeId::LAMBDA ||
          (BoundCastExpression::IsCast(*input) &&
           BoundConstantExpression::TryGet(BoundCastExpression::Child(
             downCast<BoundFunctionExpression>(*input))))) {
        return;
      }
      auto own = Inputs::Failing;
      if (IsPlannerOnly(*input)) {
        own = Inputs::PlannerOnly;
      } else if (foldable || input->IsFoldable()) {
        own = FoldInputs(context, *input, true);
      }
      Value value;
      if (own == Inputs::Foldable &&
          !ExpressionExecutor::TryEvaluateFoldable(context, *input, value)) {
        own = Inputs::Failing;
      }
      if (own != Inputs::Foldable) {
        // the expression may have a value without a guarded input
        if (own == Inputs::PlannerOnly || !is_guarded) {
          inputs = std::max(inputs, own);
        }
        return;
      }
      input = ConstantInsteadOf(*input, std::move(value));
    });
  return inputs;
}

std::optional<bool> IsNullConstant(const Expression& argument) {
  if (argument.GetReturnType().id() == LogicalTypeId::SQLNULL) {
    return true;
  }
  const auto* value = BoundConstantExpression::TryGet(argument);
  return value ? std::optional{value->IsNull()} : std::nullopt;
}

bool IsFoldable(const Expression& argument) {
  return argument.GetReturnType().id() != LogicalTypeId::LAMBDA &&
         argument.IsFoldable();
}

std::optional<Value> TryFold(ClientContext& context, Expression& argument) {
  Value value;
  if (FoldInputs(context, argument, true) != Inputs::Foldable ||
      IsPlannerOnly(argument) ||
      !ExpressionExecutor::TryEvaluateFoldable(context, argument, value)) {
    return std::nullopt;
  }
  return value;
}

bool FoldsToNull(ClientContext& context, const Expression& argument) {
  if (const auto is_null = IsNullConstant(argument)) {
    return *is_null;
  }
  if (!IsFoldable(argument)) {
    return false;
  }
  const auto value = TryFold(context, *argument.Copy());
  return value && value->IsNull();
}

bool FoldsToNull(ClientContext& context, std::unique_ptr<Expression>& argument,
                 bool keep) {
  if (keep || IsNullConstant(*argument) || !IsFoldable(*argument)) {
    return FoldsToNull(context, *argument);
  }
  auto value = TryFold(context, *argument);
  if (value && !value->IsNull() && GeoType::IsGeo(argument->GetReturnType())) {
    argument = ConstantInsteadOf(*argument, std::move(*value));
    return false;
  }
  return value && value->IsNull();
}

bool TakesMember(ClientContext& context, const BoundScalarFunction& function,
                 std::span<const std::unique_ptr<Expression>> arguments) {
  const auto& whole = arguments[0]->GetReturnType();
  if (arguments.size() == 1) {
    return whole.id() == LogicalTypeId::UNION;
  }
  Value member;
  if ((whole.id() != LogicalTypeId::STRUCT &&
       whole.id() != LogicalTypeId::TUPLE &&
       whole.id() != LogicalTypeId::UNION) ||
      arguments.size() != 2 || !arguments[1]->IsFoldable() ||
      !ExpressionExecutor::TryEvaluateFoldable(context, *arguments[1],
                                               member) ||
      member.IsNull()) {
    return false;
  }
  const auto& members = StructType::GetChildTypes(whole);
  if (member.type().IsIntegral()) {
    const bool has_places =
      whole.id() == LogicalTypeId::TUPLE ||
      function.GetArguments()[0].id() != LogicalTypeId::TUPLE;
    const auto place = member.GetValue<int64_t>();
    return has_places && place > 0 &&
           static_cast<size_t>(place) <= members.size();
  }
  const Identifier name{member.ToString()};
  return !name.empty() && absl::c_any_of(members, [&](const auto& each) {
    return each.first == name;
  });
}

std::unique_ptr<Expression> NullOf(const LogicalType& type) {
  return std::make_unique<BoundConstantExpression>(
    Value{type.IsComplete() ? type : LogicalType{LogicalTypeId::SQLNULL}});
}

bool NeedsCast(const LogicalType& source, const LogicalType& target) {
  if (target.id() == LogicalTypeId::ANY || source == target) {
    return false;
  }
  if (source.id() != target.id()) {
    return true;
  }
  switch (source.id()) {
    case LogicalTypeId::LIST:
      return NeedsCast(ListType::GetChildType(source),
                       ListType::GetChildType(target));
    case LogicalTypeId::ARRAY:
      return NeedsCast(ArrayType::GetChildType(source),
                       ArrayType::GetChildType(target));
    case LogicalTypeId::GEOMETRY:
    case LogicalTypeId::GEOGRAPHY:
      return GeoType::GetShape(target) ||
             (GeoType::NamesCRS(target) &&
              !(GeoType::NamesCRS(source) &&
                GeoType::GetCRS(source)->SharesCoordinates(
                  *GeoType::GetCRS(target))));
    default:
      return true;
  }
}

bool HoldsAny(const LogicalType& type) {
  return type.id() == LogicalTypeId::ANY ||
         (type.id() == LogicalTypeId::LIST &&
          HoldsAny(ListType::GetChildType(type)));
}

LogicalType WithoutAny(const LogicalType& type) {
  if (!HoldsAny(type)) {
    return type;
  }
  return type.id() == LogicalTypeId::ANY
           ? AnyType::GetTargetType(type)
           : LogicalType::LIST(WithoutAny(ListType::GetChildType(type)));
}

Value FoldArgument(ClientContext& context, const Expression& argument) {
  const auto* value = BoundConstantExpression::TryGet(argument);
  return value ? *value
               : ExpressionExecutor::EvaluateScalar(context, argument, true);
}

Value PlaceArgument(ClientContext& context, const Expression& argument,
                    const LogicalType& type) {
  return type.id() == LogicalTypeId::TABLE
           ? Value{}
           : FunctionBinder::CastToParameterType(
               context, FoldArgument(context, argument), type);
}

Value PlaceOption(ClientContext& context, const Expression& argument,
                  const TypedKwarg& option) {
  auto value = FoldArgument(context, argument);
  if (!NeedsCast(value.type(), option.type)) {
    return value;
  }
  std::string error;
  auto cast = value.TryCastAs(context, option.type, &error);
  if (!cast) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("Could not cast value ", value.ToSQLString(),
                            " to named parameter ",
                            SQLQuotedIdentifier::ToString(option.name),
                            " of type ", option.type.ToString(), ": ", error),
                    CURSOR_POS(argument.GetQueryLocation()));
  }
  return *std::move(cast);
}

[[noreturn]] void ThrowUnknownOption(const SimpleFunction& function,
                                     const TypedKwargs& options,
                                     const Identifier& name,
                                     QueryLocation location) {
  static constexpr double kSimilar = 0.8;
  const auto lower = absl::AsciiStrToLower(name.GetIdentifierName());
  std::vector<std::pair<std::string, double>> scores;
  for (const auto option : options.GetNames()) {
    const auto score =
      irs::JaroSimilarity(irs::JaroMetric::JaroWinkler,
                          irs::TextUnit::Character, option, lower, kSimilar);
    if (score >= kSimilar) {
      scores.emplace_back(option, score);
    }
  }
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_UNDEFINED_FUNCTION),
    ERR_MSG("Invalid named parameter ", SQLQuotedIdentifier::ToString(name),
            " for function ", function.GetName(),
            StringUtil::CandidatesMessage(
              StringUtil::TopNStrings(std::move(scores), 3, kSimilar),
              "Did you mean")),
    CURSOR_POS(location));
}

NamedPlace PlaceNamed(const SimpleFunction& function, NamedPlaces& places,
                      const Identifier& name, const Expression& argument) {
  const auto place = places.Take(name);
  switch (place.conflict) {
    case NameConflict::None:
      break;
    case NameConflict::GivenTwice:
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_SYNTAX_ERROR),
        ERR_MSG("Duplicate named argument ",
                SQLQuotedIdentifier::ToString(place.option ? place.option->name
                                                           : name),
                " in function call to ",
                SQLQuotedIdentifier::ToString(function.GetName())),
        CURSOR_POS(argument.GetQueryLocation()));
    case NameConflict::GivenByPosition:
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_SYNTAX_ERROR),
        ERR_MSG(
          "Named argument '", argument.ToString(),
          "' cannot be used for parameter ",
          SQLQuotedIdentifier::ToString(name),
          " because it has already been provided as a positional argument "
          "in function call to ",
          SQLQuotedIdentifier::ToString(function.GetName())),
        CURSOR_POS(argument.GetQueryLocation()));
  }
  return place;
}

std::unique_ptr<Expression> DefaultOf(const SimpleFunction& function,
                                      const FunctionParameter& parameter) {
  const auto* value = parameter.GetDefaultValue();
  SDB_ENSURE(value, "missing value for parameter ", parameter.GetName(),
             " in function call to ", function.GetName());
  auto constant = std::make_unique<BoundConstantExpression>(*value);
  constant->SetAlias(parameter.GetName());
  return constant;
}

void Arrange(const SimpleFunction& function, BoundSimpleFunction& bound,
             Call& call) {
  const auto& signature = function.GetSignature();
  const auto& parameters = signature.GetParameters();
  const auto* args = signature.GetArgs();
  const auto places = signature.GetPositionalParameterCount();
  auto& arguments = call.positional;
  auto& types = bound.GetArguments();
  const auto passed = arguments.size();
  SDB_ASSERT(args || passed <= places);
  if (call.named.empty() && passed >= places && types.size() == places) {
    if (passed > places) {
      types.resize(passed, args->GetType());
      bound.SetNamedArguments(passed, {});
    }
    return;
  }

  std::vector<std::unique_ptr<Expression>> by_name(parameters.size());
  NamedPlaces named{signature, passed, call.named.size()};
  for (auto& [name, argument] : call.named) {
    const auto place = PlaceNamed(function, named, name, *argument);
    if (place.parameter.IsValid()) {
      by_name[place.parameter.GetIndex()] = std::move(argument);
    } else {
      SDB_ENSURE(signature.GetKwargs(), "function ", function.GetName(),
                 " has no parameter ", name);
    }
  }

  std::vector<std::unique_ptr<Expression>> arranged;
  std::vector<LogicalType> arranged_types;
  std::vector<Identifier> arranged_names;
  arranged.reserve(parameters.size() + passed + call.named.size());
  arranged_types.reserve(arranged.capacity());
  const auto add = [&](std::unique_ptr<Expression> argument,
                       const FunctionParameter& parameter) {
    arranged.push_back(std::move(argument));
    arranged_types.push_back(parameter.GetType());
  };
  for (idx_t i = 0; i < parameters.size(); ++i) {
    const auto& parameter = parameters[i];
    switch (parameter.GetKind()) {
      case FunctionParameterKind::VAR_POSITIONAL:
        for (idx_t rest = places; rest < passed; ++rest) {
          add(std::move(arguments[rest]), parameter);
        }
        continue;
      case FunctionParameterKind::VAR_KEYWORD:
        for (auto& [name, argument] : call.named) {
          if (argument) {
            arranged_names.push_back(std::move(name));
            add(std::move(argument), parameter);
          }
        }
        continue;
      case FunctionParameterKind::KEYWORD_ONLY:
        arranged_names.push_back(parameter.GetName());
        break;
      default:
        break;
    }
    auto& argument =
      i < std::min<idx_t>(places, passed) ? arguments[i] : by_name[i];
    add(argument ? std::move(argument) : DefaultOf(function, parameter),
        parameter);
  }
  bound.SetNamedArguments(arranged.size() - arranged_names.size(),
                          std::move(arranged_names));
  arguments = std::move(arranged);
  types = std::move(arranged_types);
  call.named.clear();
}

const LogicalType* ElementOf(const LogicalType& type) {
  switch (type.id()) {
    case LogicalTypeId::LIST:
      return &ListType::GetChildType(type);
    case LogicalTypeId::ARRAY:
      return &ArrayType::GetChildType(type);
    default:
      return nullptr;
  }
}

class TemplateTypes {
 public:
  TemplateTypes(ClientContext& context, const BoundSimpleFunction& function)
    : _context{context}, _function{function} {}

  void Infer(const LogicalType& declared, const LogicalType& given,
             const Expression& argument);
  LogicalType Substitute(const LogicalType& type) const;

 private:
  struct Template {
    std::string_view name;
    std::vector<LogicalType> steps;
  };

  static auto Find(auto& self, std::string_view name) {
    return absl::c_find_if(
      self._templates, [&](const Template& each) { return each.name == name; });
  }

  void Unify(std::string_view name, const LogicalType& given,
             const Expression& argument);
  [[noreturn]] void ThrowDiffers(const Template& bound,
                                 const LogicalType& given,
                                 const Expression& argument) const;

  ClientContext& _context;
  const BoundSimpleFunction& _function;
  std::vector<Template> _templates;
};

void TemplateTypes::Infer(const LogicalType& declared, const LogicalType& given,
                          const Expression& argument) {
  if (given.IsUnknown() || given.id() == LogicalTypeId::SQLNULL) {
    TypeVisitor::Contains(declared, [&](const LogicalType& part) {
      if (part.id() == LogicalTypeId::TEMPLATE) {
        const std::string_view name = TemplateType::GetName(part);
        if (Find(*this, name) == _templates.end()) {
          _templates.push_back({.name = name, .steps = {given}});
        }
      }
      return false;
    });
    return;
  }
  if (declared.id() == LogicalTypeId::TEMPLATE) {
    Unify(TemplateType::GetName(declared), given, argument);
    return;
  }
  if (!declared.IsNested() || !given.IsNested() || !declared.HasParameters() ||
      !given.HasParameters()) {
    return;
  }
  switch (declared.id()) {
    case LogicalTypeId::LIST:
    case LogicalTypeId::ARRAY:
      if (const auto* element = ElementOf(given)) {
        Infer(*ElementOf(declared), *element, argument);
      }
      return;
    case LogicalTypeId::MAP:
      if (given.id() == LogicalTypeId::MAP) {
        Infer(MapType::KeyType(declared), MapType::KeyType(given), argument);
        Infer(MapType::ValueType(declared), MapType::ValueType(given),
              argument);
      }
      return;
    case LogicalTypeId::STRUCT:
    case LogicalTypeId::TUPLE: {
      SDB_ASSERT(StructType::IsUnnamed(declared));
      if (!StructType::IsStruct(given)) {
        return;
      }
      const auto& fields = StructType::GetChildTypes(declared);
      const auto& given_fields = StructType::GetChildTypes(given);
      for (idx_t i = 0; i < std::min(fields.size(), given_fields.size()); ++i) {
        Infer(fields[i].second, given_fields[i].second, argument);
      }
      return;
    }
    default:
      SDB_ASSERT(declared.id() != LogicalTypeId::UNION);
      return;
  }
}

LogicalType TemplateTypes::Substitute(const LogicalType& type) const {
  return TypeVisitor::VisitReplace(type, [&](const LogicalType& part) {
    if (part.id() == LogicalTypeId::TEMPLATE) {
      const auto bound = Find(*this, TemplateType::GetName(part));
      if (bound != _templates.end()) {
        return LogicalType::NormalizeType(bound->steps.back());
      }
    }
    return part;
  });
}

void TemplateTypes::Unify(std::string_view name, const LogicalType& given,
                          const Expression& argument) {
  const auto bound = Find(*this, name);
  if (bound == _templates.end()) {
    _templates.push_back({.name = name, .steps = {given}});
    return;
  }
  auto& steps = bound->steps;
  if (steps.back() == given) {
    return;
  }
  LogicalType promoted;
  if (!LogicalType::TryGetMaxLogicalType(_context, steps.back(), given,
                                         promoted)) {
    ThrowDiffers(*bound, given, argument);
  }
  if (steps.back() != promoted) {
    steps.push_back(given);
    steps.push_back(std::move(promoted));
  }
}

void TemplateTypes::ThrowDiffers(const Template& bound,
                                 const LogicalType& given,
                                 const Expression& argument) const {
  const auto& steps = bound.steps;
  auto inferred = absl::StrCat(" - '", steps.front().ToString(),
                               "', from first occurrence\n");
  for (idx_t i = 2; i < steps.size(); i += 2) {
    absl::StrAppend(&inferred, " - '", steps[i].ToString(), "', by promoting '",
                    steps[i - 2].ToString(), "' + '", steps[i - 1].ToString(),
                    "'\n");
  }
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
    ERR_MSG("Cannot deduce template type '", bound.name, "' in function: '",
            _function.ToString(), "'\nType '", bound.name,
            "' was inferred to be:\n", inferred, " - '", given.ToString(),
            "', which is incompatible with previously inferred type!"),
    CURSOR_POS(argument.GetQueryLocation()));
}

void ResolveTemplates(
  ClientContext& context, BoundSimpleFunction& function,
  const std::vector<std::unique_ptr<Expression>>& arguments) {
  auto& types = function.GetArguments();
  auto& return_type = function.GetReturnType();
  if (!return_type.IsTemplated() &&
      absl::c_none_of(types,
                      [](const auto& type) { return type.IsTemplated(); })) {
    return;
  }
  TemplateTypes templates{context, function};
  for (idx_t i = 0; i < types.size(); ++i) {
    if (types[i].IsTemplated()) {
      templates.Infer(types[i],
                      ToLogicalType(ArgumentTypeOf({}, *arguments[i])),
                      *arguments[i]);
    }
  }
  const auto substitute = [&](LogicalType& type) {
    if (type.IsTemplated()) {
      type = templates.Substitute(type);
    }
  };
  absl::c_for_each(types, substitute);
  substitute(return_type);
}

void RequireResolved(const BoundSimpleFunction& function) {
  const auto require = [&](const LogicalType& type) {
    TypeVisitor::Contains(type, [&](const LogicalType& part) {
      if (part.id() == LogicalTypeId::TEMPLATE) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INDETERMINATE_DATATYPE),
          ERR_MSG(
            "Function ", SQLQuotedIdentifier::ToString(function.GetName()),
            " has a template parameter type '", TemplateType::GetName(part),
            "' that could not be resolved to a concrete type"));
      }
      return false;
    });
  };
  absl::c_for_each(function.GetArguments(), require);
  require(function.GetReturnType());
}

std::vector<LogicalType> LogicalTypes(
  const BoundSimpleFunction& function,
  const std::vector<std::unique_ptr<Expression>>& arguments) {
  const auto& declared = function.GetArguments();
  SDB_ASSERT(declared.size() == arguments.size());
  std::vector<LogicalType> types;
  types.reserve(arguments.size());
  for (idx_t i = 0; i < arguments.size(); ++i) {
    auto type = WithoutAny(declared[i]);
    if (!type.IsComplete()) {
      type = arguments[i]->GetReturnType();
    }
    types.push_back(std::move(type));
  }
  return types;
}

bool TakesFamily(const LogicalType& declared) {
  return declared.id() != LogicalTypeId::ANY &&
         declared.id() != LogicalTypeId::TEMPLATE && !declared.IsComplete();
}

void DropDomains(ClientContext& context, const BoundSimpleFunction& function,
                 std::vector<std::unique_ptr<Expression>>& arguments) {
  const auto& declared = function.GetArguments();
  for (idx_t i = 0; i < arguments.size(); ++i) {
    if (arguments[i]->GetReturnType().IsDomain() && TakesFamily(declared[i])) {
      FunctionBinder::DropDomain(context, arguments[i]);
    }
  }
}

LogicalType DeclaredType(const LogicalType& type) {
  if (type.id() == LogicalTypeId::DECIMAL) {
    return WithoutModifiers(type);
  }
  if (type.IsComplete()) {
    return type;
  }
  auto generic = type.HasParameters() ? WithoutModifiers(type) : type;
  return generic.IsComplete() ? generic : LogicalType{LogicalTypeId::UNKNOWN};
}

LogicalType NumericOf(ClientContext& context, const ScalarFunction& function,
                      const Call& call) {
  const auto& parameters = function.GetSignature().GetParameters();
  const auto count = std::min(parameters.size(), call.positional.size());
  uint8_t whole = 0;
  uint8_t scale = 0;
  for (idx_t i = 0; i < count; ++i) {
    const auto& argument = *call.positional[i];
    uint8_t width = 0;
    uint8_t digits = 0;
    if (parameters[i].GetType().id() == LogicalTypeId::DECIMAL &&
        argument.GetReturnType().GetDecimalProperties(width, digits) &&
        !FoldsToNull(context, argument)) {
      whole = std::max<uint8_t>(whole, width - digits);
      scale = std::max(scale, digits);
    }
  }
  if (whole + scale == 0) {
    return DeclaredType(function.GetReturnType());
  }
  return LogicalType::DECIMAL(
    std::min<uint8_t>(whole + scale, DecimalType::MaxWidth()), scale);
}

void ApplyDeclaredTypes(ClientContext& context,
                        const BoundSimpleFunction& function,
                        std::vector<std::unique_ptr<Expression>>& arguments) {
  for (idx_t i = 0; i < arguments.size(); ++i) {
    auto& argument = arguments[i];
    if (!BoundParameterExpression::IsUntyped(*argument)) {
      continue;
    }
    const auto declared = DeclaredType(function.GetArguments()[i]);
    if (!declared.IsUnknown()) {
      argument = BoundCastExpression::AddCastToType(
        context, std::move(argument), declared);
    }
  }
}

void VerifyDeclaredResult(const BindFunctionInput& input,
                          const BoundSimpleFunction& function,
                          const LogicalType& result) {
#ifdef DEBUG
  if (!input.RequiresConstant()) {
    return;
  }
  const auto declared = DeclaredType(result);
  SDB_ASSERT(
    declared.IsUnknown() || irs::pg::Type2Oid(declared) ==
                              irs::pg::Type2Oid(function.GetReturnType()),
    "function ", function.GetName(), " declares ", declared.ToString(),
    " and returns ", function.GetReturnType().ToString());
#endif
}

void ReadShapes(ClientContext& context, const BoundSimpleFunction& function,
                std::vector<std::unique_ptr<Expression>>& arguments) {
  const auto& types = function.GetArguments();
  for (idx_t i = 0; i < std::min(types.size(), arguments.size()); ++i) {
    auto& argument = arguments[i];
    const auto given = argument->GetReturnType().id();
    const bool is_text = given == LogicalTypeId::VARCHAR ||
                         given == LogicalTypeId::STRING_LITERAL ||
                         given == LogicalTypeId::BLOB;
    if (is_text && GeoType::IsGeo(types[i])) {
      const auto type =
        BoundCastExpression::WithSourceSrid(context, *argument, types[i]);
      argument =
        BoundCastExpression::AddCastToType(context, std::move(argument), type);
    }
  }
}

void Prepare(ClientContext& context, const SimpleFunction& function,
             BoundSimpleFunction& bound, Call& call) {
  Arrange(function, bound, call);
  ApplyDeclaredTypes(context, bound, call.positional);
  DropDomains(context, bound, call.positional);
  ReadShapes(context, bound, call.positional);
  ResolveTemplates(context, bound, call.positional);
  bound.SetLogicalArguments(LogicalTypes(bound, call.positional));
}

void RequireSameCount(const BoundSimpleFunction& function, idx_t before,
                      idx_t after) {
  SDB_ENSURE(before == after || function.GetNamedArguments().empty(),
             "function ", function.GetName(),
             " can't add or remove arguments in its bind callback when it is "
             "called with keyword-only or \"**kwargs\" arguments");
}

void Finish(ClientContext& context, optional_ptr<Binder> binder,
            BoundSimpleFunction& function,
            std::vector<std::unique_ptr<Expression>>& arguments) {
  RequireResolved(function);
  function.SetLogicalReturnType(function.GetReturnType());
  auto& types = function.GetArguments();
  for (auto& type : types) {
    if (HoldsAny(type)) {
      type = WithoutAny(type);
    }
  }
  SDB_ASSERT(arguments.size() <= types.size());
  for (idx_t i = 0; i < arguments.size(); ++i) {
    const auto& type = types[i];
    SDB_ENSURE(type.id() != LogicalTypeId::STRING_LITERAL &&
                 type.id() != LogicalTypeId::INTEGER_LITERAL,
               "function ", function.GetName(),
               " returned the type of a literal");
    type.Verify();
    auto& argument = arguments[i];
    if (argument->GetReturnType().id() == LogicalTypeId::LAMBDA ||
        !NeedsCast(argument->GetReturnType(), type)) {
      continue;
    }
    if (argument->GetReturnType().IsUnknown() && HoldsAny(type)) {
      throw irs::ParameterNotResolved{};
    }
    if (argument->GetReturnType().id() == LogicalTypeId::VARIANT &&
        HoldsAny(type)) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
        ERR_MSG(SQLQuotedIdentifier::ToString(function.GetName()), " takes ",
                type.ToString(), ", not VARIANT: add an explicit cast"));
    }
    argument = BoundCastExpression::AddCastToType(context, binder,
                                                  std::move(argument), type);
  }
}

bool IsPlainText(const LogicalType& type) {
  return type.id() == LogicalTypeId::VARCHAR && !type.IsNamed();
}

bool IsText(const LogicalType& type) {
  return type.id() == LogicalTypeId::VARCHAR && !type.Base().IsNamed();
}

void MergeCollation(auto& into, std::string_view collation) {
  if (into.empty()) {
    into = collation;
  } else if (!collation.empty() && into != collation) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_COLLATION_MISMATCH),
                    ERR_MSG("Cannot combine types with different collation!"));
  }
}

Identifier FieldName(const LogicalType& type, idx_t index) {
  return StructType::IsUnnamed(type) ? Identifier{absl::StrCat(index)}
                                     : StructType::GetChildName(type, index);
}

const LogicalType* CollatedElementOf(const LogicalType& type) {
  return type.id() == LogicalTypeId::MAP ? &ListType::GetChildType(type)
                                         : ElementOf(type);
}

void ExtractCollations(const LogicalType& source, const LogicalType& target,
                       Collations& collations) {
  if (source.HasBase() || target.HasBase()) {
    ExtractCollations(source.Base(), target.Base(), collations);
    return;
  }
  if (source.IsNamed() || target.IsNamed()) {
    return;
  }
  switch (source.id()) {
    case LogicalTypeId::VARCHAR:
      MergeCollation(collations.collation, StringType::GetCollation(source));
      return;
    case LogicalTypeId::LIST:
    case LogicalTypeId::MAP:
    case LogicalTypeId::ARRAY: {
      const auto& element = *CollatedElementOf(source);
      const auto* target_element = CollatedElementOf(target);
      ExtractCollations(element, target_element ? *target_element : element,
                        collations);
      return;
    }
    case LogicalTypeId::STRUCT:
    case LogicalTypeId::TUPLE:
    case LogicalTypeId::UNION: {
      const bool has_fields =
        (StructType::IsStruct(target) || target.id() == LogicalTypeId::UNION) &&
        target.HasParameters();
      const auto& type = has_fields ? target : source;
      const auto matches = MatchFields(type, source);
      for (idx_t i = 0; i < matches.size(); ++i) {
        if (!matches[i].IsValid()) {
          continue;
        }
        const auto position = matches[i].GetIndex();
        ExtractCollations(StructType::GetChildType(source, i),
                          StructType::GetChildType(type, position),
                          collations.Field(FieldName(type, position)));
      }
      return;
    }
    default:
      return;
  }
}

LogicalType WithCollations(const LogicalType& type,
                           const Collations& collations) {
  if (IsText(type)) {
    return collations.collation.empty() ||
               !StringType::GetCollation(type).empty()
             ? type
             : LogicalType::VARCHAR_COLLATION(type, collations.collation);
  }
  if (type.IsNamed()) {
    return type;
  }
  switch (type.id()) {
    case LogicalTypeId::LIST:
      return LogicalType::LIST(
        WithCollations(ListType::GetChildType(type), collations));
    case LogicalTypeId::MAP:
      return LogicalType::MAP(
        WithCollations(ListType::GetChildType(type), collations));
    case LogicalTypeId::ARRAY:
      return LogicalType::ARRAY(
        WithCollations(ArrayType::GetChildType(type), collations),
        ArrayType::GetSize(type));
    case LogicalTypeId::STRUCT:
    case LogicalTypeId::TUPLE:
    case LogicalTypeId::UNION: {
      auto fields = StructType::GetChildTypes(type);
      for (idx_t i = 0; i < fields.size(); ++i) {
        const auto found = collations.fields.find(FieldName(type, i));
        if (found != collations.fields.end()) {
          fields[i].second = WithCollations(fields[i].second, *found->second);
        }
      }
      if (type.id() == LogicalTypeId::UNION) {
        fields.erase(fields.begin());
        return LogicalType::UNION(std::move(fields));
      }
      return StructType::IsUnnamed(type)
               ? LogicalType::TUPLE(std::move(fields))
               : LogicalType::STRUCT(std::move(fields));
    }
    default:
      return type;
  }
}

void PropagateCollation(
  BoundSimpleFunction& function,
  const std::vector<std::unique_ptr<Expression>>& arguments) {
  if (!IsPlainText(function.GetReturnType())) {
    return;
  }
  std::string_view collation;
  for (const auto& argument : arguments) {
    const auto& type = argument->GetReturnType();
    if (IsText(type)) {
      MergeCollation(collation, StringType::GetCollation(type));
    }
  }
  if (!collation.empty()) {
    function.SetReturnType(
      LogicalType::VARCHAR_COLLATION(std::string{collation}));
  }
}

void UseDefaultCollation(ClientContext& context,
                         std::vector<std::unique_ptr<Expression>>& arguments) {
  const auto collation = Settings::Get<DefaultCollationSetting>(context);
  if (collation.empty()) {
    return;
  }
  Collations collations;
  for (const auto& argument : arguments) {
    const auto& type = argument->GetReturnType();
    ExtractCollations(type, type, collations);
  }
  if (!collations.collation.empty() || !collations.fields.empty()) {
    return;
  }
  collations.collation = collation;
  for (auto& argument : arguments) {
    argument->SetReturnType(
      WithCollations(argument->GetReturnType(), collations));
  }
}

void PushCollations(ClientContext& context, BoundSimpleFunction& function,
                    std::vector<std::unique_ptr<Expression>>& arguments) {
  Collations collations;
  auto& types = function.GetArguments();
  for (idx_t i = 0; i < arguments.size(); ++i) {
    const auto& given = arguments[i]->GetReturnType();
    ExtractCollations(given, types[i].IsComplete() ? types[i] : given,
                      collations);
  }
  if (collations.collation.empty() && collations.fields.empty()) {
    return;
  }
  if (!collations.collation.empty() && IsPlainText(function.GetReturnType())) {
    function.SetReturnType(
      LogicalType::VARCHAR_COLLATION(collations.collation));
  }
  for (idx_t i = 0; i < arguments.size(); ++i) {
    auto& argument = arguments[i];
    const auto collated = WithCollations(
      types[i].IsComplete() ? types[i] : argument->GetReturnType(), collations);
    argument = BoundCastExpression::AddCastToType(context, std::move(argument),
                                                  collated);
    if (IsPlainText(argument->GetReturnType())) {
      argument->SetReturnType(collated);
    }
    if (ExpressionBinder::PushCollation(context, argument, collated,
                                        CollationType::COMBINABLE_COLLATIONS)) {
      if (IsPlainText(argument->GetReturnType())) {
        argument->SetReturnType(LogicalType::VARCHAR);
      }
      types[i] = argument->GetReturnType();
    }
  }
}

ResolvedFunction<BoundScalarFunction> Resolve(
  ClientContext& context, optional_ptr<Binder> binder,
  std::shared_ptr<const ScalarFunction> function, Call& call) {
  BoundScalarFunction bound{std::move(function)};
  auto& arguments = call.positional;
  Prepare(context, *bound.GetDefinition(), bound, call);
  if (binder && bound.GetCollationHandling() ==
                  FunctionCollationHandling::PUSH_COMBINABLE_COLLATIONS) {
    UseDefaultCollation(context, arguments);
  }

  std::unique_ptr<FunctionData> bind_data;
  if (bound.HasBindCallback()) {
    const auto count = arguments.size();
    BindScalarFunctionInput input{context, bound, arguments, binder};
    bind_data = bound.GetBindCallback()(input);
    RequireSameCount(bound, count, arguments.size());
    VerifyDeclaredResult(input, bound, bound.GetDefinition()->GetReturnType());
  }
  if (bound.IsParallelUnsafe() && binder) {
    binder->GetStatementProperties().parallel_unsafe = true;
  }
  switch (bound.GetCollationHandling()) {
    case FunctionCollationHandling::COMPARE_DISTINCT_ARGUMENTS:
    case FunctionCollationHandling::COMPARE_ARGUMENTS:
    case FunctionCollationHandling::IGNORE_COLLATIONS:
      break;
    case FunctionCollationHandling::PROPAGATE_COLLATIONS:
      PropagateCollation(bound, arguments);
      break;
    case FunctionCollationHandling::PUSH_COMBINABLE_COLLATIONS:
      PushCollations(context, bound, arguments);
      break;
  }
  Finish(context, binder, bound, arguments);
  return {.function = std::move(bound), .bind_data = std::move(bind_data)};
}

ResolvedFunction<BoundAggregateFunction> Resolve(
  ClientContext& context, optional_ptr<Binder> binder,
  std::shared_ptr<const AggregateFunction> function, Call& call) {
  BoundAggregateFunction bound{std::move(function)};
  auto& arguments = call.positional;
  Prepare(context, *bound.GetDefinition(), bound, call);

  std::unique_ptr<FunctionData> bind_data;
  if (bound.HasBindCallback()) {
    const auto count = arguments.size();
    BindAggregateFunctionInput input{context, bound, arguments, binder};
    bind_data = bound.GetBindCallback()(input);
    arguments.resize(std::min(bound.GetArguments().size(), arguments.size()));
    RequireSameCount(bound, count, arguments.size());
    VerifyDeclaredResult(input, bound, bound.GetDefinition()->GetReturnType());
  }
  Finish(context, binder, bound, arguments);
  return {.function = std::move(bound), .bind_data = std::move(bind_data)};
}

std::unique_ptr<BoundWindowExpression> BindWindow(
  ClientContext& context, optional_ptr<Binder> binder,
  std::shared_ptr<const WindowFunction> function, Call call,
  const std::vector<LogicalType>& order_types,
  const std::vector<LogicalType>& argument_order_types) {
  BoundWindowFunction bound{std::move(function)};
  auto& arguments = call.positional;
  Prepare(context, *bound.GetDefinition(), bound, call);

  std::unique_ptr<FunctionData> bind_data;
  if (bound.HasBindCallback()) {
    const auto declared = bound.GetArguments();
    const auto count = arguments.size();
    BindWindowFunctionInput input{context, bound, arguments, order_types,
                                  argument_order_types};
    bind_data = bound.GetBindCallback()(input);
    const auto& types = bound.GetArguments();
    arguments.resize(std::min(types.size(), arguments.size()));
    RequireSameCount(bound, count, arguments.size());
    auto logical = bound.GetLogicalArguments();
    for (idx_t i = 0; i < std::min(declared.size(), types.size()); ++i) {
      if (!declared[i].IsComplete() && types[i].IsComplete()) {
        logical[i] = types[i];
      }
    }
    bound.SetLogicalArguments(std::move(logical));
  }
  Finish(context, binder, bound, arguments);

  auto return_type = bound.GetReturnType();
  auto window = std::make_unique<BoundWindowExpression>(
    std::move(return_type), nullptr,
    std::make_unique<BoundWindowFunction>(std::move(bound)),
    std::move(bind_data));
  window->GetChildrenMutable() = std::move(arguments);
  return window;
}

bool ReturnsItsArgument(const BoundScalarFunction& function) {
  const auto* callback = function.GetFunctionCallback()
                           .target<decltype(&ScalarFunction::NopFunction)>();
  return callback && *callback == &ScalarFunction::NopFunction;
}

std::unique_ptr<Expression> BindScalar(
  ClientContext& context, optional_ptr<Binder> binder,
  std::shared_ptr<const ScalarFunction> function, Call call, bool is_operator) {
  auto resolved = Resolve(context, binder, std::move(function), call);
  if (ReturnsItsArgument(resolved.function)) {
    return std::move(call.positional.front());
  }
  auto bound = std::make_unique<BoundFunctionExpression>(
    std::move(resolved.function), std::move(call.positional),
    std::move(resolved.bind_data), is_operator);
  const auto& scalar = bound->Function();
  if (binder) {
    bound->SetScope(binder->GetRunScope());
    if (scalar.GetStability() == FunctionStability::CONSISTENT_WITHIN_QUERY) {
      binder->SetAlwaysRequireRebind();
    }
  }
  if (scalar.HasBindExpressionCallback()) {
    FunctionBindExpressionInput input{
      .context = context,
      .bound_function = bound->FunctionMutable(),
      .bind_data = bound->BindInfoMutable().get(),
      .children = bound->GetChildrenMutable(),
      .binder = binder,
    };
    if (auto replaced = scalar.GetBindExpressionCallback()(input)) {
      return replaced;
    }
  }
  return bound;
}

std::unique_ptr<Expression> NullResult(
  ClientContext& context, optional_ptr<Binder> binder,
  const std::shared_ptr<const ScalarFunction>& function, Call call) {
  const auto& declared = function->GetReturnType();
  if (declared.IsComplete()) {
    return NullOf(declared);
  }
  if (declared.id() == LogicalTypeId::DECIMAL) {
    return NullOf(NumericOf(context, *function, call));
  }
  BoundScalarFunction bound{function};
  if (!declared.IsTemplated()) {
    Arrange(*function, bound, call);
    return NullOf(
      TakesMember(context, bound, call.positional)
        ? BindScalar(context, binder, function, std::move(call), false)
            ->GetReturnType()
        : LogicalType{LogicalTypeId::SQLNULL});
  }
  Prepare(context, *function, bound, call);
  const auto& resolved = bound.GetReturnType();
  return NullOf(TypeVisitor::Contains(resolved, LogicalTypeId::SQLNULL)
                  ? LogicalType{LogicalTypeId::SQLNULL}
                  : resolved);
}

std::unique_ptr<Expression> BindChosen(
  ClientContext& context, optional_ptr<Binder> binder,
  const std::shared_ptr<const ScalarFunction>& function, Call call,
  bool is_operator) {
  const bool null_gives_null =
    function->GetNullHandling() == FunctionNullHandling::DEFAULT_NULL_HANDLING;
  const bool keep = function->HasBindExpressionCallback();
  if (null_gives_null &&
      (absl::c_any_of(std::span{call.positional},
                      [&](auto& argument) {
                        return FoldsToNull(context, argument, keep);
                      }) ||
       absl::c_any_of(std::span{call.named}, [&](auto& argument) {
         return FoldsToNull(context, argument.second, keep);
       }))) {
    return NullResult(context, binder, function, std::move(call));
  }
  std::unique_ptr<Expression> bound;
  try {
    bound = BindScalar(context, binder, function, std::move(call), is_operator);
  } catch (const irs::ParameterNotResolved&) {
    if (!binder || !binder->TryAssumeResultType()) {
      throw;
    }
    return BoundParameterExpression::OfResult(
      function->GetName(), DeclaredType(function->GetReturnType()));
  }
  if (null_gives_null) {
    if (keep) {
      FoldInputs(context, *bound, false);
    }
    return bound;
  }
  if (bound->GetExpressionClass() != ExpressionClass::BOUND_FUNCTION) {
    return bound;
  }
  auto& scalar = downCast<BoundFunctionExpression>(*bound);
  if (scalar.Function().GetNullHandling() ==
        FunctionNullHandling::DEFAULT_NULL_HANDLING &&
      absl::c_any_of(scalar.GetChildrenMutable(), [&](const auto& argument) {
        return FoldsToNull(context, *argument);
      })) {
    return NullOf(scalar.GetReturnType());
  }
  return bound;
}

std::unique_ptr<BoundAggregateExpression> BindAggregate(
  ClientContext& context, optional_ptr<Binder> binder,
  std::shared_ptr<const AggregateFunction> function, Call call,
  std::unique_ptr<Expression> filter, AggregateType type) {
  const auto handling = function->GetCollationHandling();
  if (handling == FunctionCollationHandling::COMPARE_ARGUMENTS ||
      (handling == FunctionCollationHandling::COMPARE_DISTINCT_ARGUMENTS &&
       type == AggregateType::DISTINCT)) {
    for (auto& argument : call.positional) {
      ExpressionBinder::PushCollation(context, argument,
                                      argument->GetReturnType(),
                                      CollationType::EQUALITY_COLLATIONS);
    }
  }
  auto resolved = Resolve(context, binder, std::move(function), call);
  return std::make_unique<BoundAggregateExpression>(
    std::move(resolved.function), std::move(call.positional), std::move(filter),
    std::move(resolved.bind_data), type);
}

template<typename Function>
auto ResolveCall(ClientContext& context, optional_ptr<Binder> binder,
                 std::shared_ptr<const Function> function,
                 std::vector<std::unique_ptr<Expression>>& arguments,
                 std::span<const Identifier> names) {
  Call call{std::move(arguments), names};
  auto resolved = Resolve(context, binder, std::move(function), call);
  arguments = std::move(call.positional);
  return resolved;
}

}  // namespace

FunctionBinder::FunctionBinder(Binder& binder) noexcept
  : _context{binder.context}, _binder{&binder} {}

Value FunctionBinder::CastToParameterType(ClientContext& context, Value value,
                                          const LogicalType& type) {
  if (NeedsCast(value.type(), type)) {
    return value.CastAs(context, type);
  }
  return value;
}

std::vector<std::pair<Identifier, std::unique_ptr<Expression>>>
FunctionBinder::WithNames(std::span<const FunctionArgument> arguments,
                          std::vector<std::unique_ptr<Expression>> bound) {
  std::vector<std::pair<Identifier, std::unique_ptr<Expression>>> named;
  named.reserve(arguments.size());
  for (const auto [argument, value] : std::views::zip(arguments, bound)) {
    // Only override the alias when the argument actually carries a name,
    // otherwise we would clobber the display alias the binding assigned (e.g.
    // clearing a column reference's name to its raw binding).
    if (!argument.GetName().empty()) {
      value->SetAlias(argument.GetName());
    }
    named.emplace_back(argument.GetName(), std::move(value));
  }
  return named;
}

LogicalType FunctionBinder::KeepCollations(const LogicalType& from,
                                           const LogicalType& to) {
  if (from.id() != to.id() ||
      !TypeVisitor::Contains(from, [](const LogicalType& part) {
        return !StringType::GetCollation(part).empty();
      })) {
    return to;
  }
  Collations collations;
  ExtractCollations(from, to, collations);
  return WithCollations(to, collations);
}

void FunctionBinder::DropDomain(ClientContext& context,
                                std::unique_ptr<Expression>& argument) {
  const auto base = argument->GetReturnType().Base();
  argument =
    BoundCastExpression::AddCastToType(context, std::move(argument), base);
}

void FunctionBinder::PlaceConstants(
  const SimpleFunction& function,
  const std::vector<std::unique_ptr<Expression>>& positional,
  const std::vector<std::pair<Identifier, std::unique_ptr<Expression>>>& named,
  std::vector<Value>& parameters,
  named_argument_map_t& named_parameters) const {
  const auto& signature = function.GetSignature();
  const auto places = signature.GetPositionalParameterCount();
  std::vector<const Expression*> by_name(named.empty() ? 0 : places);
  NamedPlaces named_places{signature, positional.size(), named.size()};
  for (const auto& [name, argument] : named) {
    const auto place = PlaceNamed(function, named_places, name, *argument);
    if (place.option) {
      named_parameters.insert(place.option->name,
                              PlaceOption(_context, *argument, *place.option));
      continue;
    }
    if (!place.parameter.IsValid()) {
      if (const auto* options = signature.GetTypedKwargs()) {
        ThrowUnknownOption(function, *options, name,
                           argument->GetQueryLocation());
      }
      named_parameters.insert(
        name,
        PlaceArgument(_context, *argument, signature.GetKwargs()->GetType()));
      continue;
    }
    const auto index = place.parameter.GetIndex();
    if (index < places) {
      by_name[index] = argument.get();
    } else {
      named_parameters.insert(
        name, PlaceArgument(_context, *argument,
                            signature.GetParameter(index).GetType()));
    }
  }

  parameters.reserve(std::max<size_t>(places, positional.size()));
  for (idx_t i = 0; i < places; ++i) {
    const auto& parameter = signature.GetParameter(i);
    const auto* argument = i < positional.size() ? positional[i].get()
                           : by_name.empty()     ? nullptr
                                                 : by_name[i];
    if (argument) {
      parameters.push_back(
        PlaceArgument(_context, *argument, parameter.GetType()));
      continue;
    }
    const auto* value = parameter.GetDefaultValue();
    SDB_ENSURE(value, "missing value for parameter ", parameter.GetName(),
               " in function call to ", function.GetName());
    parameters.push_back(
      CastToParameterType(_context, *value, parameter.GetType()));
  }
  for (idx_t i = places; i < positional.size(); ++i) {
    parameters.push_back(
      PlaceArgument(_context, *positional[i], signature.GetArgs()->GetType()));
  }
  signature.FillNamedDefaults(_context, named_parameters);
}

std::unique_ptr<Expression> FunctionBinder::BindScalarFunction(
  std::string_view builtin, std::vector<std::unique_ptr<Expression>> children,
  std::unique_ptr<irs::pg::SqlErrorData>& error, bool is_operator) const {
  const auto* function =
    catalog::Builtins::Get().Find(catalog::Kind::ScalarFunction, builtin);
  SDB_ENSURE(function, "there is no builtin function ", builtin);
  return BindScalarFunction(*function, std::move(children), error, is_operator);
}

std::unique_ptr<Expression> FunctionBinder::BindScalarFunction(
  std::string_view builtin, std::vector<std::unique_ptr<Expression>> children,
  bool is_operator) const {
  std::unique_ptr<irs::pg::SqlErrorData> error;
  auto bound =
    BindScalarFunction(builtin, std::move(children), error, is_operator);
  if (!bound) {
    irs::ThrowSqlError(std::move(*error));
  }
  return bound;
}

std::unique_ptr<Expression> FunctionBinder::BindScalarFunction(
  const catalog::Object& function,
  std::vector<std::unique_ptr<Expression>> children,
  std::unique_ptr<irs::pg::SqlErrorData>& error, bool is_operator) const {
  const auto& functions =
    function.As<catalog::ScalarFunctionDefinition>().functions;
  if (TakesAliasesAsNames(functions)) {
    std::vector<std::pair<Identifier, std::unique_ptr<Expression>>> arguments;
    arguments.reserve(children.size());
    for (auto& child : children) {
      arguments.emplace_back(Identifier{}, std::move(child));
    }
    return BindScalarFunction(function, std::move(arguments), error,
                              is_operator);
  }
  ArgumentTypes types;
  types.reserve(children.size());
  for (const auto& child : children) {
    types.push_back(ArgumentTypeOf({}, *child));
  }
  const bool has_unknown_value = absl::c_any_of(
    children, [](const auto& child) { return HasAnUnknownValue(*child); });
  const auto chosen = ChooseOverload(
    _context, functions.name, functions, types, error,
    has_unknown_value ? Inference::None : InferenceOf(is_operator));
  if (!chosen.IsValid()) {
    return nullptr;
  }
  Execute(_context, _binder, function);
  return BindChosen(_context, _binder,
                    functions.GetFunctionByOffset(chosen.GetIndex()),
                    Call{std::move(children)}, is_operator);
}

std::unique_ptr<Expression> FunctionBinder::BindScalarFunction(
  const catalog::Object& function,
  std::vector<std::pair<Identifier, std::unique_ptr<Expression>>> arguments,
  std::unique_ptr<irs::pg::SqlErrorData>& error, bool is_operator) const {
  const auto& functions =
    function.As<catalog::ScalarFunctionDefinition>().functions;
  if (TakesAliasesAsNames(functions) &&
      absl::c_all_of(arguments, [](const auto& argument) {
        return !argument.first.empty() || !argument.second->GetAlias().empty();
      })) {
    for (auto& [name, argument] : arguments) {
      if (name.empty()) {
        name = argument->GetAlias();
      }
    }
  }
  const auto chosen = ChooseForCall(_context, functions, arguments, error,
                                    InferenceOf(is_operator));
  if (!chosen.IsValid()) {
    return nullptr;
  }
  Execute(_context, _binder, function);
  return BindChosen(_context, _binder,
                    functions.GetFunctionByOffset(chosen.GetIndex()),
                    Call{std::move(arguments)}, is_operator);
}

std::unique_ptr<Expression> FunctionBinder::BindScalarFunction(
  std::shared_ptr<const ScalarFunction> function,
  std::vector<std::unique_ptr<Expression>> children, bool is_operator) const {
  return BindScalar(_context, _binder, std::move(function),
                    Call{std::move(children)}, is_operator);
}

std::unique_ptr<BoundAggregateExpression> FunctionBinder::BindAggregateFunction(
  std::shared_ptr<const AggregateFunction> function,
  std::vector<std::unique_ptr<Expression>> children,
  std::unique_ptr<Expression> filter, AggregateType type) const {
  return BindAggregate(_context, _binder, std::move(function),
                       Call{std::move(children)}, std::move(filter), type);
}

std::unique_ptr<BoundAggregateExpression> FunctionBinder::BindAggregateFunction(
  const catalog::Object& function,
  std::vector<std::pair<Identifier, std::unique_ptr<Expression>>> arguments,
  std::unique_ptr<irs::pg::SqlErrorData>& error,
  std::unique_ptr<Expression> filter, AggregateType type) const {
  const auto& functions = function.As<catalog::AggregateDefinition>().functions;
  const auto chosen = ChooseForCall(_context, functions, arguments, error);
  if (!chosen.IsValid()) {
    return nullptr;
  }
  Execute(_context, _binder, function);
  const auto overload = functions.GetFunctionByOffset(chosen.GetIndex());
  try {
    return BindAggregate(_context, _binder, overload,
                         Call{std::move(arguments)}, std::move(filter), type);
  } catch (const irs::ParameterNotResolved&) {
    if (!_binder || !_binder->TryAssumeResultType()) {
      throw;
    }
  }
  BoundAggregateFunction unresolved{overload};
  unresolved.SetReturnType(DeclaredType(overload->GetReturnType()));
  return std::make_unique<BoundAggregateExpression>(
    std::move(unresolved), std::vector<std::unique_ptr<Expression>>{}, nullptr,
    nullptr, type);
}

std::unique_ptr<BoundAggregateExpression> FunctionBinder::BindFirst(
  std::unique_ptr<Expression> value) const {
  auto first = GetBuiltinAggregateFunction(_context, FirstFun::Name,
                                           {value->GetReturnType()});
  std::vector<std::unique_ptr<Expression>> children;
  children.push_back(std::move(value));
  return BindAggregateFunction(std::move(first), std::move(children));
}

std::unique_ptr<BoundWindowExpression> FunctionBinder::BindWindowFunction(
  const WindowFunction& function,
  std::vector<std::unique_ptr<Expression>> children,
  const std::vector<LogicalType>& order_types,
  const std::vector<LogicalType>& argument_order_types) const {
  return BindWindow(
    _context, _binder, std::make_shared<const WindowFunction>(function),
    Call{std::move(children)}, order_types, argument_order_types);
}

std::unique_ptr<BoundWindowExpression> FunctionBinder::BindWindowFunction(
  const catalog::Object& function,
  std::vector<std::pair<Identifier, std::unique_ptr<Expression>>> arguments,
  std::unique_ptr<irs::pg::SqlErrorData>& error,
  const std::vector<LogicalType>& order_types,
  const std::vector<LogicalType>& argument_order_types) const {
  const auto& functions =
    function.As<catalog::WindowFunctionDefinition>().functions;
  const auto chosen = ChooseForCall(_context, functions, arguments, error);
  if (!chosen.IsValid()) {
    return nullptr;
  }
  Execute(_context, _binder, function);
  return BindWindow(
    _context, _binder, functions.GetFunctionByOffset(chosen.GetIndex()),
    Call{std::move(arguments)}, order_types, argument_order_types);
}

ResolvedFunction<BoundScalarFunction> FunctionBinder::ResolveFunction(
  std::shared_ptr<const ScalarFunction> function,
  std::vector<std::unique_ptr<Expression>>& arguments,
  std::span<const Identifier> names) const {
  return ResolveCall(_context, _binder, std::move(function), arguments, names);
}

ResolvedFunction<BoundAggregateFunction> FunctionBinder::ResolveFunction(
  std::shared_ptr<const AggregateFunction> function,
  std::vector<std::unique_ptr<Expression>>& arguments,
  std::span<const Identifier> names) const {
  return ResolveCall(_context, _binder, std::move(function), arguments, names);
}

}  // namespace duckdb
