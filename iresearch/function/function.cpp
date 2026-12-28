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

#include "iresearch/function/function.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include "iresearch/common/exception.hpp"
#include "iresearch/common/sql_identifier.hpp"
#include "iresearch/common/types/hash.hpp"
#include "iresearch/execution/expression_executor.hpp"
#include "iresearch/function/function_binder.hpp"
#include "iresearch/pg/catalog/builtin_types.hpp"
#include "iresearch/planner/expression/bound_cast_expression.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/pg/errcodes.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

namespace duckdb {
namespace {

using Names = irs::containers::FlatHashSet<std::string_view>;

void RequireNew(Names& names, std::string_view name) {
  SDB_ENSURE(names.insert(name).second, "name \"", name,
             "\" is declared twice in a function signature");
}

std::string ArgumentText(const BindFunctionInput& input,
                         std::string_view function, idx_t index) {
  const auto name = input.GetArgumentName(index);
  return absl::StrCat(
    name.empty()
      ? absl::StrCat("Argument #", index + 1)
      : absl::StrCat("The ", SQLQuotedIdentifier::ToString(name), " argument"),
    " in function ", SQLQuotedIdentifier::ToString(function));
}

bool IsUnresolved(const Expression& argument) {
  return argument.HasParameter() || argument.GetReturnType().IsUnknown();
}

}  // namespace

std::unique_ptr<FunctionData> TableFunctionData::Copy() const {
  return nullptr;
}

std::string FunctionParameter::ToString() const {
  const std::string_view prefix =
    _kind == FunctionParameterKind::VAR_POSITIONAL ? "*"
    : _kind == FunctionParameterKind::VAR_KEYWORD  ? "**"
                                                   : "";
  auto result =
    absl::StrCat(prefix, SQLIdentifier::ToString(_name), " ", _type.ToString());
  if (_default) {
    absl::StrAppend(&result, " := ", _default->ToString());
  }
  return result;
}

TypedKwargs TypedKwargs::Merge(const TypedKwargs& other) const {
  auto result = *this;
  result._options.append_range(other._options);
  return result;
}

const TypedKwarg* TypedKwargs::Find(std::string_view name) const noexcept {
  const auto option = absl::c_find_if(_options, [&](const TypedKwarg& each) {
    return each.name == name || absl::c_linear_search(each.aliases, name);
  });
  return option == _options.end() ? nullptr : &*option;
}

std::vector<std::string_view> TypedKwargs::GetNames() const {
  std::vector<std::string_view> names;
  for (const auto& option : _options) {
    names.push_back(option.name);
    names.append_range(option.aliases);
  }
  return names;
}

void TypedKwargs::Verify() const {
  Names names;
  for (const auto name : GetNames()) {
    RequireNew(names, name);
  }
}

FunctionSignature::FunctionSignature(std::vector<LogicalType> arguments,
                                     LogicalType return_type)
  : _return_type{std::move(return_type)} {
  _parameters.reserve(arguments.size());
  for (auto& argument : arguments) {
    AddParameter(std::move(argument));
  }
}

const FunctionParameter* FunctionSignature::Find(
  FunctionParameterKind kind) const noexcept {
  const auto parameter = absl::c_find_if(
    _parameters,
    [&](const FunctionParameter& each) { return each.GetKind() == kind; });
  return parameter == _parameters.end() ? nullptr : &*parameter;
}

FunctionSignature& FunctionSignature::AddTypedKwargs(Identifier name,
                                                     TypedKwargs options) {
  _typed_kwargs = std::make_shared<const TypedKwargs>(std::move(options));
  return AddKwargs(std::move(name), LogicalType::ANY);
}

FunctionSignature& FunctionSignature::WithTypedKwargs(
  Identifier name, absl::FunctionRef<void(TypedKwargs&)> configure) {
  TypedKwargs options;
  configure(options);
  return AddTypedKwargs(std::move(name), std::move(options));
}

FunctionSignature& FunctionSignature::ExtendTypedKwargs(
  absl::FunctionRef<void(TypedKwargs&)> configure) {
  SDB_ASSERT(_typed_kwargs);
  auto options = *_typed_kwargs;
  configure(options);
  _typed_kwargs = std::make_shared<const TypedKwargs>(std::move(options));
  return *this;
}

optional_idx FunctionSignature::GetParameterIndexByName(
  std::string_view name) const noexcept {
  for (idx_t i = 0; i < _parameters.size(); ++i) {
    if (_parameters[i].AcceptsName() && _parameters[i].GetName() == name) {
      return i;
    }
  }
  return {};
}

idx_t FunctionSignature::GetPositionalParameterCount() const noexcept {
  idx_t count = 0;
  while (count < _parameters.size() && _parameters[count].AcceptsPosition()) {
    ++count;
  }
  return count;
}

idx_t FunctionSignature::GetPositionalOnlyParameterCount() const noexcept {
  idx_t count = 0;
  while (count < _parameters.size() &&
         _parameters[count].GetKind() ==
           FunctionParameterKind::POSITIONAL_ONLY) {
    ++count;
  }
  return count;
}

idx_t FunctionSignature::GetRequiredParameterCount() const noexcept {
  return static_cast<idx_t>(
    absl::c_count_if(_parameters, [](const FunctionParameter& parameter) {
      return !parameter.IsVariadic() && !parameter.HasDefaultValue();
    }));
}

std::string FunctionSignature::ToString() const {
  const auto positional_only = GetPositionalOnlyParameterCount();
  bool needs_star = !GetArgs();
  std::string result{"("};
  for (idx_t i = 0; i < _parameters.size(); ++i) {
    if (i != 0) {
      result += ", ";
      if (i == positional_only) {
        result += "/, ";
      }
    }
    if (needs_star &&
        _parameters[i].GetKind() == FunctionParameterKind::KEYWORD_ONLY) {
      result += "*, ";
      needs_star = false;
    }
    result += _parameters[i].ToString();
  }
  if (positional_only != 0 && positional_only == _parameters.size()) {
    result += ", /";
  }
  result += ")";
  if (_return_type.IsValid()) {
    absl::StrAppend(&result, " -> ", _return_type.ToString());
  }
  return result;
}

bool FunctionSignature::IsSameOverload(const FunctionSignature& other) const {
  const auto is_ordered = [](const FunctionParameter& parameter) {
    return parameter.GetKind() != FunctionParameterKind::KEYWORD_ONLY;
  };
  const auto same_place = [](const FunctionParameter& left,
                             const FunctionParameter& right) {
    return left.AcceptsPosition() == right.AcceptsPosition() &&
           (left.AcceptsPosition() || left.GetKind() == right.GetKind()) &&
           left.GetType() == right.GetType();
  };
  auto left = _parameters.begin();
  auto right = other._parameters.begin();
  while (true) {
    left = std::find_if(left, _parameters.end(), is_ordered);
    right = std::find_if(right, other._parameters.end(), is_ordered);
    if (left == _parameters.end() || right == other._parameters.end()) {
      break;
    }
    if (!same_place(*left++, *right++)) {
      return false;
    }
  }
  if (left != _parameters.end() || right != other._parameters.end()) {
    return false;
  }
  const auto has = [](const FunctionSignature& signature,
                      const FunctionParameter& keyword) {
    return absl::c_any_of(
      signature._parameters, [&](const FunctionParameter& parameter) {
        return parameter.GetKind() == FunctionParameterKind::KEYWORD_ONLY &&
               parameter.GetName() == keyword.GetName() &&
               parameter.GetType() == keyword.GetType();
      });
  };
  return _parameters.size() == other._parameters.size() &&
         absl::c_all_of(_parameters, [&](const FunctionParameter& parameter) {
           return is_ordered(parameter) || has(other, parameter);
         });
}

const LogicalType& FunctionSignature::LambdaSourceType() {
  static const auto kType =
    LogicalType::Builtin(LogicalType::VARCHAR, irs::pg::kSdbLambda, "lambda");
  return kType;
}

void FunctionSignature::FillNamedDefaults(
  ClientContext& context, named_argument_map_t& named_parameters) const {
  named_argument_map_t result;
  for (const auto& parameter : _parameters) {
    if (parameter.GetKind() != FunctionParameterKind::KEYWORD_ONLY) {
      continue;
    }
    const auto given = named_parameters.find(parameter.GetName());
    if (given != named_parameters.end()) {
      result.insert(parameter.GetName(), std::move(given->second));
    } else if (const auto* value = parameter.GetDefaultValue()) {
      result.insert(parameter.GetName(),
                    FunctionBinder::CastToParameterType(context, *value,
                                                        parameter.GetType()));
    }
  }
  if (result.empty()) {
    return;
  }
  for (auto& [name, value] : named_parameters) {
    if (!result.contains(name)) {
      result.insert(name, std::move(value));
    }
  }
  named_parameters = std::move(result);
}

void FunctionSignature::Verify() const {
  Names names;
  auto last = FunctionParameterKind::POSITIONAL_ONLY;
  bool has_default = false;
  for (const auto& parameter : _parameters) {
    RequireNew(names, parameter.GetName());
    const auto kind = parameter.GetKind();
    SDB_ENSURE(kind > last || (kind == last && !parameter.IsVariadic()),
               "parameter \"", parameter.ToString(),
               "\" is declared after a parameter of a later kind");
    last = kind;
    SDB_ENSURE(!parameter.IsVariadic() || !parameter.HasDefaultValue(),
               "variadic parameter \"", parameter.ToString(),
               "\" can't have a default");
    if (kind == FunctionParameterKind::STANDARD) {
      SDB_ENSURE(parameter.HasDefaultValue() || !has_default, "parameter \"",
                 parameter.GetName(),
                 "\" without a default follows one with a default");
      has_default = parameter.HasDefaultValue();
    }
  }
  if (!_typed_kwargs) {
    return;
  }
  SDB_ENSURE(GetKwargs(), "a signature with options needs \"**kwargs\"");
  _typed_kwargs->Verify();
  for (const auto& parameter : _parameters) {
    SDB_ENSURE(
      !parameter.AcceptsName() || !_typed_kwargs->Find(parameter.GetName()),
      "option \"", parameter.GetName(), "\" has the name of a parameter");
  }
}

std::string Function::CallToString(
  std::string_view name, std::span<const LogicalType> arguments,
  std::span<const std::pair<Identifier, LogicalType>> named_arguments) {
  auto result =
    absl::StrCat(name, "(", absl::StrJoin(arguments, ", ", ToStringFormatter()),
                 arguments.empty() || named_arguments.empty() ? "" : ", ");
  absl::StrAppend(
    &result,
    absl::StrJoin(named_arguments, ", ",
                  [](std::string* out, const auto& argument) {
                    absl::StrAppend(
                      out, SQLQuotedIdentifier::ToString(argument.first),
                      " := ", argument.second.ToString());
                  }),
    ")");
  return result;
}

SimpleFunction::SimpleFunction(Identifier name,
                               std::vector<LogicalType> arguments,
                               LogicalType return_type, LogicalType varargs)
  : Function{std::move(name)},
    signature{std::move(arguments), std::move(return_type)} {
  if (varargs.IsValid()) {
    signature.AddArgs("args", varargs).AddKwargs("kwargs", std::move(varargs));
  }
}

std::string SimpleFunction::ToString() const {
  return absl::StrCat(SQLIdentifier::ToString(name), signature.ToString());
}

BoundSimpleFunction::BoundSimpleFunction(const SimpleFunction& function)
  : name{function.GetName()},
    return_type{function.GetReturnType()},
    logical_return_type{return_type} {
  const auto& parameters = function.GetSignature().GetParameters();
  arguments.reserve(parameters.size());
  for (const auto& parameter : parameters) {
    if (!parameter.IsVariadic()) {
      arguments.push_back(parameter.GetType());
    }
  }
  positional_arguments = arguments.size();
  logical_arguments = arguments;
}

std::string BoundSimpleFunction::ToString() const {
  return absl::StrCat(Function::CallToString(name, arguments), " -> ",
                      return_type.ToString());
}

hash_t BoundSimpleFunction::Hash() const {
  auto hash = return_type.Hash();
  for (const auto& argument : arguments) {
    hash = CombineHash(hash, argument.Hash());
  }
  return hash;
}

std::string_view BindFunctionInput::GetArgumentName(
  idx_t index) const noexcept {
  if (!_signature) {
    return {};
  }
  const auto positional = _function.GetPositionalArgumentCount();
  if (index >= positional) {
    const auto& named = _function.GetNamedArguments();
    return index - positional < named.size()
             ? std::string_view{named[index - positional]}
             : std::string_view{};
  }
  if (index >= _signature->GetPositionalParameterCount()) {
    return {};
  }
  const auto& parameter = _signature->GetParameter(index);
  return parameter.IsNameGenerated() ? std::string_view{}
                                     : std::string_view{parameter.GetName()};
}

std::unique_ptr<Expression> BindFunctionInput::CastToParameter(
  idx_t index) const {
  const auto& types = _function.GetArguments();
  const auto& argument = *_arguments[index];
  if (index >= types.size() || !types[index].IsComplete() ||
      argument.GetReturnType() == types[index]) {
    return nullptr;
  }
  return BoundCastExpression::AddCastToType(_context, argument.Copy(),
                                            types[index]);
}

Value BindFunctionInput::GetConstant(idx_t index, bool accept_null) const {
#ifdef D_ASSERT_IS_ENABLED
  _requires_constant = true;
#endif
  SDB_ENSURE(index < _arguments.size(), "function ", _function.GetName(),
             " has no argument ", index);
  const auto& argument = *_arguments[index];
  if (IsUnresolved(argument)) {
    throw ParameterNotResolvedException();
  }
  if (!argument.IsFoldable()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG(ArgumentText(*this, _function.GetName(), index),
                            " must be a constant expression"),
                    CURSOR_POS(argument.GetQueryLocation().CursorPosition()));
  }
  const auto cast = CastToParameter(index);
  auto value =
    ExpressionExecutor::EvaluateScalar(_context, cast ? *cast : argument);
  if (!accept_null && value.IsNull()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_NULL_VALUE_NOT_ALLOWED),
                    ERR_MSG(ArgumentText(*this, _function.GetName(), index),
                            " must not be NULL"),
                    CURSOR_POS(argument.GetQueryLocation().CursorPosition()));
  }
  return value;
}

std::optional<Value> BindFunctionInput::TryGetConstant(idx_t index) const {
  if (index >= _arguments.size() || IsUnresolved(*_arguments[index]) ||
      !_arguments[index]->IsFoldable()) {
    return std::nullopt;
  }
  const auto cast = CastToParameter(index);
  Value value;
  if (!ExpressionExecutor::TryEvaluateFoldable(
        _context, cast ? *cast : *_arguments[index], value)) {
    return std::nullopt;
  }
  return value;
}

}  // namespace duckdb
