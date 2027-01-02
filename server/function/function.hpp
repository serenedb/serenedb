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

#pragma once

#include <absl/functional/function_ref.h>
#include <absl/strings/str_cat.h>

#include <algorithm>
#include <cstdint>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/types/cast/local_state.hpp"
#include "iresearch/types/geometry_type.hpp"
#include "iresearch/types/name/identifier.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "iresearch/utils/geo/pair_rule.hpp"
#include "iresearch/utils/memory/optional_ptr.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/optional_idx.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "iresearch/vector/executor/errors.hpp"
#include "server/catalog/rights/role_graph.hpp"
#include "server/catalog/role_capability.hpp"
#include "server/function/named_parameter_map.hpp"
#include "server/parser/qualified_name.hpp"
#include "server/parser/tree_delete.hpp"

namespace duckdb {

class ClientContext;
class Expression;

enum class FunctionNullHandling : uint8_t {
  DEFAULT_NULL_HANDLING,
  SPECIAL_HANDLING,
};

enum class FunctionStability : uint8_t {
  CONSISTENT,
  VOLATILE,
  CONSISTENT_WITHIN_QUERY,
};

enum class FunctionCollationHandling : uint8_t {
  PROPAGATE_COLLATIONS,
  PUSH_COMBINABLE_COLLATIONS,
  COMPARE_DISTINCT_ARGUMENTS,
  COMPARE_ARGUMENTS,
  IGNORE_COLLATIONS,
};

struct FunctionData : Castable {
  virtual ~FunctionData() = default;

  virtual std::unique_ptr<FunctionData> Copy() const = 0;
  virtual bool Equals(const FunctionData& other) const = 0;
  virtual bool ReadsParametersAtExecution() const { return false; }
  virtual bool IsPointRead() const { return false; }

  static bool Equals(const FunctionData* left, const FunctionData* right) {
    return left == right || (left && right && left->Equals(*right));
  }

  template<typename Target>
  Target& CastNoConst() const {
    return const_cast<Target&>(downCast<Target>(*this));
  }
};

struct TableFunctionData : FunctionData {
  std::unique_ptr<FunctionData> Copy() const override { return nullptr; }
  bool Equals(const FunctionData&) const override { return false; }

  std::vector<idx_t> column_ids;
};

struct FunctionParameters {
  std::vector<Value> values;
  named_argument_map_t named_parameters;
};

enum class FunctionParameterKind : uint8_t {
  POSITIONAL_ONLY,
  STANDARD,
  VAR_POSITIONAL,
  KEYWORD_ONLY,
  VAR_KEYWORD,
};

class FunctionParameter {
 public:
  FunctionParameter(
    Identifier name, LogicalType type, std::optional<Value> value = {},
    FunctionParameterKind kind = FunctionParameterKind::STANDARD)
    : _type{std::move(type)}, _kind{kind}, _name{std::move(name)} {
    if (value) {
      SetDefaultValue(std::move(*value));
    }
  }

  std::string ToString() const;

  const Identifier& GetName() const noexcept { return _name; }
  void SetName(Identifier name) {
    _name = std::move(name);
    _name_generated = false;
  }
  void SetGeneratedName(Identifier name) {
    _name = std::move(name);
    _name_generated = true;
  }
  bool IsNameGenerated() const noexcept { return _name_generated; }
  const LogicalType& GetType() const noexcept { return _type; }
  void SetType(LogicalType type) { _type = std::move(type); }

  const Value* GetDefaultValue() const noexcept { return _default.get(); }
  void SetDefaultValue(Value value) {
    _default = std::make_shared<const Value>(std::move(value));
  }
  bool HasDefaultValue() const noexcept { return static_cast<bool>(_default); }

  FunctionParameterKind GetKind() const noexcept { return _kind; }
  bool IsVariadic() const noexcept {
    return _kind == FunctionParameterKind::VAR_POSITIONAL ||
           _kind == FunctionParameterKind::VAR_KEYWORD;
  }
  bool AcceptsPosition() const noexcept {
    return _kind == FunctionParameterKind::STANDARD ||
           _kind == FunctionParameterKind::POSITIONAL_ONLY;
  }
  bool AcceptsName() const noexcept {
    return _kind == FunctionParameterKind::STANDARD ||
           _kind == FunctionParameterKind::KEYWORD_ONLY;
  }

 private:
  LogicalType _type;
  FunctionParameterKind _kind;
  bool _name_generated = false;
  Identifier _name;
  std::shared_ptr<const Value> _default;
};

struct TypedKwarg {
  Identifier name;
  LogicalType type;
  std::vector<Identifier> aliases;
};

class TypedKwargs {
 public:
  TypedKwargs& Add(Identifier name, LogicalType type) {
    _options.emplace_back(std::move(name), std::move(type));
    return *this;
  }
  TypedKwargs& Alias(Identifier alias) {
    SDB_ASSERT(!_options.empty());
    _options.back().aliases.push_back(std::move(alias));
    return *this;
  }

  TypedKwargs Merge(const TypedKwargs& other) const;
  const TypedKwarg* Find(std::string_view name) const noexcept;
  const std::vector<TypedKwarg>& GetOptions() const noexcept {
    return _options;
  }
  std::vector<std::string_view> GetNames() const;

  void Verify() const;

 private:
  std::vector<TypedKwarg> _options;
};

class FunctionSignature {
 public:
  FunctionSignature() = default;
  FunctionSignature(std::vector<FunctionParameter> parameters,
                    LogicalType return_type)
    : _parameters{std::move(parameters)},
      _return_type{std::move(return_type)} {}
  FunctionSignature(std::vector<LogicalType> arguments,
                    LogicalType return_type);

  std::string ToString() const;

  bool IsSameOverload(const FunctionSignature& other) const;

  template<typename Self>
  auto& GetParameter(this Self& self, idx_t index) noexcept {
    SDB_ASSERT(index < self._parameters.size());
    return self._parameters[index];
  }
  const std::vector<FunctionParameter>& GetParameters() const noexcept {
    return _parameters;
  }
  idx_t GetParameterCount() const noexcept { return _parameters.size(); }
  const LogicalType& GetReturnType() const noexcept { return _return_type; }
  void SetReturnType(LogicalType type) { _return_type = std::move(type); }

  bool IsVariadic() const noexcept { return GetArgs() || GetKwargs(); }
  const FunctionParameter* GetArgs() const noexcept {
    return Find(FunctionParameterKind::VAR_POSITIONAL);
  }
  const FunctionParameter* GetKwargs() const noexcept {
    return Find(FunctionParameterKind::VAR_KEYWORD);
  }
  const TypedKwargs* GetTypedKwargs() const noexcept {
    return _typed_kwargs.get();
  }

  FunctionSignature& AddParameter(
    Identifier name, LogicalType type, std::optional<Value> value = {},
    FunctionParameterKind kind = FunctionParameterKind::STANDARD) {
    _parameters.emplace_back(std::move(name), std::move(type), std::move(value),
                             kind);
    return *this;
  }
  FunctionSignature& AddParameter(LogicalType type) {
    auto name = Identifier{absl::StrCat("col", _parameters.size())};
    AddPositionalOnly({}, std::move(type));
    _parameters.back().SetGeneratedName(std::move(name));
    return *this;
  }
  FunctionSignature& AddKeywordOnly(Identifier name, LogicalType type,
                                    std::optional<Value> value = {}) {
    return AddParameter(std::move(name), std::move(type), std::move(value),
                        FunctionParameterKind::KEYWORD_ONLY);
  }
  FunctionSignature& AddPositionalOnly(Identifier name, LogicalType type) {
    return AddParameter(std::move(name), std::move(type), {},
                        FunctionParameterKind::POSITIONAL_ONLY);
  }
  FunctionSignature& AddArgs(Identifier name, LogicalType type) {
    return AddParameter(std::move(name), std::move(type), {},
                        FunctionParameterKind::VAR_POSITIONAL);
  }
  FunctionSignature& AddKwargs(Identifier name, LogicalType type) {
    return AddParameter(std::move(name), std::move(type), {},
                        FunctionParameterKind::VAR_KEYWORD);
  }
  FunctionSignature& AddTypedKwargs(Identifier name, TypedKwargs options);
  FunctionSignature& WithTypedKwargs(
    Identifier name, absl::FunctionRef<void(TypedKwargs&)> configure);
  FunctionSignature& ExtendTypedKwargs(
    absl::FunctionRef<void(TypedKwargs&)> configure);

  optional_idx GetParameterIndexByName(std::string_view name) const noexcept;
  idx_t GetPositionalParameterCount() const noexcept;
  idx_t GetPositionalOnlyParameterCount() const noexcept;
  idx_t GetRequiredParameterCount() const noexcept;

  void FillNamedDefaults(ClientContext& context,
                         named_argument_map_t& named_parameters) const;

  void Verify() const;

  bool IsTypeScoped() const noexcept { return _type_scoped; }
  void SetTypeScoped() noexcept { _type_scoped = true; }
  bool IsRecordResult() const noexcept { return _record_result; }
  void SetRecordResult() noexcept { _record_result = true; }

  static const LogicalType& LambdaSourceType();

 private:
  const FunctionParameter* Find(FunctionParameterKind kind) const noexcept;

  std::vector<FunctionParameter> _parameters;
  std::shared_ptr<const TypedKwargs> _typed_kwargs;
  LogicalType _return_type;
  bool _type_scoped = false;
  bool _record_result = false;
};

class Function {
 public:
  explicit Function(Identifier name) : name{std::move(name)} {}

  const Identifier& GetName() const noexcept { return name; }
  void SetName(Identifier value) { name = std::move(value); }

  static std::string CallToString(
    std::string_view name, std::span<const LogicalType> arguments,
    std::span<const std::pair<Identifier, LogicalType>> named_arguments = {});

  Identifier name;
};

class SimpleFunction : public Function {
 public:
  SimpleFunction(Identifier name, FunctionSignature signature)
    : Function{std::move(name)}, signature{std::move(signature)} {}
  SimpleFunction(Identifier name, std::vector<LogicalType> arguments,
                 LogicalType return_type,
                 LogicalType varargs = LogicalTypeId::INVALID);

  std::string ToString() const {
    return absl::StrCat(SQLIdentifier::ToString(name), signature.ToString());
  }

  template<typename Self>
  auto& GetSignature(this Self& self) noexcept {
    return self.signature;
  }

  void SetReturnType(LogicalType type) {
    signature.SetReturnType(std::move(type));
  }
  const LogicalType& GetReturnType() const noexcept {
    return signature.GetReturnType();
  }

  std::string_view alias_of;
  RoleCapability required_capability = RoleCapability::None;

 protected:
  FunctionSignature signature;
};

struct FunctionProperties {
  bool GetCaptureArgumentAliases() const noexcept {
    return capture_argument_aliases;
  }
  bool RequiresExpressionNames() const noexcept {
    return requires_expression_names;
  }
  void SetRequiresExpressionNames(bool value) noexcept {
    requires_expression_names = value;
  }

  bool operator==(const FunctionProperties&) const = default;

  const irs::geo::PairRule* pair_rule = nullptr;
  FunctionStability stability = FunctionStability::CONSISTENT;
  FunctionNullHandling null_handling =
    FunctionNullHandling::DEFAULT_NULL_HANDLING;
  FunctionErrors errors = FunctionErrors::CANNOT_ERROR;
  FunctionCollationHandling collation_handling =
    FunctionCollationHandling::PROPAGATE_COLLATIONS;
  GeometryAxes read_axes;
  bool capture_argument_aliases = false;
  bool requires_expression_names = false;
  bool requires_ordered_execution = false;
  bool parallel_unsafe = false;
  bool lazy_arguments = false;
  bool planner_only = false;
  bool defined_by_callbacks = false;
};

template<typename Properties>
class WithProperties {
 public:
  template<typename Self>
  auto& GetProperties(this Self& self) noexcept {
    return self.properties;
  }
  void SetProperties(const Properties& value) noexcept { properties = value; }

  FunctionStability GetStability() const noexcept {
    return properties.stability;
  }
  void SetStability(FunctionStability value) noexcept {
    properties.stability = value;
  }
  void SetVolatile() noexcept { SetStability(FunctionStability::VOLATILE); }

  FunctionNullHandling GetNullHandling() const noexcept {
    return properties.null_handling;
  }
  void SetNullHandling(FunctionNullHandling value) noexcept {
    properties.null_handling = value;
  }

  FunctionErrors GetErrorMode() const noexcept { return properties.errors; }
  void SetErrorMode(FunctionErrors value) noexcept {
    properties.errors = value;
  }
  void SetFallible() noexcept {
    SetErrorMode(FunctionErrors::CAN_THROW_RUNTIME_ERROR);
  }

  bool IsDefinedByCallbacks() const noexcept {
    return properties.defined_by_callbacks;
  }
  void SetDefinedByCallbacks() noexcept {
    properties.defined_by_callbacks = true;
  }

  GeometryAxes GetReadAxes() const noexcept { return properties.read_axes; }
  void SetReadAxes(GeometryAxes value) noexcept {
    properties.read_axes = value;
  }

  const irs::geo::PairRule* GetPairRule() const noexcept {
    return properties.pair_rule;
  }
  void SetPairRule(const irs::geo::PairRule* value) noexcept {
    properties.pair_rule = value;
  }

  FunctionCollationHandling GetCollationHandling() const noexcept {
    return properties.collation_handling;
  }
  void SetCollationHandling(FunctionCollationHandling value) noexcept {
    properties.collation_handling = value;
  }

 protected:
  Properties properties;
};

template<typename Info>
class WithFunctionInfo {
 public:
  bool HasExtraFunctionInfo() const noexcept {
    return static_cast<bool>(function_info);
  }
  Info& GetExtraFunctionInfo() const noexcept {
    SDB_ASSERT(function_info);
    return *function_info;
  }
  const std::shared_ptr<Info>& GetFunctionInfo() const noexcept {
    return function_info;
  }
  void SetExtraFunctionInfo(std::shared_ptr<Info> info) noexcept {
    function_info = std::move(info);
  }
  template<typename T, typename... Args>
  void SetExtraFunctionInfo(Args&&... args) {
    function_info = std::make_shared<T>(std::forward<Args>(args)...);
  }

 protected:
  WithFunctionInfo() = default;
  explicit WithFunctionInfo(Info* borrowed) noexcept
    : function_info{std::shared_ptr<Info>{}, borrowed} {}

  std::shared_ptr<Info> function_info;
};

class BoundSimpleFunction {
 public:
  const Identifier& GetName() const noexcept { return name; }
  void SetName(Identifier value) { name = std::move(value); }
  template<typename Self>
  std::string_view GetPrimaryName(this const Self& self) noexcept {
    const auto& definition = *self.GetDefinition();
    return definition.alias_of.empty() || self.name != definition.name
             ? std::string_view{self.name}
             : definition.alias_of;
  }

  std::string ToString() const;
  template<typename H>
  friend H AbslHashValue(H state, const BoundSimpleFunction& function) {
    return H::combine(std::move(state), function.arguments,
                      function.positional_arguments, function.named_arguments,
                      function.return_type);
  }

  template<typename Self>
  auto& GetArguments(this Self& self) noexcept {
    return self.arguments;
  }
  idx_t GetPositionalArgumentCount() const noexcept {
    return positional_arguments;
  }
  const std::vector<Identifier>& GetNamedArguments() const noexcept {
    return named_arguments;
  }
  void SetNamedArguments(idx_t positional, std::vector<Identifier> named) {
    positional_arguments = positional;
    named_arguments = std::move(named);
  }

  template<typename Self>
  auto& GetReturnType(this Self& self) noexcept {
    return self.return_type;
  }
  void SetReturnType(LogicalType type) { return_type = std::move(type); }

  const std::vector<LogicalType>& GetLogicalArguments() const noexcept {
    return logical_arguments;
  }
  void SetLogicalArguments(std::vector<LogicalType> types) {
    logical_arguments = std::move(types);
  }
  const LogicalType& GetLogicalReturnType() const noexcept {
    return logical_return_type;
  }
  void SetLogicalReturnType(LogicalType type) {
    logical_return_type = std::move(type);
  }

 protected:
  BoundSimpleFunction() = default;
  explicit BoundSimpleFunction(const SimpleFunction& function);

  bool HasSameCall(const BoundSimpleFunction& other) const {
    return arguments == other.arguments &&
           positional_arguments == other.positional_arguments &&
           named_arguments == other.named_arguments &&
           return_type == other.return_type;
  }

  Identifier name;
  std::vector<LogicalType> arguments;
  idx_t positional_arguments = 0;
  std::vector<Identifier> named_arguments;
  LogicalType return_type;
  std::vector<LogicalType> logical_arguments;
  LogicalType logical_return_type;
};

inline void RequireKnown(const LogicalType& type) {
  if (type.IsUnknown()) {
    throw irs::ParameterNotResolved{};
  }
}

class BindFunctionInput {
 public:
  BindFunctionInput(ClientContext& context, const BoundSimpleFunction& function,
                    std::vector<std::unique_ptr<Expression>>& arguments,
                    const FunctionSignature* signature = nullptr) noexcept
    : _context{context},
      _function{function},
      _arguments{arguments},
      _signature{signature} {}

  ClientContext& GetClientContext() const noexcept { return _context; }
  std::vector<std::unique_ptr<Expression>>& GetArguments() const noexcept {
    return _arguments;
  }
  std::string_view GetArgumentName(idx_t index) const noexcept;

  void RequireKnownTypes() const;

  Value GetConstant(idx_t index, bool accept_null = true) const;
  Value GetNonNullConstant(idx_t index) const {
    return GetConstant(index, false);
  }
  std::optional<Value> TryGetConstant(idx_t index) const;

#ifdef DEBUG
  bool RequiresConstant() const noexcept { return _requires_constant; }
#endif

 private:
  std::unique_ptr<Expression> CastToParameter(idx_t index) const;

  ClientContext& _context;
  const BoundSimpleFunction& _function;
  std::vector<std::unique_ptr<Expression>>& _arguments;
  const FunctionSignature* _signature;
#ifdef DEBUG
  mutable bool _requires_constant = false;
#endif
};

}  // namespace duckdb
