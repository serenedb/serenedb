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

#include <span>
#include <string>
#include <utility>
#include <vector>

#include "iresearch/types/name/identifier.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/error/query_location.hpp"
#include "iresearch/utils/memory/optional_ptr.hpp"
#include "server/catalog/object.hpp"
#include "server/catalog/oid.hpp"
#include "server/function/function.hpp"
#include "server/function/set_base.hpp"

namespace duckdb {

class ClientContext;

class TypeArgument {
 public:
  TypeArgument(std::string name, Value value, QueryLocation location = {})
    : _name{std::move(name)},
      _value{std::move(value)},
      _query_location{location} {}
  TypeArgument(std::string name, LogicalType type, QueryLocation location)
    : _name{std::move(name)},
      _value{LogicalType::TYPE()},
      _type{std::move(type)},
      _query_location{location} {}

  bool HasName() const noexcept { return !_name.empty(); }
  const std::string& GetName() const noexcept { return _name; }
  QueryLocation GetQueryLocation() const noexcept { return _query_location; }

  bool IsTypeArgument() const noexcept { return _type.IsValid(); }
  LogicalType GetTypeArgument() const {
    return IsTypeArgument() ? _type : TypeValue::GetType(_value);
  }
  const Value& GetValue() const noexcept {
    SDB_ASSERT(!IsTypeArgument());
    return _value;
  }
  const LogicalType& GetType() const noexcept { return _value.type(); }

 private:
  std::string _name;
  Value _value;
  LogicalType _type;
  QueryLocation _query_location;
};

struct BindLogicalTypeInput {
  QueryLocation GetLocation(idx_t modifier) const {
    const auto location = modifier < modifiers.size()
                            ? modifiers[modifier].GetQueryLocation()
                            : query_location;
    return location.IsValid() ? location : query_location;
  }

  optional_ptr<ClientContext> context;
  const LogicalType& base_type;
  std::span<const TypeArgument> modifiers;
  QueryLocation query_location;
};

using bind_logical_type_function_t =
  LogicalType (*)(BindLogicalTypeInput& input);

class TypeConstructor : public SimpleFunction {
 public:
  TypeConstructor(Identifier name, FunctionSignature signature,
                  bind_logical_type_function_t bind);
  TypeConstructor(FunctionSignature signature,
                  bind_logical_type_function_t bind)
    : TypeConstructor{Identifier{}, std::move(signature), bind} {}

  static FunctionSignature Signature();
  static TypeConstructor Identity(Identifier name);
  static TypeConstructor Collation(Identifier name);
  static TypeConstructor Unchecked(Identifier name,
                                   bind_logical_type_function_t bind);

  LogicalType Bind(BindLogicalTypeInput input) const { return _bind(input); }

 private:
  bind_logical_type_function_t _bind;
};

class TypeConstructorSet : public FunctionSet<TypeConstructor> {
 public:
  using FunctionSet::FunctionSet;

  LogicalType Bind(optional_ptr<ClientContext> context,
                   const LogicalType& base_type,
                   const std::vector<TypeArgument>& arguments,
                   QueryLocation location = {}) const;
};

LogicalType TypeOf(const sdb::catalog::Object& object,
                   sdb::catalog::Oid oid = 0);
LogicalType BindType(optional_ptr<ClientContext> context,
                     const sdb::catalog::Object& object,
                     const std::vector<TypeArgument>& arguments,
                     QueryLocation location = {});

}  // namespace duckdb
