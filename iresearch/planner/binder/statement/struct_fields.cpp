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

#include "iresearch/planner/binder/statement/struct_fields.hpp"

#include <absl/algorithm/container.h>

#include <ranges>
#include <utility>
#include <vector>

#include "catalog/statement/describe.h"
#include "iresearch/parser/expression/constant_expression.hpp"
#include "iresearch/parser/expression/function_expression.hpp"
#include "iresearch/utils/pg/errcodes.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

namespace duckdb {
namespace {

using Fields = child_list_t<LogicalType>;

Fields FieldsOf(const LogicalType& type) {
  switch (type.id()) {
    case LogicalTypeId::STRUCT:
      return StructType::GetChildTypes(type);
    case LogicalTypeId::LIST:
      return {{Identifier{"list"}, ListType::GetChildType(type)}};
    case LogicalTypeId::MAP:
      return {{Identifier{"key"}, MapType::KeyType(type)},
              {Identifier{"value"}, MapType::ValueType(type)}};
    default:
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
        ERR_MSG("cannot change a field inside of type ", type.ToString()));
  }
}

Value Nested(const Identifier& field, Value mapping) {
  return Value::TUPLE({Value{std::string{field}}, std::move(mapping)});
}

Value MappingOf(const Identifier& field, const LogicalType& type) {
  if (!type.IsNested()) {
    return Value{std::string{field}};
  }
  child_list_t<Value> mapping;
  for (const auto& [name, of] : FieldsOf(type)) {
    mapping.emplace_back(name, MappingOf(name, of));
  }
  return Nested(field, Value::STRUCT(std::move(mapping)));
}

std::unique_ptr<ParsedExpression> Pack(
  const Identifier& field, std::unique_ptr<ParsedExpression> value) {
  std::vector<FunctionArgument> arguments;
  arguments.emplace_back(field, std::move(value));
  return FunctionExpression::Builtin(Identifier{"struct_pack"},
                                     std::move(arguments));
}

class FieldChange final {
 public:
  FieldChange(std::span<const Identifier> path, const FieldAction& action,
              bool tolerate)
    : _path{path},
      _added{std::get_if<AddedField>(&action)},
      _renamed{std::get_if<RenamedField>(&action)},
      _tolerate{tolerate} {}

  std::optional<ChangedStruct> In(const LogicalType& type, size_t depth) const {
    const auto& field = _path[depth + 1];
    const bool last = depth + 2 == _path.size();
    if (!type.IsNested()) {
      ThrowNotNested(_path[depth]);
    }
    if (last && type.id() != LogicalTypeId::STRUCT) {
      ThrowNotStruct(_path[depth]);
    }
    Fields fields;
    child_list_t<Value> mapping;
    std::unique_ptr<ParsedExpression> added;
    bool found = false;
    for (const auto& [name, of] : FieldsOf(type)) {
      if (type.id() == LogicalTypeId::LIST ? field != "element"
                                           : field != name) {
        fields.emplace_back(name, of);
        mapping.emplace_back(name, MappingOf(name, of));
        continue;
      }
      found = true;
      if (!last) {
        auto inner = In(of, depth + 1);
        if (!inner) {
          return std::nullopt;
        }
        if (inner->added) {
          added = Pack(name, std::move(inner->added));
        }
        fields.emplace_back(name, std::move(inner->type));
        mapping.emplace_back(name, Nested(name, std::move(inner->mapping)));
      } else if (_renamed) {
        fields.emplace_back(_renamed->name, of);
        mapping.emplace_back(_renamed->name, MappingOf(name, of));
      }
    }
    if (last && _added) {
      if (found) {
        return Exists(_path[depth]);
      }
      fields.emplace_back(field, _added->value.type());
      added = Pack(field, ConstantExpression::FromValue(_added->value));
    } else if (!found) {
      return Missing(field, _path[depth], fields);
    }
    if (last) {
      CheckFields(fields);
    }
    return ChangedStruct{
      .type = LogicalType::ConstructNestedType(type, std::move(fields)),
      .mapping = Value::STRUCT(std::move(mapping)),
      .added = std::move(added),
    };
  }

 private:
  [[noreturn]] void ThrowNotNested(const Identifier& container) const {
    if (_added) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_WRONG_OBJECT_TYPE),
                      ERR_MSG("Column \"", container,
                              "\" is not a nested type, ADD COLUMN can only be "
                              "used on nested types"));
    }
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_WRONG_OBJECT_TYPE),
                    ERR_MSG("Cannot ", Verb(), " field from column \"",
                            _path.front(), "\" - not a nested type"));
  }

  [[noreturn]] void ThrowNotStruct(const Identifier& container) const {
    if (_added) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_WRONG_OBJECT_TYPE),
                      ERR_MSG("Column \"", container,
                              "\" is not a struct - ALTER TABLE can only add "
                              "fields to structs"));
    }
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_WRONG_OBJECT_TYPE),
                    ERR_MSG("Cannot ", Verb(), " field \"", _path.back(),
                            "\" from column \"", _path.front(), "\" - ",
                            _renamed ? "can only rename fields inside a struct"
                                     : "it's not a struct"));
  }

  std::optional<ChangedStruct> Exists(const Identifier& container) const {
    if (_tolerate) {
      return std::nullopt;
    }
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_DUPLICATE_COLUMN),
      ERR_MSG("Duplicate field \"", _path.back(),
              "\" - field already exists in struct \"", container, "\""));
  }

  std::optional<ChangedStruct> Missing(const Identifier& field,
                                       const Identifier& container,
                                       const Fields& fields) const {
    if (_tolerate && !_added) {
      return std::nullopt;
    }
    const auto hint =
      sdb::catalog::CaseHint(fields | std::views::keys, field);
    if (_added) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
                      ERR_MSG("Sub-field \"", field,
                              "\" does not exist in column \"", container,
                              "\""),
                      ERR_HINT(hint));
    }
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
                    ERR_MSG("Cannot ", Verb(), " field \"", field,
                            "\" - it does not exist"),
                    ERR_HINT(hint));
  }

  void CheckFields(const Fields& fields) const {
    if (fields.empty()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_TABLE_DEFINITION),
                      ERR_MSG("Cannot drop field \"", _path.back(),
                              "\" from column \"", _path.front(),
                              "\" - it is the last field of the struct"));
    }
    if (_renamed && absl::c_count_if(fields, [&](const auto& field) {
                      return field.first == _renamed->name;
                    }) > 1) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_DUPLICATE_COLUMN),
                      ERR_MSG("Cannot rename field \"", _path.back(),
                              "\" from column \"", _path.front(), "\" to \"",
                              _renamed->name,
                              "\" - a field with this name already exists"));
    }
  }

  std::string_view Verb() const noexcept {
    return _renamed ? "rename" : "drop";
  }

  std::span<const Identifier> _path;
  const AddedField* _added;
  const RenamedField* _renamed;
  bool _tolerate;
};

}  // namespace

std::unique_ptr<ParsedExpression> ChangedStruct::Convert(
  std::unique_ptr<ParsedExpression> value) const {
  std::vector<std::unique_ptr<ParsedExpression>> arguments;
  arguments.push_back(std::move(value));
  arguments.push_back(ConstantExpression::FromValue(Value{type}));
  arguments.push_back(ConstantExpression::FromValue(mapping));
  arguments.push_back(added ? added->Copy() : ConstantExpression::Null());
  return FunctionExpression::Builtin(Identifier{"remap_struct"},
                                     std::move(arguments));
}

std::optional<ChangedStruct> ChangeField(const LogicalType& type,
                                         std::span<const Identifier> path,
                                         const FieldAction& action,
                                         bool tolerate) {
  return FieldChange{path, action, tolerate}.In(type, 0);
}

}  // namespace duckdb
