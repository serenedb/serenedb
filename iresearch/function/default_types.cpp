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

#include "iresearch/function/default_types.hpp"

#include <absl/base/no_destructor.h>

#include <iterator>
#include <utility>
#include <vector>

#include "catalog/oid.h"
#include "iresearch/common/exception/binder_exception.hpp"
#include "iresearch/common/types/decimal.hpp"
#include "iresearch/common/types/geometry_crs.hpp"
#include "iresearch/common/vector/flat_vector.hpp"
#include "iresearch/common/vector/string_vector.hpp"
#include "iresearch/function/built_in_functions.hpp"
#include "iresearch/function/type_constructor.hpp"
#include "iresearch/main/settings.hpp"
#include "iresearch/pg/catalog/builtin_types.hpp"
#include "iresearch/pg/types/logical.hpp"
#include "iresearch/pg/types/mapping.hpp"
#include "iresearch/planner/expression_binder.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"

namespace duckdb {
namespace {

using sdb::catalog::BuiltinTypeDefinition;
using sdb::catalog::Oid;

using Constructors = void (*)(TypeConstructorSet& constructors);

FunctionSignature Modifier(const char* name, const LogicalType& type) {
  auto signature = TypeConstructor::Signature();
  signature.AddParameter(name, type);
  return signature;
}

int64_t IntegerOf(const BindLogicalTypeInput& input, idx_t modifier) {
  return input.modifiers[modifier].GetValue().GetValue<int64_t>();
}

LogicalType BaseType(BindLogicalTypeInput& input) { return input.base_type; }

void AddFloat(TypeConstructorSet& constructors) {
  constructors.AddFunction(TypeConstructor::Identity(constructors.name));
  constructors.AddFunction(TypeConstructor{
    Modifier("precision", LogicalType::BIGINT),
    [](BindLogicalTypeInput& input) -> LogicalType {
      const auto precision = IntegerOf(input, 0);
      if (precision < 1) {
        throw BinderException(
          input.GetLocation(0),
          "precision for type float must be at least 1 bit");
      }
      if (precision > 53) {
        throw BinderException(
          input.GetLocation(0),
          "precision for type float must be less than 54 bits");
      }
      return precision <= 24 ? LogicalType::FLOAT : LogicalType::DOUBLE;
    }});
}

void AddDecimal(TypeConstructorSet& constructors) {
  constructors.AddFunction(TypeConstructor::Identity(constructors.name));
  auto signature = Modifier("width", LogicalType::UTINYINT);
  signature.AddParameter("scale", LogicalType::UTINYINT, Value::UTINYINT(0));
  constructors.AddFunction(TypeConstructor{
    std::move(signature), [](BindLogicalTypeInput& input) -> LogicalType {
      const auto width = IntegerOf(input, 0);
      const auto scale = IntegerOf(input, 1);
      if (width < 1 || width > Decimal::MAX_WIDTH_DECIMAL) {
        throw BinderException(input.GetLocation(0),
                              "DECIMAL type width must be between 1 and %d",
                              Decimal::MAX_WIDTH_DECIMAL);
      }
      if (scale > width) {
        throw BinderException(
          input.GetLocation(1),
          "DECIMAL type scale cannot be greater than width");
      }
      return LogicalType::DECIMAL(static_cast<uint8_t>(width),
                                  static_cast<uint8_t>(scale));
    }});
}

int64_t TimestampPrecision(const BindLogicalTypeInput& input) {
  const auto precision = IntegerOf(input, 0);
  if (precision > 9) {
    throw BinderException(
      input.GetLocation(0),
      "TIMESTAMP only supports until nano-second precision (9)");
  }
  return precision;
}

void AddTimestamp(TypeConstructorSet& constructors) {
  constructors.AddFunction(TypeConstructor::Identity(constructors.name));
  constructors.AddFunction(
    TypeConstructor{Modifier("precision", LogicalType::UTINYINT),
                    [](BindLogicalTypeInput& input) -> LogicalType {
                      const auto precision = TimestampPrecision(input);
                      return precision == 0   ? LogicalType::TIMESTAMP_S
                             : precision <= 3 ? LogicalType::TIMESTAMP_MS
                             : precision <= 6 ? LogicalType::TIMESTAMP
                                              : LogicalType::TIMESTAMP_NS;
                    }});
}

void AddTimestampTz(TypeConstructorSet& constructors) {
  constructors.AddFunction(TypeConstructor::Identity(constructors.name));
  constructors.AddFunction(
    TypeConstructor{Modifier("precision", LogicalType::UTINYINT),
                    [](BindLogicalTypeInput& input) -> LogicalType {
                      TimestampPrecision(input);
                      return LogicalType::TIMESTAMP_TZ;
                    }});
}

void AddVarchar(TypeConstructorSet& constructors) {
  constructors.AddFunction(TypeConstructor::Identity(constructors.name));
  constructors.AddFunction(TypeConstructor{
    Modifier("length", LogicalType::BIGINT),
    [](BindLogicalTypeInput& input) -> LogicalType {
      if (IntegerOf(input, 0) < 1) {
        throw BinderException(input.GetLocation(0),
                              "length for type varchar must be at least 1");
      }
      return LogicalType::VARCHAR;
    }});
  constructors.AddFunction(TypeConstructor{
    Modifier("collation", LogicalType::VARCHAR),
    [](BindLogicalTypeInput& input) -> LogicalType {
      const auto& collation = StringValue::Get(input.modifiers[0].GetValue());
      if (input.context) {
        ExpressionBinder::TestCollation(*input.context, collation);
      }
      return LogicalType::VARCHAR_COLLATION(collation);
    }});
}

void AddBit(TypeConstructorSet& constructors) {
  constructors.AddFunction(TypeConstructor::Identity(constructors.name));
  constructors.AddFunction(TypeConstructor{
    Modifier("length", LogicalType::BIGINT),
    [](BindLogicalTypeInput& input) -> LogicalType {
      if (IntegerOf(input, 0) < 1) {
        throw BinderException(input.GetLocation(0),
                              "length for type bit must be at least 1");
      }
      return LogicalType::BIT;
    }});
}

void AddInterval(TypeConstructorSet& constructors) {
  constructors.AddFunction(TypeConstructor::Identity(constructors.name));
  constructors.AddFunction(TypeConstructor{
    Modifier("precision", LogicalType::UTINYINT), BaseType});
}

void AddEnum(TypeConstructorSet& constructors) {
  auto signature = TypeConstructor::Signature();
  signature.AddArgs("args", LogicalType::VARCHAR);
  constructors.AddFunction(TypeConstructor{
    std::move(signature), [](BindLogicalTypeInput& input) -> LogicalType {
      const auto& labels = input.modifiers;
      if (labels.empty()) {
        throw BinderException(input.query_location,
                              "ENUM type requires at least one argument");
      }
      Vector values{LogicalType::VARCHAR, labels.size()};
      auto writer = FlatVector::Writer<string_t>(values, labels.size());
      for (const auto& label : labels) {
        writer.WriteValue(string_t{StringValue::Get(label.GetValue())});
      }
      return LogicalType::ENUM(values, labels.size());
    }});
}

void AddList(TypeConstructorSet& constructors) {
  constructors.AddFunction(TypeConstructor{
    Modifier("child", LogicalType::TYPE()),
    [](BindLogicalTypeInput& input) -> LogicalType {
      return LogicalType::LIST(input.modifiers[0].GetTypeArgument());
    }});
}

void AddArray(TypeConstructorSet& constructors) {
  auto signature = Modifier("child", LogicalType::TYPE());
  signature.AddParameter("size", LogicalType::BIGINT);
  constructors.AddFunction(TypeConstructor{
    std::move(signature), [](BindLogicalTypeInput& input) -> LogicalType {
      const auto size = IntegerOf(input, 1);
      if (size < 1) {
        throw BinderException(input.GetLocation(1),
                              "ARRAY type size must be at least 1");
      }
      if (size > static_cast<int64_t>(ArrayType::MAX_ARRAY_SIZE)) {
        throw BinderException(input.GetLocation(1),
                              "ARRAY type size must be at most %d",
                              ArrayType::MAX_ARRAY_SIZE);
      }
      return LogicalType::ARRAY(input.modifiers[0].GetTypeArgument(),
                                static_cast<idx_t>(size));
    }});
}

child_list_t<LogicalType> FieldsOf(const BindLogicalTypeInput& input) {
  child_list_t<LogicalType> fields;
  fields.reserve(input.modifiers.size());
  for (const auto& field : input.modifiers) {
    fields.emplace_back(field.GetName(), field.GetTypeArgument());
  }
  return fields;
}

void AddStruct(TypeConstructorSet& constructors) {
  auto signature = TypeConstructor::Signature();
  signature.AddKwargs("kwargs", LogicalType::TYPE());
  constructors.AddFunction(TypeConstructor{
    std::move(signature), [](BindLogicalTypeInput& input) -> LogicalType {
      return LogicalType::STRUCT(FieldsOf(input));
    }});
}

void AddTuple(TypeConstructorSet& constructors) {
  auto signature = TypeConstructor::Signature();
  signature.AddArgs("args", LogicalType::TYPE());
  constructors.AddFunction(TypeConstructor{
    std::move(signature), [](BindLogicalTypeInput& input) -> LogicalType {
      std::vector<LogicalType> fields;
      fields.reserve(input.modifiers.size());
      for (const auto& field : input.modifiers) {
        fields.push_back(field.GetTypeArgument());
      }
      return LogicalType::TUPLE(std::move(fields));
    }});
}

void AddMap(TypeConstructorSet& constructors) {
  auto signature = Modifier("key", LogicalType::TYPE());
  signature.AddParameter("value", LogicalType::TYPE());
  constructors.AddFunction(TypeConstructor{
    std::move(signature), [](BindLogicalTypeInput& input) -> LogicalType {
      return LogicalType::MAP(input.modifiers[0].GetTypeArgument(),
                              input.modifiers[1].GetTypeArgument());
    }});
}

void AddUnion(TypeConstructorSet& constructors) {
  auto signature = TypeConstructor::Signature();
  signature.AddKwargs("kwargs", LogicalType::TYPE());
  constructors.AddFunction(TypeConstructor{
    std::move(signature), [](BindLogicalTypeInput& input) -> LogicalType {
      const auto members = input.modifiers.size();
      if (members == 0) {
        throw BinderException(
          input.query_location,
          "UNION type requires at least one type modifier");
      }
      if (members > UnionType::MAX_UNION_MEMBERS) {
        throw BinderException(input.query_location,
                              "UNION type supports at most %d type modifiers",
                              UnionType::MAX_UNION_MEMBERS);
      }
      return LogicalType::UNION(FieldsOf(input));
    }});
}

LogicalType BindGeometry(BindLogicalTypeInput& input) {
  const auto& text = StringValue::Get(input.modifiers[0].GetValue());
  if (!input.context) {
    throw BinderException(input.query_location,
                          "Cannot create GEOMETRY type with coordinate system "
                          "without a connection");
  }
  if (const auto crs =
        CoordinateReferenceSystem::TryIdentify(*input.context, text)) {
    return LogicalType::GEOMETRY(crs->GetDefinition());
  }
  if (Settings::Get<IgnoreUnknownCrsSetting>(*input.context)) {
    return LogicalType::GEOMETRY();
  }
  throw BinderException(
    input.GetLocation(0),
    "Encountered unrecognized coordinate system '%s' when trying to create "
    "GEOMETRY type\n"
    "The coordinate system definition may be incomplete or invalid. Your "
    "options are as follows:\n"
    "* Provide a full coordinate system definition in e.g. \"PROJJSON\" or "
    "\"WKT2\" format\n"
    "* Set the 'ignore_unknown_crs' configuration option to drop the "
    "coordinate system from the resulting geometry type and make this error "
    "go away",
    text);
}

void AddGeometry(TypeConstructorSet& constructors) {
  constructors.AddFunction(TypeConstructor::Identity(constructors.name));
  constructors.AddFunction(
    TypeConstructor{Modifier("crs", LogicalType::VARCHAR), BindGeometry});
}

struct NamedType {
  int32_t oid;
  std::string_view name;
  LogicalType type;
  Constructors constructors = nullptr;
};

struct DefaultType {
  Oid oid = 0;
  Oid schema = 0;
  std::shared_ptr<const BuiltinTypeDefinition> definition;
};

class DefaultTypes final {
 public:
  DefaultTypes() {
    using namespace irs::pg;
    constexpr auto alias = [](int32_t number) {
      return kSdbTypeAliases + number;
    };
    const NamedType types[] = {
      {kBool, "bool", LogicalType::BOOLEAN},
      {kBytea, "bytea", LogicalType::BLOB},
      {kInt8, "int8", LogicalType::BIGINT},
      {kInt2, "int2", LogicalType::SMALLINT},
      {kInt4, "int4", LogicalType::INTEGER},
      {kText, "text", LogicalType::VARCHAR, AddVarchar},
      {kFloat4, "float4", LogicalType::FLOAT},
      {kFloat8, "float8", LogicalType::DOUBLE},
      {kBpchar, "bpchar", LogicalType::VARCHAR, AddVarchar},
      {kVarchar, "varchar", LogicalType::VARCHAR, AddVarchar},
      {kDate, "date", LogicalType::DATE},
      {kTime, "time", LogicalType::TIME},
      {kTimestamp, "timestamp", LogicalType::TIMESTAMP, AddTimestamp},
      {kTimestamptz, "timestamptz", LogicalType::TIMESTAMP_TZ, AddTimestampTz},
      {kInterval, "interval", LogicalType::INTERVAL, AddInterval},
      {kTimetz, "timetz", LogicalType::TIME_TZ},
      {kBit, "bit", LogicalType::BIT, AddBit},
      {kVarbit, "varbit", LogicalType::BIT, AddBit},
      {kNumeric, "numeric", DefaultNumericType(), AddDecimal},
      {kUuid, "uuid", LogicalType::UUID},
      {kVoid, "void", VOID()},
      {kVariant, "variant", LogicalType::VARIANT()},
      {kUnion, "union", LogicalTypeId::UNION, AddUnion},
      {kGeometry, "geometry", LogicalType::GEOMETRY(), AddGeometry},
      {kSdbHugeint, "hugeint", LogicalType::HUGEINT},
      {kSdbUhugeint, "uhugeint", LogicalType::UHUGEINT},
      {kSdbTinyint, "tinyint", LogicalType::TINYINT},
      {kSdbUtinyint, "utinyint", LogicalType::UTINYINT},
      {kSdbUsmallint, "usmallint", LogicalType::USMALLINT},
      {kSdbUinteger, "uinteger", LogicalType::UINTEGER},
      {kSdbUbigint, "ubigint", LogicalType::UBIGINT},
      {kSdbBignum, "bignum", LogicalType::BIGNUM},
      {kSdbTimestampS, "timestamp_s", LogicalType::TIMESTAMP_S},
      {kSdbTimestampMs, "timestamp_ms", LogicalType::TIMESTAMP_MS},
      {kSdbTimestampNs, "timestamp_ns", LogicalType::TIMESTAMP_NS},
      {kSdbTimestamptzNs, "timestamptz_ns", LogicalType::TIMESTAMP_TZ_NS},
      {kSdbTimeNs, "time_ns", LogicalType::TIME_NS},
      {kSdbStruct, "struct", LogicalTypeId::STRUCT, AddStruct},
      {kSdbTuple, "tuple", LogicalTypeId::TUPLE, AddTuple},
      {kSdbList, "list", LogicalTypeId::LIST, AddList},
      {kSdbArray, "array", LogicalTypeId::ARRAY, AddArray},
      {kSdbMap, "map", LogicalTypeId::MAP, AddMap},
      {kSdbEnum, "enum", LogicalTypeId::ENUM, AddEnum},
      {kSdbNull, "null", LogicalType::SQLNULL},
      {kSdbType, "type", LogicalType::TYPE()},
      {alias(0), "bigint", LogicalType::BIGINT},
      {alias(1), "boolean", LogicalType::BOOLEAN},
      {alias(2), "binary", LogicalType::BLOB},
      {alias(3), "bitstring", LogicalType::BIT, AddBit},
      {alias(4), "blob", LogicalType::BLOB},
      {alias(5), "datetime", LogicalType::TIMESTAMP, AddTimestamp},
      {alias(6), "dec", DefaultNumericType(), AddDecimal},
      {alias(7), "decimal", DefaultNumericType(), AddDecimal},
      {alias(8), "double", LogicalType::DOUBLE},
      {alias(9), "float", LogicalType::FLOAT, AddFloat},
      {alias(10), "guid", LogicalType::UUID},
      {alias(11), "int", LogicalType::INTEGER},
      {alias(12), "int1", LogicalType::TINYINT},
      {alias(13), "int16", LogicalType::SMALLINT},
      {alias(14), "int32", LogicalType::INTEGER},
      {alias(15), "int64", LogicalType::BIGINT},
      {alias(16), "int128", LogicalType::HUGEINT},
      {alias(17), "integer", LogicalType::INTEGER},
      {alias(18), "integral", LogicalType::INTEGER},
      {alias(19), "logical", LogicalType::BOOLEAN},
      {alias(20), "long", LogicalType::BIGINT},
      {alias(21), "nvarchar", LogicalType::VARCHAR, AddVarchar},
      {alias(22), "real", LogicalType::FLOAT},
      {alias(23), "row", LogicalTypeId::STRUCT, AddStruct},
      {alias(24), "short", LogicalType::SMALLINT},
      {alias(25), "signed", LogicalType::INTEGER},
      {alias(26), "smallint", LogicalType::SMALLINT},
      {alias(27), "string", LogicalType::VARCHAR, AddVarchar},
      {alias(28), "time with time zone", LogicalType::TIME_TZ},
      {alias(29), "timestamp with time zone", LogicalType::TIMESTAMP_TZ,
       AddTimestampTz},
      {alias(30), "timestamp_us", LogicalType::TIMESTAMP},
      {alias(31), "uint8", LogicalType::UTINYINT},
      {alias(32), "uint16", LogicalType::USMALLINT},
      {alias(33), "uint32", LogicalType::UINTEGER},
      {alias(34), "uint64", LogicalType::UBIGINT},
      {alias(35), "uint128", LogicalType::UHUGEINT},
      {alias(36), "varbinary", LogicalType::BLOB},
      {alias(37), "varint", LogicalType::BIGNUM},
    };
    _types.reserve(std::size(types) + PgTypeMappings().size());
    for (const auto& type : types) {
      Add(type);
    }
    for (const auto& mapping : PgTypeMappings()) {
      if (mapping.registered) {
        Add({mapping.oid, FindBaseType(mapping.oid)->name, mapping.logical()});
      }
    }
  }

  const BuiltinTypeDefinition* Find(std::string_view name) const {
    const auto it = _types.find(name);
    return it == _types.end() ? nullptr : it->second.definition.get();
  }

  void Register(BuiltinFunctions& builtins) const {
    for (const auto& [name, type] : _types) {
      builtins.InSchema(type.schema).AddType(name, type.oid, type.definition);
    }
  }

 private:
  void Add(const NamedType& type) {
    const auto* row = irs::pg::FindBaseType(type.oid);
    auto definition = std::make_shared<BuiltinTypeDefinition>();
    definition->type = type.type;
    definition->array_type = row ? static_cast<Oid>(row->array) : 0;
    definition->constructors.name = type.name;
    if (type.constructors) {
      type.constructors(definition->constructors);
    } else {
      definition->constructors.AddFunction(
        TypeConstructor::Identity(type.name));
    }
    _types.try_emplace(
      type.name,
      DefaultType{
        .oid = static_cast<Oid>(type.oid),
        .schema =
          static_cast<Oid>(row ? row->nsp : irs::pg::kPgCatalogSchema),
        .definition = std::move(definition),
      });
  }

  irs::containers::FlatHashMap<std::string_view, DefaultType> _types;
};

const DefaultTypes& AllTypes() {
  static const absl::NoDestructor<DefaultTypes> gTypes;
  return *gTypes;
}

}  // namespace

const BuiltinTypeDefinition* FindDefaultType(std::string_view name) {
  return AllTypes().Find(name);
}

LogicalType DefaultNumericType() {
  return LogicalType::DECIMAL(Decimal::MAX_WIDTH_DECIMAL, 10);
}

void RegisterDefaultTypes(BuiltinFunctions& builtins) {
  AllTypes().Register(builtins);
}

}  // namespace duckdb
