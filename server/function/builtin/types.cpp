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

#include "server/function/builtin/types.hpp"

#include <absl/base/no_destructor.h>
#include <absl/strings/ascii.h>

#include <iterator>
#include <magic_enum/magic_enum.hpp>
#include <utility>
#include <vector>

#include "iresearch/types/decimal.hpp"
#include "iresearch/types/geometry_crs.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/string.hpp"
#include "server/catalog/oid.hpp"
#include "server/catalog/types/builtin.hpp"
#include "server/catalog/types/logical.hpp"
#include "server/catalog/types/mapping.hpp"
#include "server/function/builtin/loader.hpp"
#include "server/function/type_constructor.hpp"
#include "server/session/settings/settings.hpp"

namespace duckdb {
namespace {

namespace pg = irs::pg;

using sdb::catalog::BuiltinTypeDefinition;
using sdb::catalog::Oid;

using Constructors = void (*)(TypeConstructorSet& constructors);

[[noreturn]] void ThrowInvalidModifier(QueryLocation location,
                                       const auto&... message) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                  ERR_MSG(message...), CURSOR_POS(location));
}

FunctionSignature Modifier(const char* name, const LogicalType& type) {
  auto signature = TypeConstructor::Signature();
  signature.AddParameter(name, type);
  return signature;
}

int64_t IntegerOf(const BindLogicalTypeInput& input, idx_t modifier) {
  return input.modifiers[modifier].GetValue().GetValue<int64_t>();
}

LogicalType BaseType(BindLogicalTypeInput& input) { return input.base_type; }

LogicalType BindLength(BindLogicalTypeInput& input) {
  if (IntegerOf(input, 0) < 1) {
    ThrowInvalidModifier(input.GetLocation(0), "length for type ",
                         absl::AsciiStrToLower(input.base_type.ToString()),
                         " must be at least 1");
  }
  return input.base_type;
}

void AddFloat(TypeConstructorSet& constructors) {
  constructors.AddFunction(TypeConstructor::Identity(constructors.name));
  constructors.AddFunction(TypeConstructor{
    Modifier("precision", LogicalType::BIGINT),
    [](BindLogicalTypeInput& input) -> LogicalType {
      const auto precision = IntegerOf(input, 0);
      if (precision < 1) {
        ThrowInvalidModifier(input.GetLocation(0),
                             "precision for type float must be at least 1 bit");
      }
      if (precision > 53) {
        ThrowInvalidModifier(
          input.GetLocation(0),
          "precision for type float must be less than 54 bits");
      }
      return precision <= 24 ? LogicalType::FLOAT : LogicalType::DOUBLE;
    }});
}

void AddDecimal(TypeConstructorSet& constructors) {
  constructors.AddFunction(TypeConstructor::Identity(constructors.name));
  auto signature = Modifier("width", LogicalType::BIGINT);
  signature.AddParameter("scale", LogicalType::BIGINT, Value::BIGINT(0));
  constructors.AddFunction(TypeConstructor{
    std::move(signature), [](BindLogicalTypeInput& input) -> LogicalType {
      const auto width = IntegerOf(input, 0);
      const auto scale = IntegerOf(input, 1);
      if (width < 1 || width > Decimal::MAX_WIDTH_DECIMAL) {
        ThrowInvalidModifier(input.GetLocation(0),
                             "DECIMAL type width must be between 1 and ",
                             uint32_t{Decimal::MAX_WIDTH_DECIMAL});
      }
      if (scale < 0) {
        ThrowInvalidModifier(input.GetLocation(1),
                             "DECIMAL type scale cannot be negative");
      }
      if (scale > width) {
        ThrowInvalidModifier(input.GetLocation(1),
                             "DECIMAL type scale cannot be greater than width");
      }
      return LogicalType::DECIMAL(static_cast<uint8_t>(width),
                                  static_cast<uint8_t>(scale));
    }});
}

int64_t TimestampPrecision(const BindLogicalTypeInput& input) {
  const auto precision = IntegerOf(input, 0);
  if (precision > 9) {
    ThrowInvalidModifier(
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

void AddWithLength(TypeConstructorSet& constructors) {
  constructors.AddFunction(TypeConstructor::Identity(constructors.name));
  constructors.AddFunction(
    TypeConstructor{Modifier("length", LogicalType::BIGINT), BindLength});
}

void AddText(TypeConstructorSet& constructors) {
  AddWithLength(constructors);
  constructors.AddFunction(TypeConstructor::Collation(constructors.name));
}

void AddInterval(TypeConstructorSet& constructors) {
  constructors.AddFunction(TypeConstructor::Identity(constructors.name));
  constructors.AddFunction(
    TypeConstructor{Modifier("precision", LogicalType::UTINYINT), BaseType});
}

void AddEnum(TypeConstructorSet& constructors) {
  auto signature = TypeConstructor::Signature();
  signature.AddArgs("args", LogicalType::VARCHAR);
  constructors.AddFunction(TypeConstructor{
    std::move(signature), [](BindLogicalTypeInput& input) -> LogicalType {
      const auto& labels = input.modifiers;
      if (labels.empty()) {
        ThrowInvalidModifier(input.query_location,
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
        ThrowInvalidModifier(input.GetLocation(1),
                             "ARRAY type size must be at least 1");
      }
      if (size > static_cast<int64_t>(ArrayType::MAX_ARRAY_SIZE)) {
        ThrowInvalidModifier(input.GetLocation(1),
                             "ARRAY type size must be at most ",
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
        ThrowInvalidModifier(input.query_location,
                             "UNION type requires at least one type modifier");
      }
      if (members > UnionType::MAX_UNION_MEMBERS) {
        ThrowInvalidModifier(input.query_location,
                             "UNION type supports at most ",
                             UnionType::MAX_UNION_MEMBERS, " type modifiers");
      }
      return LogicalType::UNION(FieldsOf(input));
    }});
}

[[noreturn]] void ThrowInvalidShape(const BindLogicalTypeInput& input,
                                    std::string_view text) {
  ThrowInvalidModifier(input.GetLocation(0),
                       "Invalid geometry type modifier: ", text);
}

template<LogicalTypeId ID>
LogicalType BindShape(BindLogicalTypeInput& input) {
  const auto& text = StringValue::Get(input.modifiers[0].GetValue());
  const auto shape = GeoType::ParseShape(text);
  if (!shape) {
    ThrowInvalidShape(input, text);
  }
  const auto srid = IntegerOf(input, 1);
  if (srid > int64_t{GeoType::kMostSrid}) {
    ThrowInvalidModifier(input.GetLocation(1), "SRID ", srid,
                         " is above the largest one, ", GeoType::kMostSrid);
  }
  return GeoType::WithShape(
    GeoType::WithCRS(ID, srid > 0 ? absl::StrCat("EPSG:", srid) : ""), shape);
}

template<LogicalTypeId ID>
LogicalType BindGeo(BindLogicalTypeInput& input) {
  const auto& text = StringValue::Get(input.modifiers[0].GetValue());
  if (const auto shape = GeoType::ParseShape(text)) {
    return GeoType::WithShape(ID, shape);
  }
  if (absl::c_all_of(text, absl::ascii_isalpha)) {
    ThrowInvalidShape(input, text);
  }
  if (const auto crs = CoordinateReferenceSystem::Identify(text)) {
    return GeoType::WithCRS(ID, crs->GetDefinition());
  }
  if (input.context && Settings::Get<IgnoreUnknownCrsSetting>(*input.context)) {
    return ID;
  }
  ThrowInvalidModifier(
    input.GetLocation(0), "Encountered unrecognized coordinate system '", text,
    "' when trying to create ", magic_enum::enum_name(ID),
    " type\n"
    "The coordinate system definition may be incomplete or invalid. Your "
    "options are as follows:\n"
    "* Provide a full coordinate system definition in e.g. \"PROJJSON\" or "
    "\"WKT2\" format\n"
    "* Set the 'ignore_unknown_crs' configuration option to drop the "
    "coordinate system from the resulting geometry type and make this error "
    "go away");
}

template<LogicalTypeId ID>
void AddGeo(TypeConstructorSet& constructors) {
  constructors.AddFunction(TypeConstructor::Identity(constructors.name));
  constructors.AddFunction(
    TypeConstructor{Modifier("crs", LogicalType::VARCHAR), BindGeo<ID>});
  auto shape = Modifier("type", LogicalType::VARCHAR);
  shape.AddParameter("srid", LogicalType::BIGINT);
  constructors.AddFunction(TypeConstructor{std::move(shape), BindShape<ID>});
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
  std::shared_ptr<BuiltinTypeDefinition> definition;
};

class DefaultTypes final {
 public:
  DefaultTypes() {
    constexpr auto alias = [](int32_t number) {
      return pg::kSdbTypeAliases + number;
    };
    const NamedType types[] = {
      {pg::kBool, "bool", LogicalType::BOOLEAN},
      {pg::kBytea, "bytea", LogicalType::BLOB},
      {pg::kInt8, "int8", LogicalType::BIGINT},
      {pg::kInt2, "int2", LogicalType::SMALLINT},
      {pg::kInt4, "int4", LogicalType::INTEGER},
      {pg::kText, "text", LogicalType::VARCHAR, AddText},
      {pg::kFloat4, "float4", LogicalType::FLOAT},
      {pg::kFloat8, "float8", LogicalType::DOUBLE},
      {pg::kBpchar, "bpchar", LogicalType::VARCHAR, AddText},
      {pg::kVarchar, "varchar", LogicalType::VARCHAR, AddText},
      {pg::kDate, "date", LogicalType::DATE},
      {pg::kTime, "time", LogicalType::TIME},
      {pg::kTimestamp, "timestamp", LogicalType::TIMESTAMP, AddTimestamp},
      {pg::kTimestamptz, "timestamptz", LogicalType::TIMESTAMP_TZ,
       AddTimestampTz},
      {pg::kInterval, "interval", LogicalType::INTERVAL, AddInterval},
      {pg::kTimetz, "timetz", LogicalType::TIME_TZ},
      {pg::kBit, "bit", LogicalType::BIT, AddWithLength},
      {pg::kVarbit, "varbit", LogicalType::BIT},
      {pg::kNumeric, "numeric", DefaultNumericType(), AddDecimal},
      {pg::kUuid, "uuid", LogicalType::UUID},
      {pg::kVoid, "void", pg::VOID()},
      {pg::kVariant, "variant", LogicalType::VARIANT()},
      {pg::kUnion, "union", LogicalTypeId::UNION, AddUnion},
      {pg::kGeometry, "geometry", LogicalType::GEOMETRY(),
       AddGeo<LogicalTypeId::GEOMETRY>},
      {pg::kGeography, "geography", LogicalType::GEOGRAPHY(),
       AddGeo<LogicalTypeId::GEOGRAPHY>},
      {pg::kSdbHugeint, "hugeint", LogicalType::HUGEINT},
      {pg::kSdbUhugeint, "uhugeint", LogicalType::UHUGEINT},
      {pg::kSdbTinyint, "tinyint", LogicalType::TINYINT},
      {pg::kSdbUtinyint, "utinyint", LogicalType::UTINYINT},
      {pg::kSdbUsmallint, "usmallint", LogicalType::USMALLINT},
      {pg::kSdbUinteger, "uinteger", LogicalType::UINTEGER},
      {pg::kSdbUbigint, "ubigint", LogicalType::UBIGINT},
      {pg::kSdbBignum, "bignum", LogicalType::BIGNUM},
      {pg::kSdbTimestampS, "timestamp_s", LogicalType::TIMESTAMP_S},
      {pg::kSdbTimestampMs, "timestamp_ms", LogicalType::TIMESTAMP_MS},
      {pg::kSdbTimestampNs, "timestamp_ns", LogicalType::TIMESTAMP_NS},
      {pg::kSdbTimestamptzNs, "timestamptz_ns", LogicalType::TIMESTAMP_TZ_NS},
      {pg::kSdbTimeNs, "time_ns", LogicalType::TIME_NS},
      {pg::kSdbStruct, "struct", LogicalTypeId::STRUCT, AddStruct},
      {pg::kSdbTuple, "tuple", LogicalTypeId::TUPLE, AddTuple},
      {pg::kSdbList, "list", LogicalTypeId::LIST, AddList},
      {pg::kSdbArray, "array", LogicalTypeId::ARRAY, AddArray},
      {pg::kSdbMap, "map", LogicalTypeId::MAP, AddMap},
      {pg::kSdbEnum, "enum", LogicalTypeId::ENUM, AddEnum},
      {pg::kSdbNull, "null", LogicalType::SQLNULL},
      {pg::kSdbType, "type", LogicalType::TYPE()},
      {alias(0), "bigint", LogicalType::BIGINT},
      {alias(1), "boolean", LogicalType::BOOLEAN},
      {alias(2), "binary", LogicalType::BLOB},
      {alias(3), "bitstring", LogicalType::BIT, AddWithLength},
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
      {alias(21), "nvarchar", LogicalType::VARCHAR, AddText},
      {alias(22), "real", LogicalType::FLOAT},
      {alias(23), "row", LogicalTypeId::STRUCT, AddStruct},
      {alias(24), "short", LogicalType::SMALLINT},
      {alias(25), "signed", LogicalType::INTEGER},
      {alias(26), "smallint", LogicalType::SMALLINT},
      {alias(27), "string", LogicalType::VARCHAR, AddText},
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
      {alias(39), "NULL", LogicalType::SQLNULL},
    };
    _types.reserve(std::size(types) + pg::PgTypeMappings().size());
    for (const auto& type : types) {
      Add(type);
    }
    for (const auto& mapping : pg::PgTypeMappings()) {
      if (mapping.registered) {
        Add({mapping.oid, pg::FindBaseType(mapping.oid)->name,
             mapping.logical()});
      }
    }
  }

  const BuiltinTypeDefinition* Find(std::string_view name) const {
    const auto it = _types.find(name);
    return it == _types.end() ? nullptr : it->second.definition.get();
  }

  void Register(BuiltinFunctions& builtins) const {
    for (const auto& [name, type] : _types) {
      builtins.InSchema(type.schema)
        .Add(sdb::catalog::Kind::Type, name, type.definition, type.oid);
    }
  }

 private:
  void Add(const NamedType& type) {
    const auto* row = pg::FindBaseType(type.oid);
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
        .schema = static_cast<Oid>(row ? row->nsp : pg::kPgCatalogSchema),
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

LogicalTypeId TransformStringToLogicalTypeId(std::string_view str) {
  const auto* definition = FindDefaultType(absl::AsciiStrToLower(str));
  return definition && !definition->type.IsNamed() ? definition->type.id()
                                                   : LogicalTypeId::UNBOUND;
}

}  // namespace duckdb
