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

#include "server/formats/avro/schema.hpp"

#include <absl/strings/str_cat.h>

#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/json/document.hpp"
#include "iresearch/vector/string.hpp"
#include "iresearch/vector/vector.hpp"

namespace duckdb {
namespace {

constexpr int64_t MAX_DECIMAL_WIDTH = 38;

[[noreturn]] void ThrowSchema(std::string_view message) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                  ERR_MSG("Invalid Avro schema: ", message));
}

std::string_view StringMember(const JSONNode* object, std::string_view key) {
  if (!object) {
    return {};
  }
  auto member = object->Get(key);
  if (!member || member->type != JSONValueType::STRING) {
    return {};
  }
  return member->GetString();
}

bool IntegerMember(const JSONNode& object, std::string_view key,
                   int64_t& value) {
  auto member = object.Get(key);
  if (!member) {
    return false;
  }
  if (member->type == JSONValueType::SIGNED_INTEGER) {
    value = member->signed_integer;
    return true;
  }
  if (member->type == JSONValueType::UNSIGNED_INTEGER &&
      member->unsigned_integer <=
        static_cast<uint64_t>(std::numeric_limits<int64_t>::max())) {
    value = static_cast<int64_t>(member->unsigned_integer);
    return true;
  }
  return false;
}

void SetFieldId(const JSONNode& object, std::string_view key, AvroType& type) {
  int64_t id;
  if (IntegerMember(object, key, id) &&
      id >= std::numeric_limits<int32_t>::min() &&
      id < std::numeric_limits<int32_t>::max()) {
    type.field_id = static_cast<int32_t>(id);
  }
}

AvroType Temporal(AvroKind kind, LogicalType type, AvroTimeUnit unit) {
  AvroType result(kind, std::move(type));
  result.unit = unit;
  return result;
}

bool MakeDecimal(const JSONNode& object, LogicalType& type) {
  int64_t precision;
  int64_t scale = 0;
  if (!IntegerMember(object, "precision", precision)) {
    return false;
  }
  if (object.Get("scale") && !IntegerMember(object, "scale", scale)) {
    return false;
  }
  if (precision < 1 || scale < 0 || scale > precision) {
    return false;
  }
  if (precision > MAX_DECIMAL_WIDTH) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG("Avro decimal precision ", precision,
              " is larger than the supported maximum of ", MAX_DECIMAL_WIDTH));
  }
  type = LogicalType::DECIMAL(static_cast<uint8_t>(precision),
                              static_cast<uint8_t>(scale));
  return true;
}

struct NamedDefinition {
  std::reference_wrapper<const JSONNode> node;
  std::string space;
};

class SchemaParser {
 public:
  AvroType Parse(const JSONNode& node, std::string_view space);

 private:
  AvroType Primitive(std::string_view type, const JSONNode* object);
  AvroType Named(const JSONNode& object, std::string_view type,
                 std::string_view space);
  AvroType Record(const JSONNode& object, std::string_view name,
                  const std::string& full_name, std::string_view record_space);
  AvroType Enum(const JSONNode& object);
  AvroType Fixed(const JSONNode& object);
  AvroType Array(const JSONNode& object, std::string_view space);
  AvroType Map(const JSONNode& object, std::string_view space);
  AvroType Union(const JSONNode& array, std::string_view space);
  AvroType Reference(std::string_view name, std::string_view space);

 private:
  irs::containers::FlatHashMap<std::string, NamedDefinition> named;
  irs::containers::FlatHashSet<std::string> expanding;
};

AvroType SchemaParser::Parse(const JSONNode& node, std::string_view space) {
  if (node.type == JSONValueType::ARRAY) {
    return Union(node, space);
  }
  const JSONNode* object = nullptr;
  std::string_view type;
  if (node.type == JSONValueType::STRING) {
    type = node.GetString();
  } else if (node.type == JSONValueType::OBJECT) {
    object = &node;
    auto type_node = node.Get("type");
    if (!type_node || type_node->type != JSONValueType::STRING) {
      ThrowSchema("\"type\" field must be a string");
    }
    type = type_node->GetString();
  } else {
    ThrowSchema("a type must be a string, an object or an array");
  }
  if (type == "record" || type == "enum" || type == "fixed") {
    if (!object) {
      ThrowSchema(absl::StrCat("a ", type, " type must be an object"));
    }
    return Named(*object, type, space);
  }
  if (type == "array" || type == "map") {
    if (!object) {
      ThrowSchema(absl::StrCat("an ", type, " type must be an object"));
    }
    return type == "array" ? Array(*object, space) : Map(*object, space);
  }
  auto primitive = Primitive(type, object);
  if (primitive.duckdb_type.id() != LogicalTypeId::INVALID) {
    return primitive;
  }
  return Reference(type, space);
}

AvroType SchemaParser::Primitive(std::string_view type,
                                 const JSONNode* object) {
  const auto logical = StringMember(object, "logicalType");
  if (type == "null") {
    return AvroType(AvroKind::NULL_TYPE, LogicalType::SQLNULL);
  }
  if (type == "boolean") {
    return AvroType(AvroKind::BOOLEAN, LogicalType::BOOLEAN);
  }
  if (type == "int") {
    if (logical == "date") {
      return AvroType(AvroKind::INT, LogicalType::DATE);
    }
    if (logical == "time-millis") {
      return Temporal(AvroKind::INT, LogicalType::TIME, AvroTimeUnit::MILLIS);
    }
    return AvroType(AvroKind::INT, LogicalType::INTEGER);
  }
  if (type == "long") {
    auto adjust = object ? object->Get("adjust-to-utc") : nullptr;
    const bool utc =
      adjust && adjust->type == JSONValueType::BOOLEAN && adjust->boolean;
    const auto instant =
      utc ? LogicalType::TIMESTAMP_TZ : LogicalType::TIMESTAMP;
    if (logical == "time-micros") {
      return Temporal(AvroKind::LONG, LogicalType::TIME, AvroTimeUnit::MICROS);
    }
    if (logical == "timestamp-millis") {
      return Temporal(AvroKind::LONG, instant, AvroTimeUnit::MILLIS);
    }
    if (logical == "timestamp-micros") {
      return Temporal(AvroKind::LONG, instant, AvroTimeUnit::MICROS);
    }
    if (logical == "timestamp-nanos") {
      if (utc) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
          ERR_MSG("Avro timestamp-nanos with adjust_to_utc not supported"));
      }
      return Temporal(AvroKind::LONG, LogicalType::TIMESTAMP_NS,
                      AvroTimeUnit::NANOS);
    }
    if (logical == "local-timestamp-millis") {
      return Temporal(AvroKind::LONG, LogicalType::TIMESTAMP,
                      AvroTimeUnit::MILLIS);
    }
    if (logical == "local-timestamp-micros") {
      return Temporal(AvroKind::LONG, LogicalType::TIMESTAMP,
                      AvroTimeUnit::MICROS);
    }
    if (logical == "local-timestamp-nanos") {
      return Temporal(AvroKind::LONG, LogicalType::TIMESTAMP_NS,
                      AvroTimeUnit::NANOS);
    }
    return AvroType(AvroKind::LONG, LogicalType::BIGINT);
  }
  if (type == "float") {
    return AvroType(AvroKind::FLOAT, LogicalType::FLOAT);
  }
  if (type == "double") {
    return AvroType(AvroKind::DOUBLE, LogicalType::DOUBLE);
  }
  if (type == "bytes") {
    LogicalType decimal;
    if (logical == "decimal" && MakeDecimal(*object, decimal)) {
      return AvroType(AvroKind::BYTES, std::move(decimal));
    }
    return AvroType(AvroKind::BYTES, LogicalType::BLOB);
  }
  if (type == "string") {
    if (logical == "uuid") {
      return AvroType(AvroKind::STRING, LogicalType::UUID);
    }
    return AvroType(AvroKind::STRING, LogicalType::VARCHAR);
  }
  return AvroType();
}

AvroType SchemaParser::Named(const JSONNode& object, std::string_view type,
                             std::string_view space) {
  auto name_node = object.Get("name");
  if (!name_node || name_node->type != JSONValueType::STRING) {
    ThrowSchema(absl::StrCat(type, " type must have a \"name\""));
  }
  std::string_view name = name_node->GetString();
  std::string_view name_space;
  const auto dot = name.rfind('.');
  if (dot != std::string_view::npos) {
    name_space = name.substr(0, dot);
    name = name.substr(dot + 1);
  } else if (auto ns = object.Get("namespace");
             ns && ns->type == JSONValueType::STRING) {
    name_space = ns->GetString();
  } else {
    name_space = space;
  }
  const auto full_name =
    absl::StrCat(name_space, name_space.empty() ? "" : ".", name);
  named.insert_or_assign(full_name,
                         NamedDefinition{object, std::string(space)});
  if (type == "record") {
    return Record(object, name, full_name, name_space);
  }
  return type == "enum" ? Enum(object) : Fixed(object);
}

AvroType SchemaParser::Record(const JSONNode& object, std::string_view name,
                              const std::string& full_name,
                              std::string_view record_space) {
  auto fields = object.Get("fields");
  if (!fields || fields->type != JSONValueType::ARRAY) {
    ThrowSchema("record type must have \"fields\"");
  }
  if (!expanding.insert(full_name).second) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("Recursive Avro types not supported: ", name));
  }
  child_list_t<AvroType> children;
  children.reserve(fields->size);
  for (auto& field : fields->Elements()) {
    if (field.type != JSONValueType::OBJECT) {
      ThrowSchema(absl::StrCat("field ", children.size(), " of record ", name,
                               " must be an object"));
    }
    auto field_name = field.Get("name");
    auto field_type = field.Get("type");
    if (!field_name || field_name->type != JSONValueType::STRING) {
      ThrowSchema(absl::StrCat("field ", children.size(), " of record ", name,
                               " must have a \"name\""));
    }
    if (!field_type) {
      ThrowSchema(absl::StrCat("field ", children.size(), " of record ", name,
                               " must have a \"type\""));
    }
    if (field_name->size == 0) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("Empty avro field name"));
    }
    auto child = Parse(*field_type, record_space);
    SetFieldId(field, "field-id", child);
    children.emplace_back(field_name->GetString(), std::move(child));
  }
  expanding.erase(full_name);
  if (children.empty()) {
    return AvroType(AvroKind::RECORD, LogicalType::SQLNULL);
  }
  return AvroType(AvroKind::RECORD, LogicalTypeId::STRUCT, std::move(children));
}

AvroType SchemaParser::Enum(const JSONNode& object) {
  auto symbols = object.Get("symbols");
  if (!symbols || symbols->type != JSONValueType::ARRAY || symbols->size == 0) {
    ThrowSchema("enum type must have a non-empty \"symbols\" array");
  }
  const idx_t size = symbols->size;
  Vector levels(LogicalType::VARCHAR, size);
  auto levels_data = FlatVector::GetDataMutable<string_t>(levels);
  idx_t index = 0;
  for (auto& symbol : symbols->Elements()) {
    if (symbol.type != JSONValueType::STRING) {
      ThrowSchema("enum symbols must be strings");
    }
    levels_data[index++] =
      StringVector::AddString(levels, symbol.GetString().data(), symbol.size);
  }
  return AvroType(AvroKind::ENUM, LogicalType::ENUM(levels, size));
}

AvroType SchemaParser::Fixed(const JSONNode& object) {
  int64_t size;
  if (!IntegerMember(object, "size", size) || size < 0) {
    ThrowSchema("fixed type must have a non-negative integer \"size\"");
  }
  const auto logical = StringMember(&object, "logicalType");
  LogicalType type = LogicalType::BLOB;
  if (logical == "decimal") {
    MakeDecimal(object, type);
  } else if (logical == "uuid" && size == 16) {
    type = LogicalType::UUID;
  } else if (logical == "duration" && size == 12) {
    type = LogicalType::INTERVAL;
  }
  AvroType result(AvroKind::FIXED, std::move(type));
  result.fixed_size = static_cast<idx_t>(size);
  return result;
}

AvroType SchemaParser::Array(const JSONNode& object, std::string_view space) {
  auto items = object.Get("items");
  if (!items) {
    ThrowSchema("array type must have \"items\"");
  }
  auto item = Parse(*items, space);
  SetFieldId(object, "element-id", item);
  bool map = StringMember(&object, "logicalType") == "map";
  if (map) {
    const AvroType* entry = &item;
    if (entry->kind == AvroKind::UNION && entry->union_child_map.size() == 1) {
      for (auto& branch : entry->children) {
        if (branch.second.duckdb_type.id() != LogicalTypeId::SQLNULL) {
          entry = &branch.second;
        }
      }
    }
    map = entry->kind == AvroKind::RECORD && entry->children.size() == 2;
  }
  child_list_t<AvroType> children;
  children.emplace_back("list_entry", std::move(item));
  return AvroType(AvroKind::ARRAY,
                  map ? LogicalTypeId::MAP : LogicalTypeId::LIST,
                  std::move(children));
}

AvroType SchemaParser::Map(const JSONNode& object, std::string_view space) {
  auto values = object.Get("values");
  if (!values) {
    ThrowSchema("map type must have \"values\"");
  }
  AvroType key(AvroKind::STRING, LogicalType::VARCHAR);
  SetFieldId(object, "key-id", key);
  auto value = Parse(*values, space);
  SetFieldId(object, "value-id", value);
  child_list_t<AvroType> children;
  children.emplace_back("key_entry", std::move(key));
  children.emplace_back("value_entry", std::move(value));
  return AvroType(AvroKind::MAP, LogicalTypeId::MAP, std::move(children));
}

AvroType SchemaParser::Union(const JSONNode& array, std::string_view space) {
  if (array.size == 0) {
    ThrowSchema("union type must have at least one branch");
  }
  child_list_t<AvroType> children;
  children.reserve(array.size);
  irs::containers::FlatHashMap<idx_t, optional_idx> members;
  idx_t member = 0;
  for (auto& branch : array.Elements()) {
    auto type = Parse(branch, space);
    const idx_t index = children.size();
    if (type.duckdb_type.id() != LogicalTypeId::SQLNULL) {
      members[index] = member++;
    }
    children.emplace_back(absl::StrCat("u", index), std::move(type));
  }
  return AvroType(AvroKind::UNION, LogicalTypeId::UNION, std::move(children),
                  std::move(members));
}

AvroType SchemaParser::Reference(std::string_view name,
                                 std::string_view space) {
  auto entry = named.end();
  if (!space.empty() && name.find('.') == std::string_view::npos) {
    entry = named.find(absl::StrCat(space, ".", name));
  }
  if (entry == named.end()) {
    entry = named.find(name);
  }
  if (entry == named.end()) {
    ThrowSchema(absl::StrCat("unknown type \"", name, "\""));
  }
  const auto definition = entry->second;
  return Parse(definition.node.get(), definition.space);
}

}  // namespace

AvroSchema ParseAvroSchema(const std::string& json) {
  JSONTreeParser parser;
  JSONParseError error;
  auto root = parser.Parse(json.data(), json.size(), error);
  if (!root) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("Avro schema is not valid JSON: ", error.message));
  }
  AvroSchema result;
  SchemaParser schema_parser;
  result.type = schema_parser.Parse(*root, {});
  result.root_name = "avro_schema";
  if (root->type == JSONValueType::OBJECT) {
    const auto type = StringMember(root, "type");
    const auto name = StringMember(root, "name");
    if ((type == "record" || type == "enum" || type == "fixed") &&
        !name.empty()) {
      const auto dot = name.rfind('.');
      result.root_name =
        dot == std::string_view::npos ? name : name.substr(dot + 1);
    }
  }
  return result;
}

}  // namespace duckdb
