////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include "server/remote/iceberg/metadata/column_definition.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_split.h>
#include <absl/strings/strip.h>
#include <fast_float/fast_float.h>

#include <magic_enum/magic_enum.hpp>
#include <utility>

#include "iresearch/runtime/config.hpp"
#include "iresearch/runtime/runtime.hpp"
#include "iresearch/types/decimal.hpp"
#include "iresearch/types/geometry.hpp"
#include "iresearch/types/geometry_crs.hpp"
#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/operator/cast.hpp"
#include "iresearch/types/value_operations.hpp"
#include "iresearch/utils/containers/find.hpp"
#include "iresearch/utils/containers/reserve.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "server/formats/field_ids.hpp"
#include "server/formats/multi_file/data.hpp"
#include "server/remote/iceberg/metadata/type.hpp"
#include "server/session/settings/settings.hpp"

namespace duckdb {

// https://iceberg.apache.org/spec/#schemas

//! Hexadecimal values are given without the proper escape sequences, so we add
//! them, for simplicity of conversion
static std::string AddEscapesToBlob(std::string_view hexadecimal_string) {
  std::string result;
  D_ASSERT(hexadecimal_string.size() % 2 == 0);
  for (idx_t i = 0; i < hexadecimal_string.size() / 2; i++) {
    absl::StrAppend(&result, "\\x", hexadecimal_string.substr(i * 2, 2));
  }
  return result;
}

Value IcebergColumnDefinition::ParsePrimitiveValue(
  const LogicalType& type,
  const rest_api_objects::PrimitiveTypeValue& default_value,
  std::string_view field_name) {
  if (default_value.null_type_value) {
    return Value(type);
  }
  if (type.IsNested() && type.id() != LogicalTypeId::STRUCT) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                    ERR_MSG("Can't parse default value for nested type (",
                            type.ToString(), ")"));
  }

  switch (type.id()) {
    case LogicalTypeId::BOOLEAN: {
      if (!default_value.boolean_type_value) {
        break;
      }
      return Value::BOOLEAN(default_value.boolean_type_value->value);
    }
    case LogicalTypeId::INTEGER: {
      if (!default_value.integer_type_value) {
        break;
      }
      return Value::INTEGER(default_value.integer_type_value->value);
    }
    case LogicalTypeId::BIGINT: {
      if (!default_value.long_type_value) {
        break;
      }
      return Value::BIGINT(default_value.long_type_value->value);
    }
    case LogicalTypeId::FLOAT: {
      float number;
      if (!default_value.float_type_value ||
          !TryCast::Operation(default_value.float_type_value->value, number)) {
        break;
      }
      return Value::FLOAT(number);
    }
    case LogicalTypeId::DOUBLE: {
      if (!default_value.double_type_value) {
        break;
      }
      return Value::DOUBLE(default_value.double_type_value->value);
    }
    case LogicalTypeId::DECIMAL:
    case LogicalTypeId::DATE:
    case LogicalTypeId::TIME:
    case LogicalTypeId::TIMESTAMP:
    case LogicalTypeId::TIMESTAMP_TZ:
    case LogicalTypeId::TIMESTAMP_NS:
    case LogicalTypeId::TIMESTAMP_TZ_NS:
    case LogicalTypeId::VARCHAR:
    case LogicalTypeId::UUID: {
      if (!default_value.string_type_value) {
        break;
      }
      return Value(default_value.string_type_value->value).DefaultCastAs(type);
    }
    case LogicalTypeId::BLOB: {
      if (!default_value.binary_type_value ||
          default_value.binary_type_value->value.size() % 2 != 0) {
        break;
      }
      return Value::BLOB(
        AddEscapesToBlob(default_value.binary_type_value->value));
    }
    default:
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                      ERR_MSG("ParsePrimitiveValue not implemented for type: ",
                              type.ToString()));
  }
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
                  ERR_MSG("Invalid JSON value for field '", field_name,
                          "' of type ", type.ToString()));
}

LogicalType IcebergColumnDefinition::ParseDecimalType(
  std::string_view type_str) {
  const auto start = type_str.find('(');
  const auto end = type_str.rfind(')');
  const std::pair<std::string_view, std::string_view> digits = absl::StrSplit(
    type_str.substr(start + 1, end - start), absl::MaxSplits(',', 1));
  constexpr fast_float::parse_options syntax{
    fast_float::chars_format::allow_leading_plus |
    fast_float::chars_format::skip_white_space};
  int32_t width = 0;
  int32_t scale = 0;
  if (!absl::StartsWith(type_str, "decimal(") ||
      !absl::EndsWith(type_str, ")") ||
      fast_float::from_chars_advanced(digits.first.data(),
                                      digits.first.data() + digits.first.size(),
                                      width, syntax)
          .ec != std::errc{} ||
      fast_float::from_chars_advanced(
        digits.second.data(), digits.second.data() + digits.second.size(),
        scale, syntax)
          .ec != std::errc{}) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
                    ERR_MSG("Invalid decimal type \"", type_str,
                            "\" - expected decimal(precision, scale)"));
  }
  if (width < 1 || width > Decimal::MAX_WIDTH_DECIMAL || scale < 0 ||
      scale > width) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
                    ERR_MSG("Invalid decimal type \"", type_str,
                            "\" - precision must be between 1 and ",
                            static_cast<int>(Decimal::MAX_WIDTH_DECIMAL),
                            " and scale between 0 and the precision"));
  }
  return LogicalType::DECIMAL(width, scale);
}

static std::string_view UnquotedParameter(std::string_view text) {
  text = absl::StripAsciiWhitespace(text);
  for (const std::string_view quote : {"'", "\""}) {
    if (auto inner = text; absl::ConsumePrefix(&inner, quote) &&
                           absl::ConsumeSuffix(&inner, quote)) {
      return absl::StripAsciiWhitespace(inner);
    }
  }
  return text;
}

static LogicalType ParseGeoType(LogicalTypeId id, std::string_view type_str,
                                std::string_view parameters,
                                const IcebergProperties& properties) {
  if (parameters.empty()) {
    return GeoType::WithCRS(id, CoordinateReferenceSystem::Wgs84());
  }
  const bool in_parentheses = absl::ConsumePrefix(&parameters, "(") &&
                              absl::ConsumeSuffix(&parameters, ")");
  if (const auto comma = parameters.rfind(',');
      id == LogicalTypeId::GEOGRAPHY && comma != std::string_view::npos) {
    const auto algorithm = UnquotedParameter(parameters.substr(comma + 1));
    if (Geometry::ModelOfEdges(algorithm) != GeometryModel::SPHERE) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
        ERR_MSG("Unknown edge algorithm '", algorithm, "' in ", type_str));
    }
    parameters.remove_suffix(parameters.size() - comma);
  }
  const auto crs = UnquotedParameter(parameters);
  if (!in_parentheses || crs.empty()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
                    ERR_MSG("Invalid ", magic_enum::enum_name(id),
                            " type format: ", type_str));
  }
  if (absl::EqualsIgnoreCase(crs, CoordinateReferenceSystem::kUnknownInFiles)) {
    return id;
  }
  if (std::string_view property = crs;
      absl::ConsumePrefix(&property, IcebergTypeHelper::kDefinedBy)) {
    const auto* definition = irs::FindIn(properties, property);
    if (definition &&
        absl::StripLeadingAsciiWhitespace(*definition).starts_with('{')) {
      const CoordinateReferenceSystem system{*definition};
      if (system.IsComplete()) {
        return GeoType::WithCRS(id, system);
      }
    }
    return GeoType::WithCRS(id, crs);
  }
  const auto known = CoordinateReferenceSystem::Identify(crs);
  return known ? GeoType::WithCRS(id, *known) : GeoType::WithCRS(id, crs);
}

LogicalType IcebergColumnDefinition::ParsePrimitiveType(
  const rest_api_objects::PrimitiveType& type,
  const IcebergProperties& properties) {
  const auto& type_str = type.value;
  if (type_str == "boolean") {
    return LogicalType::BOOLEAN;
  }
  if (type_str == "int") {
    return LogicalType::INTEGER;
  }
  if (type_str == "long") {
    return LogicalType::BIGINT;
  }
  if (type_str == "float") {
    return LogicalType::FLOAT;
  }
  if (type_str == "double") {
    return LogicalType::DOUBLE;
  }
  if (type_str == "date") {
    return LogicalType::DATE;
  }
  if (type_str == "time") {
    return LogicalType::TIME;
  }
  if (type_str == "timestamp") {
    return LogicalType::TIMESTAMP;
  }
  if (type_str == "timestamptz") {
    return LogicalType::TIMESTAMP_TZ;
  }
  if (type_str == "timestamp_ns") {
    return LogicalType::TIMESTAMP_NS;
  }
  if (type_str == "timestamptz_ns") {
    return LogicalType::TIMESTAMP_TZ_NS;
  }
  if (type_str == "string") {
    return LogicalType::VARCHAR;
  }
  if (type_str == "uuid") {
    return LogicalType::UUID;
  }
  if (absl::StartsWith(type_str, "fixed")) {
    // FIXME: use fixed size type in DuckDB
    return LogicalType::BLOB;
  }
  if (type_str == "binary") {
    return LogicalType::BLOB;
  }
  if (absl::StartsWith(type_str, "decimal")) {
    return ParseDecimalType(type_str);
  }
  if (type_str == "variant") {
    return LogicalType::VARIANT();
  }
  if (type_str == "unknown") {
    return LogicalType::SQLNULL;
  }
  if (std::string_view parameters = type_str;
      absl::ConsumePrefix(&parameters, "geometry")) {
    return ParseGeoType(LogicalTypeId::GEOMETRY, type_str, parameters,
                        properties);
  }
  if (std::string_view parameters = type_str;
      absl::ConsumePrefix(&parameters, "geography")) {
    return ParseGeoType(LogicalTypeId::GEOGRAPHY, type_str, parameters,
                        properties);
  }
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                  ERR_MSG("Unrecognized primitive type: ", type_str));
}

static rest_api_objects::StructField CreateStructField(
  const std::string& name, int32_t field_id, bool required,
  const rest_api_objects::Type& iceberg_type,
  const std::optional<std::string>& doc = std::nullopt,
  const std::optional<rest_api_objects::PrimitiveTypeValue>& initial_default =
    std::nullopt,
  const std::optional<rest_api_objects::PrimitiveTypeValue>& write_default =
    std::nullopt) {
  rest_api_objects::StructField result;
  result.id = field_id;
  result.name = name;
  result.type = std::make_unique<rest_api_objects::Type>(iceberg_type.Copy());
  result.required = required;
  result._doc = doc;
  if (initial_default) {
    result.initial_default = initial_default->Copy();
  }
  if (write_default) {
    result.write_default = write_default->Copy();
  }
  return result;
}

std::unique_ptr<IcebergColumnDefinition>
IcebergColumnDefinition::ParseStructField(
  const rest_api_objects::StructField& field,
  const IcebergProperties& properties) {
  auto res = std::make_unique<IcebergColumnDefinition>();
  res->id = field.id;
  res->required = field.required;
  res->name = field.name;
  if (field._doc) {
    res->doc = *field._doc;
  }

  auto& type = *field.type;
  if (type.primitive_type) {
    res->type = ParsePrimitiveType(*type.primitive_type, properties);
    if (GeoType::IsGeo(res->type)) {
      res->geo_type = type.primitive_type->value;
    }
    if (field.required && res->type.id() == LogicalTypeId::SQLNULL) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
                      ERR_MSG("Iceberg field '", field.name,
                              "' of type unknown must be optional"));
    }
  } else if (type.struct_type) {
    auto& struct_type = *type.struct_type;
    child_list_t<LogicalType> struct_children;
    struct_children.reserve(struct_type.fields.size());
    for (auto& field_p : struct_type.fields) {
      auto& child_field = *field_p;
      auto child = ParseStructField(child_field, properties);
      struct_children.emplace_back(child->name, child->type);
      res->AddChild(std::move(child));
    }
    res->type = LogicalType::STRUCT(std::move(struct_children));
  } else if (type.list_type) {
    auto& list_type = *type.list_type;
    auto child_field =
      CreateStructField("element", list_type.element_id,
                        list_type.element_required, *list_type.element);
    auto child = ParseStructField(child_field, properties);
    res->type = LogicalType::LIST(child->type);
    res->AddChild(std::move(child));
  } else if (type.map_type) {
    auto& map_type = *type.map_type;
    auto key_field =
      CreateStructField("key", map_type.key_id, true, *map_type.key);
    auto value_field = CreateStructField(
      "value", map_type.value_id, map_type.value_required, *map_type.value);

    auto key = ParseStructField(key_field, properties);
    auto value = ParseStructField(value_field, properties);
    res->type = LogicalType::MAP(key->type, value->type);
    res->AddChild(std::move(key));
    res->AddChild(std::move(value));
  } else {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
                    ERR_MSG("Encountered an invalid type in JSON schema"));
  }

  if (field.initial_default) {
    res->initial_default = std::make_unique<Value>(
      ParsePrimitiveValue(res->type, *field.initial_default, field.name));
  }
  if (field.write_default) {
    res->write_default = std::make_unique<Value>(
      ParsePrimitiveValue(res->type, *field.write_default, field.name));
  }

  return res;
}

std::unique_ptr<IcebergColumnDefinition> IcebergColumnDefinition::Copy() const {
  auto res = std::make_unique<IcebergColumnDefinition>();
  res->id = id;
  res->name = name;
  res->doc = doc;
  res->type = type;
  res->geo_type = geo_type;
  // TODO: initial default and write default need more support here
  if (initial_default) {
    res->initial_default = std::make_unique<Value>(initial_default->Copy());
  }
  if (write_default) {
    res->write_default = std::make_unique<Value>(write_default->Copy());
  }
  res->required = required;
  for (auto& child : children) {
    res->AddChild(child->Copy());
  }
  return res;
}

MultiFileColumnDefinition
IcebergColumnDefinition::GetMultiFileColumnDefinition() const {
  MultiFileColumnDefinition column(name, type);
  column.default_expression =
    ConstantExpression::FromValue(GetInitialDefault());
  column.identifier = Value::INTEGER(id);
  irs::containers::ReserveMore(column.children, children.size());
  for (auto& child : children) {
    column.children.push_back(child->GetMultiFileColumnDefinition());
  }
  if (type.id() == LogicalTypeId::MAP) {
    column.children[0].default_expression.reset();
  }
  return column;
}

Value IcebergColumnDefinition::GetFieldIds(bool with_nullability) const {
  child_list_t<Value> ids;
  ids.reserve(children.size() + 2);
  ids.emplace_back(FieldID::DUCKDB_FIELD_ID, Value::INTEGER(id));
  if (with_nullability) {
    ids.emplace_back(FieldID::DUCKDB_NULLABLE, Value::BOOLEAN(!required));
  }
  for (const auto& child : children) {
    if (child->type.id() != LogicalTypeId::SQLNULL) {
      ids.emplace_back(child->name, child->GetFieldIds(with_nullability));
    }
  }
  return Value::STRUCT(std::move(ids));
}

static bool ReadsNullStructAsEmpty() {
  return !Settings::Find(
            irs::Runtime::Get().Config(),
            IcebergUnsafeStructNullDefaultInterpSetting::SettingIndex)
            .value.IsNull();
}

Value IcebergColumnDefinition::GetInitialDefault() const {
  Value result = initial_default ? *initial_default : Value(type);
  if (type.id() != LogicalTypeId::STRUCT || !result.IsNull() ||
      !ReadsNullStructAsEmpty()) {
    return result;
  }
  std::vector<Value> child_defaults;
  child_defaults.reserve(children.size());
  for (auto& child : children) {
    child_defaults.push_back(child->GetInitialDefault());
  }
  return Value::STRUCT(type, std::move(child_defaults));
}

Value IcebergColumnDefinition::GetWriteDefault() const {
  optional_ptr<Value> default_to_use;
  if (write_default) {
    //! Use write-default if it's set
    default_to_use = write_default.get();
  } else if (initial_default) {
    //! If it's not set, use the initial-default (if that *is* set)
    default_to_use = initial_default.get();
  }
  Value result = default_to_use ? *default_to_use : Value(type);
  if (type.id() != LogicalTypeId::STRUCT || !result.IsNull() ||
      !ReadsNullStructAsEmpty()) {
    return result;
  }
  std::vector<Value> child_defaults;
  child_defaults.reserve(children.size());
  for (auto& child : children) {
    child_defaults.push_back(child->GetWriteDefault());
  }
  return Value::STRUCT(type, std::move(child_defaults));
}

static std::unique_ptr<rest_api_objects::Type> TypeToRESTObject(
  const IcebergColumnDefinition& column) {
  auto type = std::make_unique<rest_api_objects::Type>();
  const auto& children = column.GetChildren();
  switch (column.type.id()) {
    case LogicalTypeId::STRUCT: {
      auto& fields = type->struct_type.emplace();
      fields.type = "struct";
      fields.fields.reserve(children.size());
      for (const auto& child : children) {
        fields.fields.push_back(std::make_unique<rest_api_objects::StructField>(
          child->ToRESTObject()));
      }
      break;
    }
    case LogicalTypeId::LIST: {
      const auto& element = *children[0];
      auto& list = type->list_type.emplace();
      list.type = "list";
      list.element_id = element.id;
      list.element = TypeToRESTObject(element);
      list.element_required = element.required;
      break;
    }
    case LogicalTypeId::MAP: {
      const auto& key = *children[0];
      const auto& value = *children[1];
      auto& map = type->map_type.emplace();
      map.type = "map";
      map.key_id = key.id;
      map.key = TypeToRESTObject(key);
      map.value_id = value.id;
      map.value = TypeToRESTObject(value);
      map.value_required = value.required;
      break;
    }
    default:
      type->primitive_type.emplace().value =
        column.geo_type.empty()
          ? IcebergTypeHelper::LogicalTypeToIcebergType(column.type)
          : column.geo_type;
      break;
  }
  return type;
}

rest_api_objects::StructField IcebergColumnDefinition::ToRESTObject() const {
  rest_api_objects::StructField field;
  field.id = id;
  field.name = name;
  field.required = required;
  field._doc = doc;
  field.type = TypeToRESTObject(*this);
  if (initial_default && !initial_default->IsNull()) {
    field.initial_default =
      IcebergTypeHelper::PrimitiveTypeFromValue(*initial_default);
  }
  if (write_default && !write_default->IsNull()) {
    field.write_default =
      IcebergTypeHelper::PrimitiveTypeFromValue(*write_default);
  }
  return field;
}

void IcebergColumnDefinition::SetWriteDefault(const Value& default_value,
                                              idx_t iceberg_version) {
  if (iceberg_version < 3) {
    if (!default_value.IsNull()) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
        ERR_MSG("non-null DEFAULT values are not supported for <V3 tables"));
    }
    return;
  }

  if (type.id() != LogicalTypeId::STRUCT || default_value.IsNull()) {
    write_default = std::make_unique<Value>(default_value);
    return;
  }

  auto& default_children = StructValue::GetChildren(default_value);
  D_ASSERT(default_children.size() == children.size());
  write_default = std::make_unique<Value>(Value(type));
  for (idx_t child_idx = 0; child_idx < children.size(); child_idx++) {
    children[child_idx]->SetWriteDefault(default_children[child_idx],
                                         iceberg_version);
  }
}

static bool DefaultsAreEqual(const std::unique_ptr<Value>& a,
                             const std::unique_ptr<Value>& b) {
  const bool a_is_null = !a || a->IsNull();
  const bool b_is_null = !b || b->IsNull();

  if (a_is_null && b_is_null) {
    return true;
  }
  if (a_is_null != b_is_null) {
    return false;
  }
  return ValueOperations::NotDistinctFrom(*a, *b);
}

void IcebergColumnDefinition::RemoveChild(std::string_view name) {
  auto it = absl::c_find_if(
    children, [&](const std::unique_ptr<IcebergColumnDefinition>& child) {
      return child->name == name;
    });
  if (it == children.end()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("Can't delete child by name '", name,
                            "', no child by that name exists"));
  }
  children.erase(it);
  RewriteType();
}

void IcebergColumnDefinition::AddChild(
  std::unique_ptr<IcebergColumnDefinition>&& child) {
  child->parent = this;
  children.emplace_back(std::move(child));
  RewriteType();
}

void IcebergColumnDefinition::RewriteType() {
  switch (type.id()) {
    case LogicalTypeId::STRUCT: {
      child_list_t<LogicalType> struct_children;
      struct_children.reserve(children.size());
      for (auto& child : children) {
        struct_children.emplace_back(child->name, child->type);
      }
      type = LogicalType::STRUCT(std::move(struct_children));
      break;
    }
    case LogicalTypeId::LIST: {
      if (children.size() != 1) {
        return;
      }
      type = LogicalType::LIST(children[0]->type);
      break;
    }
    case LogicalTypeId::MAP: {
      if (children.size() != 2) {
        return;
      }
      type = LogicalType::MAP(children[0]->type, children[1]->type);
      break;
    }
    default:
      if (parent) {
        parent->RewriteType();
      }
      return;
  }
  if (parent) {
    parent->RewriteType();
  }
}

optional_ptr<const IcebergColumnDefinition> IcebergColumnDefinition::GetChild(
  std::string_view name) const {
  auto it = absl::c_find_if(
    children, [&](const std::unique_ptr<IcebergColumnDefinition>& child) {
      return child->name == name;
    });
  if (it == children.end()) {
    return nullptr;
  }
  return (*it).get();
}

optional_ptr<const IcebergColumnDefinition> IcebergColumnDefinition::GetChild(
  idx_t index) const {
  if (index >= children.size()) {
    return nullptr;
  }
  return children[index].get();
}

bool IcebergColumnDefinition::Equals(
  const IcebergColumnDefinition& other) const {
  if (id != other.id) {
    return false;
  }
  if (name != other.name) {
    return false;
  }
  if (type != other.type || geo_type != other.geo_type) {
    return false;
  }
  if (required != other.required) {
    return false;
  }
  if (doc != other.doc) {
    return false;
  }
  if (children.size() != other.children.size()) {
    return false;
  }
  for (idx_t i = 0; i < children.size(); i++) {
    auto& a_child = children[i];
    auto& b_child = other.children[i];
    if (!a_child->Equals(*b_child)) {
      return false;
    }
  }

  if (!DefaultsAreEqual(initial_default, other.initial_default)) {
    return false;
  }
  if (!DefaultsAreEqual(write_default, other.write_default)) {
    return false;
  }
  return true;
}

}  // namespace duckdb
