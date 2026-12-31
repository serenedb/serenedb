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

#include "server/remote/iceberg/metadata/type.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>
#include <absl/strings/escaping.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>

#include <utility>

#include "iresearch/types/blob.hpp"
#include "iresearch/types/geometry_crs.hpp"
#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/logical_type_info.hpp"
#include "iresearch/utils/containers/reserve.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/hash/crypto.hpp"
#include "iresearch/utils/string/util.hpp"
#include "server/remote/iceberg/constants.hpp"
#include "server/remote/iceberg/rest/list_type.hpp"
#include "server/remote/iceberg/rest/map_type.hpp"
#include "server/remote/iceberg/rest/struct_field.hpp"
#include "server/remote/iceberg/rest/struct_type.hpp"
#include "server/remote/iceberg/rest/type.hpp"

namespace duckdb {

static std::string ConvertBlobDefault(const string_t& str) {
  return absl::BytesToHexString<true>(str.AsView());
}

namespace {

std::string DefiningProperty(const CoordinateReferenceSystem& crs) {
  if (crs.GetType() != CoordinateReferenceSystemType::PROJJSON ||
      crs.IsRegistered()) {
    return {};
  }
  irs::Sha256 hash;
  hash.Update(crs.GetDefinition());
  const auto digest = irs::ToHex(hash.Finish());
  return absl::StrCat("crs-", std::string_view{digest.data(), 16});
}

}  // namespace

std::string IcebergTypeHelper::LogicalTypeToIcebergType(
  const LogicalType& type) {
  switch (type.id()) {
    case LogicalTypeId::INTEGER:
      return "int";
    case LogicalTypeId::BOOLEAN:
      return "boolean";
    case LogicalTypeId::VARCHAR: {
      if (type.IsJSONType()) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                        ERR_MSG("Type JSON is not a valid Iceberg Type"));
      }
      return "string";
    }
    case LogicalTypeId::DATE:
      return "date";
    case LogicalTypeId::BIGINT:
      return "long";
    case LogicalTypeId::HUGEINT:
      // Iceberg doesnt have native 128bit int, decimal(38,0) covers the range
      return "decimal(38, 0)";
    case LogicalTypeId::FLOAT:
      return "float";
    case LogicalTypeId::DOUBLE:
      return "double";
    case LogicalTypeId::DECIMAL: {
      auto width = DecimalType::GetWidth(type);
      auto scale = DecimalType::GetScale(type);
      return absl::StrCat("decimal(", width, ", ", scale, ")");
    }
    case LogicalTypeId::UUID:
      return "uuid";
    case LogicalTypeId::BLOB:
      return "binary";
    case LogicalTypeId::STRUCT:
      return "struct";
    case LogicalTypeId::LIST:
      // Iceberg doesn't support fixed array lengths
      return "list";
    case LogicalTypeId::TIME:
      return "time";
    case LogicalTypeId::TIMESTAMP:
      return "timestamp";
    case LogicalTypeId::TIMESTAMP_TZ:
      return "timestamptz";
    case LogicalTypeId::TIMESTAMP_NS:
      return "timestamp_ns";
    case LogicalTypeId::TIMESTAMP_TZ_NS:
      return "timestamptz_ns";
    case LogicalTypeId::MAP:
      return "map";
    case LogicalTypeId::VARIANT: {
      return "variant";
    }
    case LogicalTypeId::GEOMETRY:
    case LogicalTypeId::GEOGRAPHY: {
      const bool on_globe = type.id() == LogicalTypeId::GEOGRAPHY;
      const auto* crs = GeoType::GetCRS(type);
      const auto name = [&] -> std::string {
        if (!crs) {
          return std::string{CoordinateReferenceSystem::kUnknownInFiles};
        }
        const auto property = DefiningProperty(*crs);
        return property.empty() ? crs->GetIdentifier()
                                : absl::StrCat(kDefinedBy, property);
      }();
      if (absl::EqualsIgnoreCase(
            name, CoordinateReferenceSystem::Wgs84().GetIdentifier())) {
        return on_globe ? "geography" : "geometry";
      }
      return on_globe ? absl::StrCat("geography(", name, ", spherical)")
                      : absl::StrCat("geometry(", name, ")");
    }
    case LogicalTypeId::SQLNULL: {
      return "unknown";
    }
    default:
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                      ERR_MSG("Column type ", magic_enum::enum_name(type.id()),
                              " is not a valid Iceberg Type."));
  }
}

JSONMutableValue IcebergTypeHelper::PrimitiveTypeValueToJSON(
  JSONWriter& writer, const rest_api_objects::PrimitiveTypeValue& value) {
  if (value.boolean_type_value) {
    return writer.CreateBoolean(value.boolean_type_value->value);
  } else if (value.long_type_value) {
    return writer.CreateSignedInteger(value.long_type_value->value);
  } else if (value.integer_type_value) {
    return writer.CreateSignedInteger(value.integer_type_value->value);
  } else if (value.double_type_value) {
    return writer.CreateDouble(value.double_type_value->value);
  } else if (value.float_type_value) {
    return writer.CreateDouble(value.float_type_value->value);
  } else if (value.decimal_type_value) {
    auto& str = value.decimal_type_value->value;
    return writer.CreateString(str);
  } else if (value.string_type_value) {
    auto& str = value.string_type_value->value;
    return writer.CreateString(str);
  } else if (value.uuidtype_value) {
    auto& str = value.uuidtype_value->value;
    return writer.CreateString(str);
  } else if (value.date_type_value) {
    auto& str = value.date_type_value->value;
    return writer.CreateString(str);
  } else if (value.time_type_value) {
    auto& str = value.time_type_value->value;
    return writer.CreateString(str);
  } else if (value.timestamp_type_value) {
    auto& str = value.timestamp_type_value->value;
    return writer.CreateString(str);
  } else if (value.timestamp_tz_type_value) {
    auto& str = value.timestamp_tz_type_value->value;
    return writer.CreateString(str);
  } else if (value.timestamp_nano_type_value) {
    auto& str = value.timestamp_nano_type_value->value;
    return writer.CreateString(str);
  } else if (value.timestamp_tz_nano_type_value) {
    auto& str = value.timestamp_tz_nano_type_value->value;
    return writer.CreateString(str);
  } else if (value.fixed_type_value) {
    auto& str = value.fixed_type_value->value;
    return writer.CreateString(str);
  } else if (value.binary_type_value) {
    auto& str = value.binary_type_value->value;
    return writer.CreateString(str);
  } else {
    return writer.CreateNull();
  }
}

rest_api_objects::PrimitiveTypeValue IcebergTypeHelper::PrimitiveTypeFromValue(
  const Value& value) {
  rest_api_objects::PrimitiveTypeValue result;

  SDB_ASSERT(!value.IsNull());
  auto& type = value.type();
  switch (type.id()) {
    case LogicalTypeId::VARIANT: {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
        ERR_MSG("DEFAULT values for VARIANT are not supported yet"));
    }
    //! BooleanTypeValue
    case LogicalTypeId::BOOLEAN: {
      result.boolean_type_value = rest_api_objects::BooleanTypeValue();
      result.boolean_type_value->value = value.GetValue<bool>();
      return result;
    }
    case LogicalTypeId::INTEGER: {
      result.integer_type_value = rest_api_objects::IntegerTypeValue();
      result.integer_type_value->value = value.GetValue<int32_t>();
      return result;
    }
    case LogicalTypeId::BIGINT: {
      result.long_type_value = rest_api_objects::LongTypeValue();
      result.long_type_value->value = value.GetValue<int64_t>();
      return result;
    }
    case LogicalTypeId::FLOAT: {
      result.float_type_value = rest_api_objects::FloatTypeValue();
      result.float_type_value->value = value.GetValue<float>();
      return result;
    }
    case LogicalTypeId::DOUBLE: {
      result.double_type_value = rest_api_objects::DoubleTypeValue();
      result.double_type_value->value = value.GetValue<double>();
      return result;
    }
    //! DecimalTypeValue
    case LogicalTypeId::DECIMAL: {
      //! FIXME: Spec says scientific notation should be used for negative scale
      //! decimals
      result.string_type_value = rest_api_objects::StringTypeValue();
      result.string_type_value->value = value.ToString();
      return result;
    }
    //! NOTE: when parsing we can't differentiate between these, so we set
    //! string_type StringTypeValue UUIDTypeValue DateTypeValue TimeTypeValue
    case LogicalTypeId::UUID:
    case LogicalTypeId::DATE:
    case LogicalTypeId::TIME:
    case LogicalTypeId::VARCHAR: {
      result.string_type_value = rest_api_objects::StringTypeValue();
      result.string_type_value->value = value.ToString();
      return result;
    }
    //! TimestampTypeValue
    //! TimestampNanoTypeValue
    //! TimestampTzTypeValue
    //! TimestampTzNanoTypeValue
    case LogicalTypeId::TIMESTAMP:
    case LogicalTypeId::TIMESTAMP_NS:
    case LogicalTypeId::TIMESTAMP_TZ:
    case LogicalTypeId::TIMESTAMP_TZ_NS: {
      auto str = value.ToString();
      absl::c_replace(str, ' ', 'T');

      if (type.id() == LogicalTypeId::TIMESTAMP ||
          type.id() == LogicalTypeId::TIMESTAMP_NS) {
        result.string_type_value = rest_api_objects::StringTypeValue();
        result.string_type_value->value = std::move(str);
        return result;
      }

      str += ":00";
      result.string_type_value = rest_api_objects::StringTypeValue();
      result.string_type_value->value = std::move(str);
      return result;
    }
    //! FIXME: missing FixedTypeValue
    //! BinaryTypeValue
    case LogicalTypeId::BLOB: {
      auto str = value.GetValueUnsafe<string_t>();
      auto blob_str = ConvertBlobDefault(str);

      result.binary_type_value = rest_api_objects::BinaryTypeValue();
      result.binary_type_value->value = blob_str;
      return result;
    }
    default:
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                      ERR_MSG("DEFAULT values for nested types (like ",
                              type.ToString(), ") not implemented"));
  }
}

int32_t IcebergTypeHelper::MinimumFormatVersion(const LogicalType& type) {
  switch (type.id()) {
    case LogicalTypeId::TIMESTAMP_NS:
    case LogicalTypeId::TIMESTAMP_TZ_NS:
    case LogicalTypeId::VARIANT:
    case LogicalTypeId::GEOMETRY:
    case LogicalTypeId::GEOGRAPHY:
    case LogicalTypeId::SQLNULL:
      return 3;
    case LogicalTypeId::STRUCT: {
      int32_t result = 1;
      for (auto& child : StructType::GetChildTypes(type)) {
        result = std::max(result, MinimumFormatVersion(child.second));
      }
      return result;
    }
    case LogicalTypeId::LIST:
      return MinimumFormatVersion(ListType::GetChildType(type));
    case LogicalTypeId::MAP:
      return std::max(MinimumFormatVersion(MapType::KeyType(type)),
                      MinimumFormatVersion(MapType::ValueType(type)));
    default:
      return 1;
  }
}

rest_api_objects::StructField IcebergTypeHelper::CreateIcebergRestType(
  std::string_view name, const LogicalType& type, bool required,
  const Value& default_val, absl::FunctionRef<idx_t()> get_next_id,
  idx_t iceberg_version, IcebergProperties& properties) {
  rest_api_objects::StructField result;
  result.id = static_cast<int32_t>(get_next_id());
  result.name = name;
  result.type = std::make_unique<rest_api_objects::Type>();
  result.required = required;

  if (!default_val.IsNull() && type.id() != LogicalTypeId::STRUCT) {
    result.initial_default =
      IcebergTypeHelper::PrimitiveTypeFromValue(default_val);
    if (iceberg_version >= 3) {
      result.write_default =
        IcebergTypeHelper::PrimitiveTypeFromValue(default_val);
    }
  }
  auto& rest_type = *result.type;

  switch (type.id()) {
    case LogicalTypeId::MAP: {
      rest_type.map_type = rest_api_objects::MapType();
      rest_type.map_type->type = "map";

      auto key_field =
        CreateIcebergRestType("key", MapType::KeyType(type), true, Value(),
                              get_next_id, iceberg_version, properties);
      rest_type.map_type->key_id = key_field.id;
      rest_type.map_type->key = std::move(key_field.type);

      auto value_field =
        CreateIcebergRestType("value", MapType::ValueType(type), false, Value(),
                              get_next_id, iceberg_version, properties);
      rest_type.map_type->value_id = value_field.id;
      rest_type.map_type->value = std::move(value_field.type);
      rest_type.map_type->value_required = value_field.required;

      return result;
    }
    case LogicalTypeId::STRUCT: {
      rest_type.struct_type = rest_api_objects::StructType();
      rest_type.struct_type->type = "struct";
      auto& children = StructType::GetChildTypes(type);

      irs::containers::ReserveMore(rest_type.struct_type->fields,
                                   children.size());
      for (idx_t i = 0; i < children.size(); i++) {
        const auto& [child_name, child_type] = children[i];
        const auto child_default = default_val.IsNull()
                                     ? Value()
                                     : StructValue::GetChildren(default_val)[i];
        rest_type.struct_type->fields.push_back(
          std::make_unique<rest_api_objects::StructField>(
            CreateIcebergRestType(child_name, child_type, false, child_default,
                                  get_next_id, iceberg_version, properties)));
      }
      return result;
    }
    case LogicalTypeId::LIST: {
      rest_type.list_type = rest_api_objects::ListType();

      auto element_field = CreateIcebergRestType(
        "element", ListType::GetChildType(type), false, Value(), get_next_id,
        iceberg_version, properties);
      rest_type.list_type->type = "list";
      rest_type.list_type->element_id = element_field.id;
      rest_type.list_type->element = std::move(element_field.type);
      rest_type.list_type->element_required = element_field.required;
      return result;
    }
    case LogicalTypeId::ARRAY: {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
        ERR_MSG(
          "Array type not supported in Iceberg type. Please cast to LIST"));
    }
    default:
      rest_type.primitive_type = rest_api_objects::PrimitiveType();
      rest_type.primitive_type->value =
        IcebergTypeHelper::LogicalTypeToIcebergType(type);
      if (const auto* crs =
            GeoType::IsGeo(type) ? GeoType::GetCRS(type) : nullptr) {
        if (auto property = DefiningProperty(*crs); !property.empty()) {
          properties.insert_or_assign(std::move(property),
                                      crs->GetDefinition());
        }
      }
      return result;
  }
}

}  // namespace duckdb
