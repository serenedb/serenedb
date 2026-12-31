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
#include <absl/strings/str_split.h>
#include <absl/strings/strip.h>
#include <fast_float/fast_float.h>

#include <magic_enum/magic_enum.hpp>
#include <utility>

#include "iresearch/types/blob.hpp"
#include "iresearch/types/decimal.hpp"
#include "iresearch/types/geometry.hpp"
#include "iresearch/types/geometry_crs.hpp"
#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/logical_type_info.hpp"
#include "iresearch/utils/containers/find.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/hash/crypto.hpp"
#include "iresearch/utils/string/util.hpp"
#include "server/remote/iceberg/rest/type.hpp"

namespace duckdb {
namespace {

LogicalType ParseDecimalType(std::string_view type_str) {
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

constexpr std::string_view kDefinedBy = "projjson:";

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

std::string_view UnquotedParameter(std::string_view text) {
  text = absl::StripAsciiWhitespace(text);
  for (const std::string_view quote : {"'", "\""}) {
    if (auto inner = text; absl::ConsumePrefix(&inner, quote) &&
                           absl::ConsumeSuffix(&inner, quote)) {
      return absl::StripAsciiWhitespace(inner);
    }
  }
  return text;
}

LogicalType ParseGeoType(LogicalTypeId id, std::string_view type_str,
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
      absl::ConsumePrefix(&property, kDefinedBy)) {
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

}  // namespace

std::string IcebergTypeHelper::LogicalTypeToIcebergType(
  const LogicalType& type) {
  switch (type.id()) {
    case LogicalTypeId::BOOLEAN:
      return "boolean";
    case LogicalTypeId::INTEGER:
      return "int";
    case LogicalTypeId::BIGINT:
      return "long";
    case LogicalTypeId::FLOAT:
      return "float";
    case LogicalTypeId::DOUBLE:
      return "double";
    case LogicalTypeId::DATE:
      return "date";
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
    case LogicalTypeId::VARCHAR:
      if (type.IsJSONType()) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                        ERR_MSG("Type JSON is not a valid Iceberg Type"));
      }
      return "string";
    case LogicalTypeId::UUID:
      return "uuid";
    case LogicalTypeId::BLOB:
      return "binary";
    case LogicalTypeId::VARIANT:
      return "variant";
    case LogicalTypeId::SQLNULL:
      return "unknown";
    case LogicalTypeId::STRUCT:
      return "struct";
    case LogicalTypeId::LIST:
      return "list";
    case LogicalTypeId::MAP:
      return "map";
    case LogicalTypeId::HUGEINT:
      // Iceberg doesnt have native 128bit int, decimal(38,0) covers the range
      return "decimal(38, 0)";
    case LogicalTypeId::DECIMAL:
      return absl::StrCat("decimal(", DecimalType::GetWidth(type), ", ",
                          DecimalType::GetScale(type), ")");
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
    default:
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                      ERR_MSG("Column type ", magic_enum::enum_name(type.id()),
                              " is not a valid Iceberg Type."));
  }
}

void IcebergTypeHelper::DefineType(const LogicalType& type,
                                   IcebergProperties& properties) {
  const auto* crs = GeoType::IsGeo(type) ? GeoType::GetCRS(type) : nullptr;
  if (!crs) {
    return;
  }
  if (auto property = DefiningProperty(*crs); !property.empty()) {
    properties.insert_or_assign(std::move(property), crs->GetDefinition());
  }
}

LogicalType IcebergTypeHelper::IcebergTypeToLogicalType(
  std::string_view name, const IcebergProperties& properties) {
  if (name == "boolean") {
    return LogicalType::BOOLEAN;
  }
  if (name == "int") {
    return LogicalType::INTEGER;
  }
  if (name == "long") {
    return LogicalType::BIGINT;
  }
  if (name == "float") {
    return LogicalType::FLOAT;
  }
  if (name == "double") {
    return LogicalType::DOUBLE;
  }
  if (name == "date") {
    return LogicalType::DATE;
  }
  if (name == "time") {
    return LogicalType::TIME;
  }
  if (name == "timestamp") {
    return LogicalType::TIMESTAMP;
  }
  if (name == "timestamptz") {
    return LogicalType::TIMESTAMP_TZ;
  }
  if (name == "timestamp_ns") {
    return LogicalType::TIMESTAMP_NS;
  }
  if (name == "timestamptz_ns") {
    return LogicalType::TIMESTAMP_TZ_NS;
  }
  if (name == "string") {
    return LogicalType::VARCHAR;
  }
  if (name == "uuid") {
    return LogicalType::UUID;
  }
  if (name == "binary") {
    return LogicalType::BLOB;
  }
  if (name == "variant") {
    return LogicalType::VARIANT();
  }
  if (name == "unknown") {
    return LogicalType::SQLNULL;
  }
  if (name.starts_with("fixed")) {
    // FIXME: use fixed size type in DuckDB
    return LogicalType::BLOB;
  }
  if (name.starts_with("decimal")) {
    return ParseDecimalType(name);
  }
  if (auto parameters = name; absl::ConsumePrefix(&parameters, "geometry")) {
    return ParseGeoType(LogicalTypeId::GEOMETRY, name, parameters, properties);
  }
  if (auto parameters = name; absl::ConsumePrefix(&parameters, "geography")) {
    return ParseGeoType(LogicalTypeId::GEOGRAPHY, name, parameters, properties);
  }
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                  ERR_MSG("Unrecognized primitive type: ", name));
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
      result.binary_type_value = rest_api_objects::BinaryTypeValue();
      result.binary_type_value->value =
        absl::BytesToHexString<true>(value.GetValueUnsafe<string_t>().AsView());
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

}  // namespace duckdb
