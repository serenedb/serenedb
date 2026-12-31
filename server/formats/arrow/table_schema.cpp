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

#include "server/formats/arrow/table_schema.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>
#include <absl/strings/str_split.h>
#include <absl/strings/string_view.h>
#include <absl/strings/strip.h>
#include <fast_float/fast_float.h>

#include <magic_enum/magic_enum.hpp>

#include "iresearch/runtime/config.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/debug/d_assert.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/formats/arrow/arrow.hpp"
#include "server/formats/arrow/extension.hpp"
#include "server/formats/arrow/geoarrow.hpp"
#include "server/formats/arrow/variant.hpp"

namespace duckdb {
namespace {

template<typename T>
T ParseArrowFormatInteger(std::string_view text, std::string_view format) {
  constexpr fast_float::parse_options kStoSyntax{
    fast_float::chars_format::allow_leading_plus |
    fast_float::chars_format::skip_white_space};
  T value = 0;
  if (fast_float::from_chars_advanced(text.data(), text.data() + text.size(),
                                      value, kStoSyntax)
        .ec != std::errc{}) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("Invalid number in Arrow format string: \"", format, "\""));
  }
  return value;
}

bool IsListFormat(std::string_view format) noexcept {
  return format == "+l" || format == "+L" || format == "+vl" || format == "+vL";
}

}  // namespace

void ArrowTableSchema::AddColumn(idx_t index, std::shared_ptr<ArrowType> type,
                                 const std::string& name) {
  D_ASSERT(arrow_convert_data.find(index) == arrow_convert_data.end());
  if (index >= types.size()) {
    types.resize(index + 1);
    column_names.resize(index + 1);
  }
  types[index] = type->GetDuckType(true);
  column_names[index] = name;
  arrow_convert_data.emplace(index, std::move(type));
}

void ArrowType::SetDictionary(std::unique_ptr<ArrowType> dictionary) {
  D_ASSERT(!this->dictionary_type);
  dictionary_type = std::move(dictionary);
}

const ArrowType& ArrowType::GetDictionary() const {
  D_ASSERT(dictionary_type);
  return *dictionary_type;
}

void ArrowType::SetRunEndEncoded() {
  D_ASSERT(type_info);
  D_ASSERT(type_info->type == ArrowTypeInfoType::STRUCT);
  auto& struct_info = downCast<ArrowStructInfo>(*type_info);
  D_ASSERT(struct_info.ChildCount() == 2);

  auto actual_type = struct_info.GetChild(1).GetDuckType();
  // Override the duckdb type to the actual type
  type = std::move(actual_type);
  run_end_encoded = true;
}

void ArrowType::ThrowIfInvalid() const {
  if (type.id() == LogicalTypeId::INVALID) {
    THROW_SQL_ERROR(ERR_CODE(not_implemented ? ERRCODE_FEATURE_NOT_SUPPORTED
                                             : ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG(error_message));
  }
}

std::unique_ptr<ArrowType> ArrowType::GetTypeFromFormat(std::string& format) {
  if (format == "n") {
    return std::make_unique<ArrowType>(LogicalType::SQLNULL);
  } else if (format == "b") {
    return std::make_unique<ArrowType>(LogicalType::BOOLEAN);
  } else if (format == "c") {
    return std::make_unique<ArrowType>(LogicalType::TINYINT);
  } else if (format == "s") {
    return std::make_unique<ArrowType>(LogicalType::SMALLINT);
  } else if (format == "i") {
    return std::make_unique<ArrowType>(LogicalType::INTEGER);
  } else if (format == "l") {
    return std::make_unique<ArrowType>(LogicalType::BIGINT);
  } else if (format == "C") {
    return std::make_unique<ArrowType>(LogicalType::UTINYINT);
  } else if (format == "S") {
    return std::make_unique<ArrowType>(LogicalType::USMALLINT);
  } else if (format == "I") {
    return std::make_unique<ArrowType>(LogicalType::UINTEGER);
  } else if (format == "L") {
    return std::make_unique<ArrowType>(LogicalType::UBIGINT);
  } else if (format == "f") {
    return std::make_unique<ArrowType>(LogicalType::FLOAT);
  } else if (format == "g") {
    return std::make_unique<ArrowType>(LogicalType::DOUBLE);
  } else if (format[0] == 'd') {  //! this can be either decimal128 or decimal
                                  //! 256 (e.g., d:38,0)
    std::vector<std::string_view> extra_info = absl::StrSplit(format, ':');
    if (extra_info.back().empty()) {
      extra_info.pop_back();
    }
    if (extra_info.size() != 2) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG("Decimal format of Arrow object is incomplete, it is missing "
                "the scale and width. Current format: ",
                format));
    }
    const std::vector<std::string_view> parameters =
      absl::StrSplit(extra_info[1], ',', absl::SkipEmpty());
    // Parameters must always be 2 or 3 values (i.e., width, scale and an
    // optional bit-width)
    if (parameters.size() != 2 && parameters.size() != 3) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG("Decimal format of Arrow object is incomplete, it is missing "
                "the scale or width. Current format: ",
                format));
    }
    const auto width = ParseArrowFormatInteger<uint64_t>(parameters[0], format);
    const auto scale = ParseArrowFormatInteger<uint64_t>(parameters[1], format);
    uint64_t bitwidth = 128;
    if (parameters.size() == 3) {
      // We have a bit-width defined
      bitwidth = ParseArrowFormatInteger<uint64_t>(parameters[2], format);
    }
    if (width > 38 || bitwidth > 128) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
        ERR_MSG("Unsupported Internal Arrow Type for Decimal ", format));
    }
    switch (bitwidth) {
      case 32:
        return std::make_unique<ArrowType>(
          LogicalType::DECIMAL(NumericCast<uint8_t>(width),
                               NumericCast<uint8_t>(scale)),
          std::make_unique<ArrowDecimalInfo>(DecimalBitWidth::DECIMAL_32));
      case 64:
        return std::make_unique<ArrowType>(
          LogicalType::DECIMAL(NumericCast<uint8_t>(width),
                               NumericCast<uint8_t>(scale)),
          std::make_unique<ArrowDecimalInfo>(DecimalBitWidth::DECIMAL_64));
      case 128:
        return std::make_unique<ArrowType>(
          LogicalType::DECIMAL(NumericCast<uint8_t>(width),
                               NumericCast<uint8_t>(scale)),
          std::make_unique<ArrowDecimalInfo>(DecimalBitWidth::DECIMAL_128));
      case 256:
        return std::make_unique<ArrowType>(
          LogicalType::DECIMAL(NumericCast<uint8_t>(width),
                               NumericCast<uint8_t>(scale)),
          std::make_unique<ArrowDecimalInfo>(DecimalBitWidth::DECIMAL_256));
      default:
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                        ERR_MSG("Unsupported bit-width value of ", bitwidth,
                                "  for Arrow Decimal type"));
    }
  } else if (format == "u") {
    return std::make_unique<ArrowType>(
      LogicalType::VARCHAR,
      std::make_unique<ArrowStringInfo>(ArrowVariableSizeType::NORMAL));
  } else if (format == "U") {
    return std::make_unique<ArrowType>(
      LogicalType::VARCHAR,
      std::make_unique<ArrowStringInfo>(ArrowVariableSizeType::SUPER_SIZE));
  } else if (format == "vu") {
    return std::make_unique<ArrowType>(
      LogicalType::VARCHAR,
      std::make_unique<ArrowStringInfo>(ArrowVariableSizeType::VIEW));
  } else if (format == "tsn:") {
    return std::make_unique<ArrowType>(LogicalTypeId::TIMESTAMP_NS);
  } else if (format == "tsu:") {
    return std::make_unique<ArrowType>(LogicalTypeId::TIMESTAMP);
  } else if (format == "tsm:") {
    return std::make_unique<ArrowType>(LogicalTypeId::TIMESTAMP_MS);
  } else if (format == "tss:") {
    return std::make_unique<ArrowType>(LogicalTypeId::TIMESTAMP_SEC);
  } else if (format == "tdD") {
    return std::make_unique<ArrowType>(
      LogicalType::DATE,
      std::make_unique<ArrowDateTimeInfo>(ArrowDateTimeType::DAYS));
  } else if (format == "tdm") {
    return std::make_unique<ArrowType>(
      LogicalType::DATE,
      std::make_unique<ArrowDateTimeInfo>(ArrowDateTimeType::MILLISECONDS));
  } else if (format == "tts") {
    return std::make_unique<ArrowType>(
      LogicalType::TIME,
      std::make_unique<ArrowDateTimeInfo>(ArrowDateTimeType::SECONDS));
  } else if (format == "ttm") {
    return std::make_unique<ArrowType>(
      LogicalType::TIME,
      std::make_unique<ArrowDateTimeInfo>(ArrowDateTimeType::MILLISECONDS));
  } else if (format == "ttu") {
    return std::make_unique<ArrowType>(
      LogicalType::TIME,
      std::make_unique<ArrowDateTimeInfo>(ArrowDateTimeType::MICROSECONDS));
  } else if (format == "ttn") {
    return std::make_unique<ArrowType>(
      LogicalType::TIME_NS,
      std::make_unique<ArrowDateTimeInfo>(ArrowDateTimeType::NANOSECONDS));
  } else if (format == "tDs") {
    return std::make_unique<ArrowType>(
      LogicalType::INTERVAL,
      std::make_unique<ArrowDateTimeInfo>(ArrowDateTimeType::SECONDS));
  } else if (format == "tDm") {
    return std::make_unique<ArrowType>(
      LogicalType::INTERVAL,
      std::make_unique<ArrowDateTimeInfo>(ArrowDateTimeType::MILLISECONDS));
  } else if (format == "tDu") {
    return std::make_unique<ArrowType>(
      LogicalType::INTERVAL,
      std::make_unique<ArrowDateTimeInfo>(ArrowDateTimeType::MICROSECONDS));
  } else if (format == "tDn") {
    return std::make_unique<ArrowType>(
      LogicalType::INTERVAL,
      std::make_unique<ArrowDateTimeInfo>(ArrowDateTimeType::NANOSECONDS));
  } else if (format == "tiD") {
    return std::make_unique<ArrowType>(
      LogicalType::INTERVAL,
      std::make_unique<ArrowDateTimeInfo>(ArrowDateTimeType::DAYS));
  } else if (format == "tiM") {
    return std::make_unique<ArrowType>(
      LogicalType::INTERVAL,
      std::make_unique<ArrowDateTimeInfo>(ArrowDateTimeType::MONTHS));
  } else if (format == "tin") {
    return std::make_unique<ArrowType>(
      LogicalType::INTERVAL,
      std::make_unique<ArrowDateTimeInfo>(ArrowDateTimeType::MONTH_DAY_NANO));
  } else if (format == "z") {
    auto type_info =
      std::make_unique<ArrowStringInfo>(ArrowVariableSizeType::NORMAL);
    return std::make_unique<ArrowType>(LogicalType::BLOB, std::move(type_info));
  } else if (format == "Z") {
    auto type_info =
      std::make_unique<ArrowStringInfo>(ArrowVariableSizeType::SUPER_SIZE);
    return std::make_unique<ArrowType>(LogicalType::BLOB, std::move(type_info));
  } else if (format == "vz") {
    auto type_info =
      std::make_unique<ArrowStringInfo>(ArrowVariableSizeType::VIEW);
    return std::make_unique<ArrowType>(LogicalType::BLOB, std::move(type_info));
  } else if (format[0] == 'w') {
    // Arrow C Data Interface spec: fixed-size binary is "w:NN", colon always at
    // position 1
    if (format.size() <= 2 || format[1] != ':') {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG("Invalid Arrow fixed-size binary format string: \"", format,
                "\""));
    }
    auto fixed_size = NumericCast<idx_t>(
      ParseArrowFormatInteger<int>(std::string_view(format).substr(2), format));
    auto type_info = std::make_unique<ArrowStringInfo>(fixed_size);
    return std::make_unique<ArrowType>(LogicalType::BLOB, std::move(type_info));
  } else if (format[0] == 't' && format[1] == 's') {
    // Timestamp with Timezone
    // TODO right now we just get the UTC value. We probably want to support
    // this properly in the future
    std::unique_ptr<ArrowTypeInfo> type_info;
    if (format[2] == 'n') {
      type_info =
        std::make_unique<ArrowDateTimeInfo>(ArrowDateTimeType::NANOSECONDS);
      return std::make_unique<ArrowType>(LogicalType::TIMESTAMP_TZ_NS,
                                         std::move(type_info));
    } else if (format[2] == 'u') {
      type_info =
        std::make_unique<ArrowDateTimeInfo>(ArrowDateTimeType::MICROSECONDS);
    } else if (format[2] == 'm') {
      type_info =
        std::make_unique<ArrowDateTimeInfo>(ArrowDateTimeType::MILLISECONDS);
    } else if (format[2] == 's') {
      type_info =
        std::make_unique<ArrowDateTimeInfo>(ArrowDateTimeType::SECONDS);
    } else {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                      ERR_MSG(" Timestamptz precision of not accepted"));
    }
    return std::make_unique<ArrowType>(LogicalType::TIMESTAMP_TZ,
                                       std::move(type_info));
  }
  return nullptr;
}

std::unique_ptr<ArrowType> ArrowType::GetTypeFromFormat(
  const ArrowSchema& schema, std::string& format) {
  auto type = GetTypeFromFormat(format);

  if (type) {
    return type;
  }
  if (IsListFormat(format)) {
    return CreateListType(GetArrowLogicalType(*schema.children[0]), format);
  } else if (format[0] == '+' && format[1] == 'w') {
    // Arrow C Data Interface spec: fixed-size list is "+w:NN", colon always at
    // position 2
    if (format.size() <= 3 || format[2] != ':') {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("Invalid Arrow fixed-size list format string: \"",
                              format, "\""));
    }
    auto fixed_size = NumericCast<idx_t>(
      ParseArrowFormatInteger<int>(std::string_view(format).substr(3), format));
    auto child_type = GetArrowLogicalType(*schema.children[0]);

    auto array_type = LogicalType::ARRAY(child_type->GetDuckType(), fixed_size);
    auto type_info =
      std::make_unique<ArrowArrayInfo>(std::move(child_type), fixed_size);
    return std::make_unique<ArrowType>(array_type, std::move(type_info));
  } else if (format == "+s") {
    child_list_t<LogicalType> child_types;
    std::vector<std::shared_ptr<ArrowType>> children;
    for (idx_t type_idx = 0; type_idx < static_cast<idx_t>(schema.n_children);
         type_idx++) {
      children.emplace_back(GetArrowLogicalType(*schema.children[type_idx]));
      child_types.emplace_back(
        absl::NullSafeStringView(schema.children[type_idx]->name),
        children.back()->GetDuckType());
    }
    auto type_info = std::make_unique<ArrowStructInfo>(std::move(children));
    auto struct_type = std::make_unique<ArrowType>(
      LogicalType::STRUCT(std::move(child_types)), std::move(type_info));
    return struct_type;
  } else if (format[0] == '+' && format[1] == 'u') {
    child_list_t<LogicalType> members;
    std::vector<std::shared_ptr<ArrowType>> children;
    if (schema.n_children == 0) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                      ERR_MSG("Attempted to convert a UNION with no fields, "
                              "which is not supported"));
    }
    for (idx_t type_idx = 0; type_idx < static_cast<idx_t>(schema.n_children);
         type_idx++) {
      auto type = schema.children[type_idx];

      children.emplace_back(GetArrowLogicalType(*type));
      members.emplace_back(absl::NullSafeStringView(type->name),
                           children.back()->GetDuckType());
    }

    return std::make_unique<ArrowType>(
      LogicalType::UNION(members),
      CreateUnionInfo(format, std::move(children)));
  } else if (format == "+r") {
    child_list_t<LogicalType> members;
    std::vector<std::shared_ptr<ArrowType>> children;
    idx_t n_children = static_cast<idx_t>(schema.n_children);
    D_ASSERT(n_children == 2);
    D_ASSERT(absl::NullSafeStringView(schema.children[0]->name) == "run_ends");
    D_ASSERT(absl::NullSafeStringView(schema.children[1]->name) == "values");
    for (idx_t i = 0; i < n_children; i++) {
      auto type = schema.children[i];
      children.emplace_back(GetArrowLogicalType(*type));
      members.emplace_back(absl::NullSafeStringView(type->name),
                           children.back()->GetDuckType());
    }

    auto type_info = std::make_unique<ArrowStructInfo>(std::move(children));
    auto struct_type = std::make_unique<ArrowType>(LogicalType::STRUCT(members),
                                                   std::move(type_info));
    struct_type->SetRunEndEncoded();
    return struct_type;
  } else if (format == "+m") {
    auto& arrow_struct_type = *schema.children[0];
    D_ASSERT(arrow_struct_type.n_children == 2);
    auto key_type = GetArrowLogicalType(*arrow_struct_type.children[0]);
    auto value_type = GetArrowLogicalType(*arrow_struct_type.children[1]);
    child_list_t<LogicalType> key_value;
    key_value.emplace_back("key", key_type->GetDuckType());
    key_value.emplace_back("value", value_type->GetDuckType());

    auto map_type =
      LogicalType::MAP(key_type->GetDuckType(), value_type->GetDuckType());
    std::vector<std::shared_ptr<ArrowType>> children;
    children.reserve(2);
    children.push_back(std::move(key_type));
    children.push_back(std::move(value_type));
    auto inner_struct = std::make_unique<ArrowType>(
      LogicalType::STRUCT(std::move(key_value)),
      std::make_unique<ArrowStructInfo>(std::move(children)));
    auto map_type_info = ArrowListInfo::List(std::move(inner_struct),
                                             ArrowVariableSizeType::NORMAL);
    return std::make_unique<ArrowType>(map_type, std::move(map_type_info));
  }
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                  ERR_MSG("Unsupported Internal Arrow Type ", format));
}

std::vector<int8_t> ArrowType::UnionTypeIds(std::string_view format) {
  const auto invalid = [&] {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("Invalid Arrow union format string: \"", format, "\""));
  };
  auto text = format;
  if (!absl::ConsumePrefix(&text, "+us:") &&
      !absl::ConsumePrefix(&text, "+ud:")) {
    invalid();
  }
  std::vector<int8_t> ids;
  for (const auto id : absl::StrSplit(text, ',')) {
    const auto parsed = ParseArrowFormatInteger<int32_t>(id, format);
    if (parsed < 0 || parsed >= int32_t{ArrowUnionInfo::TYPE_IDS} ||
        absl::c_linear_search(ids, parsed)) {
      invalid();
    }
    ids.push_back(static_cast<int8_t>(parsed));
  }
  return ids;
}

std::unique_ptr<ArrowUnionInfo> ArrowType::CreateUnionInfo(
  std::string_view format, std::vector<std::shared_ptr<ArrowType>> children) {
  const auto ids = UnionTypeIds(format);
  if (ids.size() != children.size()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("Arrow union \"", format, "\" has ",
                            children.size(), " members"));
  }
  ArrowUnionInfo::MemberIds members;
  members.fill(ArrowUnionInfo::NO_MEMBER);
  for (size_t member = 0; member != ids.size(); ++member) {
    members[static_cast<size_t>(ids[member])] = static_cast<uint8_t>(member);
  }
  return std::make_unique<ArrowUnionInfo>(std::move(children), members,
                                          format.starts_with("+ud"));
}

std::unique_ptr<ArrowType> ArrowType::CreateListType(
  std::shared_ptr<ArrowType> child, std::string_view format) {
  if (!IsListFormat(format)) {
    return nullptr;
  }
  const auto type = LogicalType::LIST(child->GetDuckType());
  const auto size = format.back() == 'L' ? ArrowVariableSizeType::SUPER_SIZE
                                         : ArrowVariableSizeType::NORMAL;
  return std::make_unique<ArrowType>(
    type, format[1] == 'v' ? ArrowListInfo::ListView(std::move(child), size)
                           : ArrowListInfo::List(std::move(child), size));
}

LogicalType ArrowType::GetDuckType(bool use_dictionary) const {
  if (use_dictionary && dictionary_type) {
    return dictionary_type->GetDuckType();
  }
  if (!use_dictionary || type.IsNamed()) {
    return type;
  }
  // Dictionaries can exist in arbitrarily nested schemas
  // have to reconstruct the type
  auto id = type.id();
  switch (id) {
    case LogicalTypeId::STRUCT:
    case LogicalTypeId::TUPLE: {
      auto& struct_info = downCast<ArrowStructInfo>(*type_info);
      child_list_t<LogicalType> new_children;
      for (idx_t i = 0; i < struct_info.ChildCount(); i++) {
        auto& child = struct_info.GetChild(i);
        auto& child_name = StructType::GetChildName(type, i);
        new_children.emplace_back(child_name, child.GetDuckType(true));
      }
      if (id == LogicalTypeId::TUPLE) {
        return LogicalType::TUPLE(std::move(new_children));
      }
      return LogicalType::STRUCT(std::move(new_children));
    }
    case LogicalTypeId::LIST: {
      auto& list_info = downCast<ArrowListInfo>(*type_info);
      auto& child = list_info.GetChild();
      return LogicalType::LIST(child.GetDuckType(true));
    }
    case LogicalTypeId::ARRAY: {
      auto& array_info = downCast<ArrowArrayInfo>(*type_info);
      return LogicalType::ARRAY(array_info.GetChild().GetDuckType(true),
                                array_info.FixedSize());
    }
    case LogicalTypeId::MAP: {
      auto& list_info = downCast<ArrowListInfo>(*type_info);
      auto& struct_child = list_info.GetChild();
      auto struct_type = struct_child.GetDuckType(true);
      return LogicalType::MAP(StructType::GetChildType(struct_type, 0),
                              StructType::GetChildType(struct_type, 1));
    }
    case LogicalTypeId::UNION: {
      auto& union_info = downCast<ArrowStructInfo>(*type_info);
      child_list_t<LogicalType> new_children;
      for (idx_t i = 0; i < union_info.ChildCount(); i++) {
        auto& child = union_info.GetChild(i);
        auto& child_name = UnionType::GetMemberName(type, i);
        new_children.emplace_back(child_name, child.GetDuckType(true));
      }
      return LogicalType::UNION(std::move(new_children));
    }
    default: {
      return type;
    }
  }
}

std::unique_ptr<ArrowType> ArrowType::GetArrowLogicalType(
  const ArrowSchema& schema) {
  if (!schema.dictionary) {
    return GetTypeFromSchema(schema, schema.metadata);
  }
  std::string_view details;
  const bool describes_values =
    ArrowExtension::Read(schema.metadata, details) != nullptr;
  auto format = std::string(schema.format);
  auto indices = GetTypeFromFormat(schema, format);
  indices->SetDictionary(
    describes_values ? GetTypeFromSchema(*schema.dictionary, schema.metadata)
                     : GetArrowLogicalType(*schema.dictionary));
  return indices;
}

ArrowArrayPhysicalType ArrowType::GetPhysicalType() const {
  if (HasDictionary()) {
    return ArrowArrayPhysicalType::DICTIONARY_ENCODED;
  }
  if (RunEndEncoded()) {
    return ArrowArrayPhysicalType::RUN_END_ENCODED;
  }
  return ArrowArrayPhysicalType::DEFAULT;
}

std::unique_ptr<ArrowType> ArrowType::GetTypeFromSchema(
  const ArrowSchema& schema, const char* metadata) {
  std::string_view details;
  const auto* extension = ArrowExtension::Read(metadata, details);
  if (extension && extension->type == LogicalTypeId::GEOMETRY) {
    return GeoArrowType(extension->name, schema, details);
  }
  auto format = std::string(schema.format);
  auto type = GetTypeFromFormat(schema, format);
  if (extension) {
    type->SetExtension(*extension, format);
  }
  return type;
}

void ArrowType::SetExtension(const ArrowExtension& extension,
                             std::string_view format) {
  const auto held = [&] {
    switch (extension.type) {
      case LogicalTypeId::VARCHAR:
        return LogicalTypeId::VARCHAR;
      case LogicalTypeId::VARIANT:
        return LogicalTypeId::STRUCT;
      default:
        return LogicalTypeId::BLOB;
    }
  }();
  if (extension.format.empty() ? type.id() != held
                               : format != extension.format) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG(extension.name, " column must have a ",
              extension.format.empty()
                ? absl::AsciiStrToLower(magic_enum::enum_name(held))
                : extension.format,
              " storage type, got format '", format, "'"));
  }
  switch (extension.type) {
    case LogicalTypeId::VARCHAR:
      type = LogicalType::JSON();
      break;
    case LogicalTypeId::VARIANT:
      storage = ArrowVariant::StorageOf(GetDuckType(true));
      type = LogicalType::VARIANT();
      break;
    case LogicalTypeId::BOOLEAN:
      storage = ArrowStorage::BOOLEAN_BYTES;
      [[fallthrough]];
    default:
      type = extension.type;
  }
}

}  // namespace duckdb
