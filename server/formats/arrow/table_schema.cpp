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

#include <absl/strings/str_split.h>
#include <absl/strings/string_view.h>
#include <fast_float/fast_float.h>

#include "iresearch/runtime/config.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/debug/d_assert.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/formats/arrow/arrow.hpp"
#include "server/formats/arrow/schema_metadata.hpp"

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
  arrow_convert_data.emplace(std::make_pair(index, std::move(type)));
}

const arrow_column_map_t& ArrowTableSchema::GetColumns() const {
  return arrow_convert_data;
}
std::vector<LogicalType>& ArrowTableSchema::GetTypes() { return types; }

std::vector<std::string>& ArrowTableSchema::GetNames() { return column_names; }
void ArrowType::SetDictionary(std::unique_ptr<ArrowType> dictionary) {
  D_ASSERT(!this->dictionary_type);
  dictionary_type = std::move(dictionary);
}

bool ArrowType::HasDictionary() const { return dictionary_type != nullptr; }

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
  type = actual_type;
  run_end_encoded = true;
}

bool ArrowType::RunEndEncoded() const { return run_end_encoded; }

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

std::unique_ptr<ArrowType> ArrowType::GetTypeFromFormat(ClientContext& context,
                                                        ArrowSchema& schema,
                                                        std::string& format) {
  auto type = GetTypeFromFormat(format);

  if (type) {
    return type;
  }
  if (format == "+l") {
    return CreateListType(context, *schema.children[0],
                          ArrowVariableSizeType::NORMAL, false);
  } else if (format == "+L") {
    return CreateListType(context, *schema.children[0],
                          ArrowVariableSizeType::SUPER_SIZE, false);
  } else if (format == "+vl") {
    return CreateListType(context, *schema.children[0],
                          ArrowVariableSizeType::NORMAL, true);
  } else if (format == "+vL") {
    return CreateListType(context, *schema.children[0],
                          ArrowVariableSizeType::SUPER_SIZE, true);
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
    auto child_type = GetArrowLogicalType(context, *schema.children[0]);

    auto array_type = LogicalType::ARRAY(child_type->GetDuckType(), fixed_size);
    auto type_info =
      std::make_unique<ArrowArrayInfo>(std::move(child_type), fixed_size);
    return std::make_unique<ArrowType>(array_type, std::move(type_info));
  } else if (format == "+s") {
    child_list_t<LogicalType> child_types;
    std::vector<std::shared_ptr<ArrowType>> children;
    for (idx_t type_idx = 0; type_idx < static_cast<idx_t>(schema.n_children);
         type_idx++) {
      children.emplace_back(
        GetArrowLogicalType(context, *schema.children[type_idx]));
      child_types.emplace_back(
        absl::NullSafeStringView(schema.children[type_idx]->name),
        children.back()->GetDuckType());
    }
    auto type_info = std::make_unique<ArrowStructInfo>(std::move(children));
    auto struct_type = std::make_unique<ArrowType>(
      LogicalType::STRUCT(std::move(child_types)), std::move(type_info));
    return struct_type;
  } else if (format[0] == '+' && format[1] == 'u') {
    if (format[2] != 's') {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                      ERR_MSG("Unsupported Internal Arrow Type: \"",
                              std::string_view(&format[2], 1), "\" Union"));
    }
    if (format[3] != ':') {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG("Invalid Arrow sparse union format string: \"", format, "\""));
    }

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

      children.emplace_back(GetArrowLogicalType(context, *type));
      members.emplace_back(absl::NullSafeStringView(type->name),
                           children.back()->GetDuckType());
    }

    auto type_info = std::make_unique<ArrowStructInfo>(std::move(children));
    auto union_type = std::make_unique<ArrowType>(LogicalType::UNION(members),
                                                  std::move(type_info));
    return union_type;
  } else if (format == "+r") {
    child_list_t<LogicalType> members;
    std::vector<std::shared_ptr<ArrowType>> children;
    idx_t n_children = static_cast<idx_t>(schema.n_children);
    D_ASSERT(n_children == 2);
    D_ASSERT(absl::NullSafeStringView(schema.children[0]->name) == "run_ends");
    D_ASSERT(absl::NullSafeStringView(schema.children[1]->name) == "values");
    for (idx_t i = 0; i < n_children; i++) {
      auto type = schema.children[i];
      children.emplace_back(GetArrowLogicalType(context, *type));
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
    auto key_type =
      GetArrowLogicalType(context, *arrow_struct_type.children[0]);
    auto value_type =
      GetArrowLogicalType(context, *arrow_struct_type.children[1]);
    child_list_t<LogicalType> key_value;
    key_value.emplace_back(std::make_pair("key", key_type->GetDuckType()));
    key_value.emplace_back(std::make_pair("value", value_type->GetDuckType()));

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

std::unique_ptr<ArrowType> ArrowType::CreateListType(
  ClientContext& context, ArrowSchema& child, ArrowVariableSizeType size_type,
  bool view) {
  auto child_type = GetArrowLogicalType(context, child);

  std::unique_ptr<ArrowTypeInfo> type_info;
  auto type = LogicalType::LIST(child_type->GetDuckType());
  if (view) {
    type_info = ArrowListInfo::ListView(std::move(child_type), size_type);
  } else {
    type_info = ArrowListInfo::List(std::move(child_type), size_type);
  }
  return std::make_unique<ArrowType>(type, std::move(type_info));
}

LogicalType ArrowType::GetDuckType(bool use_dictionary) const {
  if (use_dictionary && dictionary_type) {
    return dictionary_type->GetDuckType();
  }
  if (!use_dictionary) {
    return type;
  }
  if (HasExtension()) {
    // A registered extension type's type info describes the extension's STORAGE
    // tree, which need not mirror the logical type's children -- reconstructing
    // through it would produce a hybrid type. The logical type is authoritative
    // here; any dictionaries inside the storage are handled by the storage-side
    // conversion, not by the output type.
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
        new_children.emplace_back(
          std::make_pair(child_name, child.GetDuckType(true)));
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
        new_children.emplace_back(
          std::make_pair(child_name, child.GetDuckType(true)));
      }
      return LogicalType::UNION(std::move(new_children));
    }
    default: {
      return type;
    }
  }
}

std::unique_ptr<ArrowType> ArrowType::GetArrowLogicalType(
  ClientContext& context, ArrowSchema& schema) {
  auto arrow_type = ArrowType::GetTypeFromSchema(context, schema);
  if (schema.dictionary) {
    auto dictionary = GetArrowLogicalType(context, *schema.dictionary);
    arrow_type->SetDictionary(std::move(dictionary));
  }
  return arrow_type;
}

bool ArrowType::HasExtension() const { return extension_data.get() != nullptr; }

ArrowArrayPhysicalType ArrowType::GetPhysicalType() const {
  if (HasDictionary()) {
    return ArrowArrayPhysicalType::DICTIONARY_ENCODED;
  }
  if (RunEndEncoded()) {
    return ArrowArrayPhysicalType::RUN_END_ENCODED;
  }
  return ArrowArrayPhysicalType::DEFAULT;
}

std::unique_ptr<ArrowType> ArrowType::GetTypeFromSchema(ClientContext& context,
                                                        ArrowSchema& schema) {
  auto format = std::string(schema.format);
  // Let's first figure out if this type is an extension type
  ArrowSchemaMetadata schema_metadata(schema.metadata);
  auto arrow_type = GetTypeFromFormat(context, schema, format);
  if (schema_metadata.HasExtension()) {
    auto extension_info = schema_metadata.GetExtensionInfo(std::string(format));
    if (HasArrowExtension(extension_info)) {
      auto extension = GetArrowExtension(extension_info);
      arrow_type = extension.GetType(context, schema, schema_metadata);
      if (!arrow_type->extension_data) {
        // GetType may have attached per-column extension data (e.g. to record
        // the incoming schema's field order); fall back to the registered
        // instance otherwise
        arrow_type->extension_data = extension.GetTypeExtension();
      }
    }
  }

  return arrow_type;
}

LogicalType ArrowTypeExtensionData::GetInternalType() const {
  return internal_type;
}

irs::containers::FlatHashMap<idx_t,
                             const std::shared_ptr<ArrowTypeExtensionData>>
ArrowTypeExtensionData::GetExtensionTypes(
  ClientContext& context, std::span<const LogicalType> duckdb_types) {
  irs::containers::FlatHashMap<idx_t,
                               const std::shared_ptr<ArrowTypeExtensionData>>
    extension_types;
  for (idx_t i = 0; i < duckdb_types.size(); i++) {
    if (HasArrowExtension(duckdb_types[i])) {
      extension_types.insert(
        {i, GetArrowExtension(duckdb_types[i]).GetTypeExtension()});
    }
  }
  return extension_types;
}

LogicalType ArrowTypeExtensionData::GetDuckDBType() const {
  return duckdb_type;
}

}  // namespace duckdb
