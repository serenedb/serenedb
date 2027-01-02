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

#include <absl/strings/ascii.h>
#include <absl/strings/string_view.h>

#include <magic_enum/magic_enum.hpp>

#include "iresearch/runtime/config.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/debug/d_assert.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/formats/arrow/arrow.hpp"
#include "server/formats/arrow/extension.hpp"
#include "server/formats/arrow/format.hpp"
#include "server/formats/arrow/geoarrow.hpp"
#include "server/formats/arrow/variant.hpp"

namespace duckdb {
namespace {

ArrowDateTimeType UnitOf(char unit) {
  switch (unit) {
    case 's':
      return ArrowDateTimeType::SECONDS;
    case 'm':
      return ArrowDateTimeType::MILLISECONDS;
    case 'u':
      return ArrowDateTimeType::MICROSECONDS;
    default:
      return ArrowDateTimeType::NANOSECONDS;
  }
}

std::unique_ptr<ArrowType> Timed(LogicalType type, ArrowDateTimeType unit) {
  return std::make_unique<ArrowType>(std::move(type),
                                     std::make_unique<ArrowDateTimeInfo>(unit));
}

std::unique_ptr<ArrowType> Bytes(LogicalType type, ArrowVariableSizeType size) {
  return std::make_unique<ArrowType>(std::move(type),
                                     std::make_unique<ArrowStringInfo>(size));
}

LogicalType PlainTimestamp(char unit) {
  switch (unit) {
    case 's':
      return LogicalTypeId::TIMESTAMP_SEC;
    case 'm':
      return LogicalTypeId::TIMESTAMP_MS;
    case 'u':
      return LogicalTypeId::TIMESTAMP;
    default:
      return LogicalTypeId::TIMESTAMP_NS;
  }
}

std::unique_ptr<ArrowType> DecimalOf(const ArrowFormat& format,
                                     std::string_view text) {
  if (format.size == 0 || format.size > 38 || format.scale > format.size ||
      format.bits > 128) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG("Unsupported Internal Arrow Type for Decimal ", text));
  }
  const auto width = format.bits == 32   ? DecimalBitWidth::DECIMAL_32
                     : format.bits == 64 ? DecimalBitWidth::DECIMAL_64
                                         : DecimalBitWidth::DECIMAL_128;
  return std::make_unique<ArrowType>(
    LogicalType::DECIMAL(format.size, format.scale),
    std::make_unique<ArrowDecimalInfo>(width));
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

std::unique_ptr<ArrowType> ArrowType::GetTypeFromFormat(
  const ArrowSchema& schema, std::string_view text) {
  using enum ArrowFormatKind;
  const auto format = ArrowFormat::Parse(text);
  if (!format) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG("The Arrow format string \"", text, "\" is not supported"));
  }
  const auto plain = [](LogicalType type) {
    return std::make_unique<ArrowType>(std::move(type));
  };
  child_list_t<LogicalType> child_types;
  const auto read_children = [&](const ArrowSchema& parent) {
    std::vector<std::shared_ptr<ArrowType>> children;
    children.reserve(parent.n_children);
    child_types.reserve(parent.n_children);
    for (int64_t i = 0; i < parent.n_children; ++i) {
      children.emplace_back(GetArrowLogicalType(*parent.children[i]));
      child_types.emplace_back(
        absl::NullSafeStringView(parent.children[i]->name),
        children.back()->GetDuckType());
    }
    return children;
  };
  const auto children_info = [&](const ArrowSchema& parent) {
    return std::make_unique<ArrowStructInfo>(read_children(parent));
  };
  switch (format->kind) {
    case Null:
      return plain(LogicalType::SQLNULL);
    case Bool:
      return plain(LogicalType::BOOLEAN);
    case Int8:
      return plain(LogicalType::TINYINT);
    case UInt8:
      return plain(LogicalType::UTINYINT);
    case Int16:
      return plain(LogicalType::SMALLINT);
    case UInt16:
      return plain(LogicalType::USMALLINT);
    case Int32:
      return plain(LogicalType::INTEGER);
    case UInt32:
      return plain(LogicalType::UINTEGER);
    case Int64:
      return plain(LogicalType::BIGINT);
    case UInt64:
      return plain(LogicalType::UBIGINT);
    case Float:
      return plain(LogicalType::FLOAT);
    case Double:
      return plain(LogicalType::DOUBLE);
    case Utf8:
      return Bytes(LogicalType::VARCHAR, ArrowVariableSizeType::NORMAL);
    case LargeUtf8:
      return Bytes(LogicalType::VARCHAR, ArrowVariableSizeType::SUPER_SIZE);
    case Utf8View:
      return Bytes(LogicalType::VARCHAR, ArrowVariableSizeType::VIEW);
    case Binary:
      return Bytes(LogicalType::BLOB, ArrowVariableSizeType::NORMAL);
    case LargeBinary:
      return Bytes(LogicalType::BLOB, ArrowVariableSizeType::SUPER_SIZE);
    case BinaryView:
      return Bytes(LogicalType::BLOB, ArrowVariableSizeType::VIEW);
    case FixedBinary:
      return std::make_unique<ArrowType>(
        LogicalType::BLOB,
        std::make_unique<ArrowStringInfo>(static_cast<idx_t>(format->size)));
    case Decimal:
      return DecimalOf(*format, text);
    case Date:
      return Timed(LogicalType::DATE, format->unit == 'D'
                                        ? ArrowDateTimeType::DAYS
                                        : ArrowDateTimeType::MILLISECONDS);
    case Time:
      return Timed(
        format->unit == 'n' ? LogicalType::TIME_NS : LogicalType::TIME,
        UnitOf(format->unit));
    case Timestamp:
      if (format->zone.empty()) {
        return plain(PlainTimestamp(format->unit));
      }
      return Timed(format->unit == 'n' ? LogicalType::TIMESTAMP_TZ_NS
                                       : LogicalType::TIMESTAMP_TZ,
                   UnitOf(format->unit));
    case Duration:
      return Timed(LogicalType::INTERVAL, UnitOf(format->unit));
    case Interval:
      return Timed(LogicalType::INTERVAL,
                   format->unit == 'D'   ? ArrowDateTimeType::DAYS
                   : format->unit == 'M' ? ArrowDateTimeType::MONTHS
                                         : ArrowDateTimeType::MONTH_DAY_NANO);
    case List:
    case LargeList:
    case ListView:
    case LargeListView:
      return CreateListType(GetArrowLogicalType(*schema.children[0]),
                            format->kind);
    case FixedList: {
      const idx_t size = format->size;
      auto child_type = GetArrowLogicalType(*schema.children[0]);
      auto array_type = LogicalType::ARRAY(child_type->GetDuckType(), size);
      return std::make_unique<ArrowType>(
        std::move(array_type),
        std::make_unique<ArrowArrayInfo>(std::move(child_type), size));
    }
    case Struct: {
      auto info = children_info(schema);
      return std::make_unique<ArrowType>(
        LogicalType::STRUCT(std::move(child_types)), std::move(info));
    }
    case SparseUnion:
    case DenseUnion: {
      if (schema.n_children == 0) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                        ERR_MSG("Attempted to convert a UNION with no fields, "
                                "which is not supported"));
      }
      auto info = CreateUnionInfo(*format, read_children(schema));
      return std::make_unique<ArrowType>(
        LogicalType::UNION(std::move(child_types)), std::move(info));
    }
    case RunEnd: {
      D_ASSERT(schema.n_children == 2);
      auto info = children_info(schema);
      auto result = std::make_unique<ArrowType>(
        LogicalType::STRUCT(std::move(child_types)), std::move(info));
      result->SetRunEndEncoded();
      return result;
    }
    case Map: {
      const auto& entries = *schema.children[0];
      D_ASSERT(entries.n_children == 2);
      auto info = children_info(entries);
      child_types[0].first = "key";
      child_types[1].first = "value";
      auto map_type =
        LogicalType::MAP(child_types[0].second, child_types[1].second);
      return std::make_unique<ArrowType>(
        std::move(map_type),
        ArrowListInfo::List(
          std::make_unique<ArrowType>(
            LogicalType::STRUCT(std::move(child_types)), std::move(info)),
          ArrowVariableSizeType::NORMAL));
    }
    case Half:
      break;
  }
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                  ERR_MSG("Unsupported Internal Arrow Type ", text));
}

std::unique_ptr<ArrowUnionInfo> ArrowType::CreateUnionInfo(
  const ArrowFormat& format, std::vector<std::shared_ptr<ArrowType>> children) {
  const auto& ids = format.type_ids;
  if (ids.size() != children.size()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("An Arrow union has ", children.size(),
                            " members and ", ids.size(), " type ids"));
  }
  ArrowUnionInfo::MemberIds members;
  members.fill(ArrowUnionInfo::NO_MEMBER);
  for (size_t member = 0; member != ids.size(); ++member) {
    auto& known = members[static_cast<size_t>(ids[member])];
    if (known != ArrowUnionInfo::NO_MEMBER) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG("An Arrow union has two members with the type id ",
                static_cast<int>(ids[member])));
    }
    known = static_cast<uint8_t>(member);
  }
  return std::make_unique<ArrowUnionInfo>(
    std::move(children), members, format.kind == ArrowFormatKind::DenseUnion);
}

std::unique_ptr<ArrowType> ArrowType::CreateListType(
  std::shared_ptr<ArrowType> child, ArrowFormatKind kind) {
  using enum ArrowFormatKind;
  SDB_ASSERT(IsList(kind));
  auto type = LogicalType::LIST(child->GetDuckType());
  const auto size = kind == LargeList || kind == LargeListView
                      ? ArrowVariableSizeType::SUPER_SIZE
                      : ArrowVariableSizeType::NORMAL;
  return std::make_unique<ArrowType>(
    std::move(type), kind == ListView || kind == LargeListView
                       ? ArrowListInfo::ListView(std::move(child), size)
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
  auto indices = GetTypeFromFormat(schema, schema.format);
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
  const std::string_view format = schema.format;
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
