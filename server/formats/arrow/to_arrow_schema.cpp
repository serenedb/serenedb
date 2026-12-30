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

#include "server/formats/arrow/to_arrow_schema.hpp"

#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include <cstdlib>
#include <ranges>
#include <string>
#include <string_view>

#include "iresearch/types/interval.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/icu/datetime/timezone.hpp"
#include "server/formats/arrow/extension.hpp"
#include "server/formats/arrow/schema_util.hpp"
#include "server/formats/arrow/variant.hpp"

namespace duckdb {
namespace {

std::string DecimalFormat(const LogicalType& type, ArrowFormatVersion version) {
  const auto bits = [&] {
    // Before version 1.4 all decimals were int128
    if (version <= ArrowFormatVersion::V1_4) {
      return 128;
    }
    switch (type.InternalType()) {
      case PhysicalType::INT16:
      case PhysicalType::INT32:
        return 32;
      case PhysicalType::INT64:
        return 64;
      case PhysicalType::INT128:
        return 128;
      default:
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INTERNAL_ERROR),
          ERR_MSG(
            "Unsupported internal type for a DECIMAL converted to Arrow"));
    }
  }();
  return absl::StrCat("d:", DecimalType::GetWidth(type), ",",
                      DecimalType::GetScale(type), ",", bits);
}

std::string ArrowTimeZone(const std::string& name) {
  const auto offset = datetime::TimeZone::FixedOffset(name);
  if (!offset) {
    return name;
  }
  const auto minutes = std::abs(*offset) / Interval::SECS_PER_MINUTE;
  return absl::StrCat(
    *offset < 0 ? "-" : "+",
    absl::Dec(minutes / Interval::MINS_PER_HOUR, absl::kZeroPad2), ":",
    absl::Dec(minutes % Interval::MINS_PER_HOUR, absl::kZeroPad2));
}

const char* EnumFormat(const LogicalType& type) {
  switch (EnumType::GetPhysicalType(type)) {
    case PhysicalType::UINT8:
      return "C";
    case PhysicalType::UINT16:
      return "S";
    case PhysicalType::UINT32:
      return "I";
    default:
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("Unsupported Enum Internal Type"));
  }
}

//! The format of the values that the appender makes of this type
std::string FormatOf(const LogicalType& type, const ArrowExtension* extension,
                     const ClientProperties& options) {
  if (extension && !extension->format.empty()) {
    return std::string{extension->format};
  }
  const bool large = options.arrow_offset_size == ArrowOffsetSize::LARGE;
  // Views are only introduced in arrow format v1.4
  const bool has_views =
    options.arrow_output_version >= ArrowFormatVersion::V1_4;
  switch (type.id()) {
    case LogicalTypeId::BOOLEAN:
      return "b";
    case LogicalTypeId::TINYINT:
      return "c";
    case LogicalTypeId::SMALLINT:
      return "s";
    case LogicalTypeId::INTEGER:
      return "i";
    case LogicalTypeId::BIGINT:
      return "l";
    case LogicalTypeId::UTINYINT:
      return "C";
    case LogicalTypeId::USMALLINT:
      return "S";
    case LogicalTypeId::UINTEGER:
      return "I";
    case LogicalTypeId::UBIGINT:
      return "L";
    case LogicalTypeId::FLOAT:
      return "f";
    case LogicalTypeId::DOUBLE:
      return "g";
    case LogicalTypeId::HUGEINT:
    case LogicalTypeId::UHUGEINT:
      return "d:38,0";
    case LogicalTypeId::DECIMAL:
      return DecimalFormat(type, options.arrow_output_version);
    case LogicalTypeId::UUID:
    case LogicalTypeId::VARCHAR:
      return large ? "U" : "u";
    case LogicalTypeId::BLOB:
    case LogicalTypeId::BIT:
    case LogicalTypeId::BIGNUM:
    case LogicalTypeId::GEOMETRY:
    case LogicalTypeId::GEOGRAPHY:
      return has_views ? "vz" : large ? "Z" : "z";
    case LogicalTypeId::DATE:
      return "tdD";
    case LogicalTypeId::TIME:
    case LogicalTypeId::TIME_TZ:
      return "ttu";
    case LogicalTypeId::TIME_NS:
      return "ttn";
    case LogicalTypeId::TIMESTAMP_SEC:
      return "tss:";
    case LogicalTypeId::TIMESTAMP_MS:
      return "tsm:";
    case LogicalTypeId::TIMESTAMP:
      return "tsu:";
    case LogicalTypeId::TIMESTAMP_NS:
      return "tsn:";
    case LogicalTypeId::TIMESTAMP_TZ:
      return absl::StrCat("tsu:", ArrowTimeZone(options.time_zone));
    case LogicalTypeId::TIMESTAMP_TZ_NS:
      return absl::StrCat("tsn:", ArrowTimeZone(options.time_zone));
    case LogicalTypeId::INTERVAL:
      return "tin";
    case LogicalTypeId::SQLNULL:
      return "n";
    case LogicalTypeId::ENUM:
      return EnumFormat(type);
    case LogicalTypeId::LIST:
      if (options.arrow_use_list_view && has_views) {
        return large ? "+vL" : "+vl";
      }
      return large ? "+L" : "+l";
    case LogicalTypeId::ARRAY:
      return absl::StrCat("+w:", ArrayType::GetSize(type));
    case LogicalTypeId::MAP:
      return "+m";
    case LogicalTypeId::STRUCT:
    case LogicalTypeId::TUPLE:
    case LogicalTypeId::VARIANT:
      return "+s";
    case LogicalTypeId::UNION:
      return absl::StrCat(
        "+us:",
        absl::StrJoin(
          std::views::iota(idx_t{0}, UnionType::GetMemberCount(type)), ","));
    default:
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                      ERR_MSG("Unsupported Arrow type ", type.ToString()));
  }
}

child_list_t<LogicalType> ChildrenOf(const LogicalType& type) {
  switch (type.id()) {
    case LogicalTypeId::LIST:
      return {{"l", ListType::GetChildType(type)}};
    case LogicalTypeId::ARRAY:
      return {{"", ArrayType::GetChildType(type)}};
    case LogicalTypeId::MAP:
      return {{"entries", ListType::GetChildType(type)}};
    case LogicalTypeId::STRUCT:
    case LogicalTypeId::TUPLE:
      return TupleType::NamedChildren(type);
    case LogicalTypeId::UNION:
      return UnionType::CopyMemberTypes(type);
    case LogicalTypeId::VARIANT:
      return ArrowVariant::StorageFields();
    default:
      return {};
  }
}

void SetField(ArrowSchema& out, const Identifier& name, const LogicalType& type,
              const ClientProperties& options) {
  const auto* extension = ArrowExtension::Of(type, options);
  const auto children = ChildrenOf(type);
  ArrowSchemaInitOwned(out, FormatOf(type, extension, options),
                       name.GetIdentifierName(), children.size(),
                       ARROW_FLAG_NULLABLE,
                       extension ? extension->Metadata(type) : std::string{});
  for (size_t i = 0; i < children.size(); ++i) {
    SetField(*out.children[i], children[i].first, children[i].second, options);
  }
  switch (type.id()) {
    case LogicalTypeId::MAP:
      // Neither the entries nor their keys can be NULL
      out.children[0]->flags = 0;
      out.children[0]->children[0]->flags = 0;
      break;
    case LogicalTypeId::VARIANT:
      // The spec requires `metadata`, but `value` can be absent
      out.children[0]->flags = 0;
      break;
    case LogicalTypeId::ENUM:
      // The values are always written with offsets of 32 bits, see
      // ArrowEnumData
      ArrowSchemaInitOwned(ArrowSchemaAddDictionary(out), "u", {}, 0,
                           ARROW_FLAG_NULLABLE);
      break;
    default:
      break;
  }
}

}  // namespace

ArrowSchemaWrapper ToArrowSchema(std::span<const LogicalType> types,
                                 std::span<const Identifier> names,
                                 const ClientProperties& options) {
  D_ASSERT(types.size() == names.size());
  ArrowSchemaWrapper schema;
  ArrowSchemaInitOwned(*schema.get(), "+s", {}, types.size());
  for (size_t i = 0; i < types.size(); ++i) {
    SetField(*schema->children[i], names[i], types[i], options);
  }
  return schema;
}

}  // namespace duckdb
