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

#include "server/formats/parquet/statistics.hpp"

#include <absl/algorithm/container.h>

#include <array>
#include <bit>
#include <cmath>
#include <limits>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <utility>
#include <vector>

#include "common/xxhash.h"
#include "iresearch/types/blob.hpp"
#include "iresearch/types/date.hpp"
#include "iresearch/types/datetime.hpp"
#include "iresearch/types/expression_type.hpp"
#include "iresearch/types/geometry.hpp"
#include "iresearch/types/hugeint.hpp"
#include "iresearch/types/hugeint_t.hpp"
#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/statistics/geometry.hpp"
#include "iresearch/types/statistics/list.hpp"
#include "iresearch/types/statistics/numeric.hpp"
#include "iresearch/types/statistics/string.hpp"
#include "iresearch/types/statistics/struct.hpp"
#include "iresearch/types/statistics/variant.hpp"
#include "iresearch/types/string_type.hpp"
#include "iresearch/types/time.hpp"
#include "iresearch/types/timestamp.hpp"
#include "iresearch/types/uuid.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/error/exception.hpp"
#include "iresearch/utils/geo/shredding.hpp"
#include "iresearch/utils/geo/sphere.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/utils/math/numeric_cast.hpp"
#include "iresearch/utils/memory/allocator.hpp"
#include "iresearch/utils/memory/optional_ptr.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "parquet_types.h"
#include "server/formats/parquet/column_reader.hpp"
#include "server/formats/parquet/column_schema.hpp"
#include "server/formats/parquet/crypto.hpp"
#include "server/formats/parquet/decimal_utils.hpp"
#include "server/formats/parquet/float16.hpp"
#include "server/formats/parquet/interval.hpp"
#include "server/formats/parquet/reader.hpp"
#include "server/formats/parquet/reader/string.hpp"
#include "server/formats/parquet/reader/uuid.hpp"
#include "server/formats/parquet/reader/variant.hpp"
#include "server/formats/parquet/thrift/tools.hpp"
#include "server/formats/parquet/timestamp.hpp"
#include "server/planner/expression/comparison.hpp"
#include "server/planner/expression/conjunction.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/expression/iterator.hpp"
#include "server/planner/expression/operator.hpp"
#include "server/planner/expression/reference.hpp"
#include "server/planner/filter/expression_filter.hpp"
#include "server/planner/filter/table_filter.hpp"

namespace duckdb {

using duckdb_parquet::ConvertedType;
using duckdb_parquet::Type;

static bool KnowsDeprecatedOrder(
  const LogicalType& type, const ParquetColumnSchema& schema_ele,
  const duckdb_parquet::Statistics& parquet_stats) {
  if (parquet_stats.__isset.min && parquet_stats.__isset.max &&
      parquet_stats.min == parquet_stats.max) {
    return true;
  }
  switch (schema_ele.parquet_type) {
    case Type::BOOLEAN:
    case Type::INT32:
    case Type::INT64:
    case Type::FLOAT:
    case Type::DOUBLE:
      return !type.IsUnsigned();
    default:
      return false;
  }
}

static std::optional<std::string_view> FindMin(
  const LogicalType& type, const ParquetColumnSchema& schema_ele,
  const duckdb_parquet::Statistics& parquet_stats) {
  if (parquet_stats.__isset.min_value) {
    return parquet_stats.min_value;
  }
  if (parquet_stats.__isset.min &&
      KnowsDeprecatedOrder(type, schema_ele, parquet_stats)) {
    return parquet_stats.min;
  }
  return std::nullopt;
}

static std::optional<std::string_view> FindMax(
  const LogicalType& type, const ParquetColumnSchema& schema_ele,
  const duckdb_parquet::Statistics& parquet_stats) {
  if (parquet_stats.__isset.max_value) {
    return parquet_stats.max_value;
  }
  if (parquet_stats.__isset.max &&
      KnowsDeprecatedOrder(type, schema_ele, parquet_stats)) {
    return parquet_stats.max;
  }
  return std::nullopt;
}

static Value ValueOf(const LogicalType& type,
                     const ParquetColumnSchema& schema_ele,
                     std::optional<std::string_view> stats) {
  return stats ? ParquetStatisticsUtils::ConvertValue(type, schema_ele, *stats)
               : Value(type);
}

std::unique_ptr<BaseStatistics> ParquetStatisticsUtils::CreateNumericStats(
  const LogicalType& type, const ParquetColumnSchema& schema_ele,
  const duckdb_parquet::Statistics& parquet_stats) {
  auto stats = NumericStats::CreateUnknown(type);
  NumericStats::SetMin(
    stats, ValueOf(type, schema_ele, FindMin(type, schema_ele, parquet_stats)));
  NumericStats::SetMax(
    stats, ValueOf(type, schema_ele, FindMax(type, schema_ele, parquet_stats)));
  return stats.ToUnique();
}

static std::unique_ptr<BaseStatistics> CreateFloatingPointStats(
  const LogicalType& type, const ParquetColumnSchema& schema_ele,
  const duckdb_parquet::Statistics& parquet_stats) {
  auto stats = NumericStats::CreateUnknown(type);

  // floating point values can always have NaN values - hence we cannot use the
  // max value from the file
  NumericStats::SetMin(
    stats, ValueOf(type, schema_ele, FindMin(type, schema_ele, parquet_stats)));
  NumericStats::SetMax(stats, Value("nan").DefaultCastAs(type));
  return stats.ToUnique();
}

bool ParquetStatisticsUtils::CanHaveNaN(
  const duckdb_parquet::Statistics& parquet_stats, bool can_have_nan) {
  if (parquet_stats.__isset.nan_count) {
    return parquet_stats.nan_count != 0;
  }
  return can_have_nan;
}

Value ParquetStatisticsUtils::ConvertValue(
  const LogicalType& type, const ParquetColumnSchema& schema_ele,
  std::string_view stats) {
  std::string error;
  auto stats_val = ConvertValueInternal(type, schema_ele, stats);
  auto result = stats_val.DefaultTryCastAs(type, &error);
  if (!result) {
    return Value(type);
  }
  return std::move(*result);
}
Value ParquetStatisticsUtils::ConvertValueInternal(
  const LogicalType& type, const ParquetColumnSchema& schema_ele,
  std::string_view stats) {
  auto stats_data = const_data_ptr_cast(stats.data());
  switch (type.id()) {
    case LogicalTypeId::BOOLEAN: {
      if (stats.size() != sizeof(bool)) {
        throw InvalidInputException("Incorrect stats size for type BOOLEAN");
      }
      return Value::BOOLEAN(Load<bool>(stats_data));
    }
    case LogicalTypeId::UTINYINT:
    case LogicalTypeId::USMALLINT:
    case LogicalTypeId::UINTEGER:
      if (stats.size() != sizeof(uint32_t)) {
        throw InvalidInputException("Incorrect stats size for type UINTEGER");
      }
      return Value::UINTEGER(Load<uint32_t>(stats_data));
    case LogicalTypeId::UBIGINT:
      if (stats.size() != sizeof(uint64_t)) {
        throw InvalidInputException("Incorrect stats size for type UBIGINT");
      }
      return Value::UBIGINT(Load<uint64_t>(stats_data));
    case LogicalTypeId::TINYINT:
    case LogicalTypeId::SMALLINT:
    case LogicalTypeId::INTEGER:
      if (stats.size() != sizeof(int32_t)) {
        throw InvalidInputException("Incorrect stats size for type INTEGER");
      }
      return Value::INTEGER(Load<int32_t>(stats_data));
    case LogicalTypeId::BIGINT:
      if (stats.size() != sizeof(int64_t)) {
        throw InvalidInputException("Incorrect stats size for type BIGINT");
      }
      return Value::BIGINT(Load<int64_t>(stats_data));
    case LogicalTypeId::FLOAT: {
      float val;
      if (schema_ele.type_info == ParquetExtraTypeInfo::FLOAT16) {
        if (stats.size() != sizeof(uint16_t)) {
          throw InvalidInputException("Incorrect stats size for type FLOAT16");
        }
        val = Float16ToFloat32(Load<uint16_t>(stats_data));
      } else {
        if (stats.size() != sizeof(float)) {
          throw InvalidInputException("Incorrect stats size for type FLOAT");
        }
        val = Load<float>(stats_data);
      }
      if (!std::isfinite(val)) {
        return Value();
      }
      return Value::FLOAT(val);
    }
    case LogicalTypeId::DOUBLE: {
      if (schema_ele.type_info == ParquetExtraTypeInfo::DECIMAL_BYTE_ARRAY) {
        // decimals cast to double
        return Value::DOUBLE(ParquetDecimalUtils::ReadDecimalValue<double>(
          stats_data, stats.size(), schema_ele));
      }
      if (stats.size() != sizeof(double)) {
        throw InvalidInputException("Incorrect stats size for type DOUBLE");
      }
      auto val = Load<double>(stats_data);
      if (!std::isfinite(val)) {
        return Value();
      }
      return Value::DOUBLE(val);
    }
    case LogicalTypeId::DECIMAL: {
      auto width = DecimalType::GetWidth(type);
      auto scale = DecimalType::GetScale(type);
      switch (schema_ele.type_info) {
        case ParquetExtraTypeInfo::DECIMAL_INT32:
          if (stats.size() != sizeof(int32_t)) {
            throw InvalidInputException("Incorrect stats size for type %s",
                                        type.ToString());
          }
          return Value::DECIMAL(Load<int32_t>(stats_data), width, scale);
        case ParquetExtraTypeInfo::DECIMAL_INT64:
          if (stats.size() != sizeof(int64_t)) {
            throw InvalidInputException("Incorrect stats size for type %s",
                                        type.ToString());
          }
          return Value::DECIMAL(Load<int64_t>(stats_data), width, scale);
        case ParquetExtraTypeInfo::DECIMAL_BYTE_ARRAY:
          switch (type.InternalType()) {
            case PhysicalType::INT16:
              return Value::DECIMAL(
                ParquetDecimalUtils::ReadDecimalValue<int16_t>(
                  stats_data, stats.size(), schema_ele),
                width, scale);
            case PhysicalType::INT32:
              return Value::DECIMAL(
                ParquetDecimalUtils::ReadDecimalValue<int32_t>(
                  stats_data, stats.size(), schema_ele),
                width, scale);
            case PhysicalType::INT64:
              return Value::DECIMAL(
                ParquetDecimalUtils::ReadDecimalValue<int64_t>(
                  stats_data, stats.size(), schema_ele),
                width, scale);
            case PhysicalType::INT128:
              return Value::DECIMAL(
                ParquetDecimalUtils::ReadDecimalValue<hugeint_t>(
                  stats_data, stats.size(), schema_ele),
                width, scale);
            default:
              throw InvalidInputException(
                "Unsupported internal type for decimal");
          }
        default:
          throw NotImplementedException(
            "Unrecognized Parquet type for Decimal");
      }
    }
    case LogicalTypeId::BLOB:
      return Value::BLOB_RAW(stats);
    case LogicalTypeId::VARCHAR:
      if (!Value::StringIsValid(stats)) {
        return Value(Blob::ToString(string_t(stats)));
      }
      return Value(stats);
    case LogicalTypeId::DATE:
      if (stats.size() != sizeof(int32_t)) {
        throw InvalidInputException("Incorrect stats size for type DATE");
      }
      return Value::DATE(date_t(Load<int32_t>(stats_data)));
    case LogicalTypeId::TIME: {
      int64_t val;
      if (stats.size() == sizeof(int32_t)) {
        val = Load<int32_t>(stats_data);
      } else if (stats.size() == sizeof(int64_t)) {
        val = Load<int64_t>(stats_data);
      } else {
        throw InvalidInputException("Incorrect stats size for type TIME");
      }
      switch (schema_ele.type_info) {
        case ParquetExtraTypeInfo::UNIT_MS:
          return Value::TIME(Time::FromTimeMs(ParquetDayTime(
            val, Interval::MSECS_PER_SEC * Interval::SECS_PER_DAY)));
        case ParquetExtraTypeInfo::UNIT_MICROS:
        default:
          return Value::TIME(ParquetIntToTime(val));
      }
    }
    case LogicalTypeId::TIME_NS: {
      if (stats.size() != sizeof(int64_t)) {
        throw InvalidInputException("Incorrect stats size for type TIME_NS");
      }
      if (schema_ele.type_info != ParquetExtraTypeInfo::UNIT_NS) {
        throw InternalException("TIME_NS requires nanosecond type info");
      }
      return Value::TIME_NS(ParquetIntToTimeNs(Load<int64_t>(stats_data)));
    }
    case LogicalTypeId::TIME_TZ: {
      int64_t val;
      if (stats.size() == sizeof(int32_t)) {
        val = Load<int32_t>(stats_data);
      } else if (stats.size() == sizeof(int64_t)) {
        val = Load<int64_t>(stats_data);
      } else {
        throw InvalidInputException("Incorrect stats size for type TIMETZ");
      }
      switch (schema_ele.type_info) {
        case ParquetExtraTypeInfo::UNIT_MS:
          return Value::TIMETZ(ParquetIntToTimeMsTZ(NumericCast<int32_t>(val)));
        case ParquetExtraTypeInfo::UNIT_NS:
          return Value::TIMETZ(ParquetIntToTimeNsTZ(val));
        case ParquetExtraTypeInfo::UNIT_MICROS:
        default:
          return Value::TIMETZ(ParquetIntToTimeTZ(val));
      }
    }
    case LogicalTypeId::TIMESTAMP:
    case LogicalTypeId::TIMESTAMP_TZ: {
      timestamp_t timestamp_value;
      if (schema_ele.type_info == ParquetExtraTypeInfo::IMPALA_TIMESTAMP) {
        if (stats.size() != sizeof(Int96)) {
          throw InvalidInputException(
            "Incorrect stats size for type TIMESTAMP");
        }
        timestamp_value = ImpalaTimestampToTimestamp(Load<Int96>(stats_data));
      } else {
        if (stats.size() != sizeof(int64_t)) {
          throw InvalidInputException(
            "Incorrect stats size for type TIMESTAMP");
        }
        auto val = Load<int64_t>(stats_data);
        switch (schema_ele.type_info) {
          case ParquetExtraTypeInfo::UNIT_MS:
            timestamp_value = ParquetTimestampMsToTimestamp(val);
            break;
          case ParquetExtraTypeInfo::UNIT_MICROS:
          default:
            timestamp_value = timestamp_t(val);
            break;
        }
      }
      if (type.id() == LogicalTypeId::TIMESTAMP_TZ) {
        return Value::TIMESTAMPTZ(timestamp_tz_t(timestamp_value));
      }
      return Value::TIMESTAMP(timestamp_value);
    }
    case LogicalTypeId::TIMESTAMP_TZ_NS:
    case LogicalTypeId::TIMESTAMP_NS: {
      if (stats.size() != sizeof(int64_t)) {
        throw InvalidInputException(
          "Incorrect stats size for type TIMESTAMP_NS");
      }
      if (schema_ele.type_info != ParquetExtraTypeInfo::UNIT_NS) {
        throw InternalException("TIMESTAMP_NS requires nanosecond type info");
      }
      const timestamp_ns_t timestamp_value(Load<int64_t>(stats_data));
      if (type.id() == LogicalTypeId::TIMESTAMP_TZ_NS) {
        return Value::TIMESTAMPTZNS(timestamp_tz_ns_t(timestamp_value));
      }
      return Value::TIMESTAMPNS(timestamp_value);
    }
    case LogicalTypeId::UUID: {
      if (stats.size() != 16) {
        throw InvalidInputException("Incorrect stats size for type UUID");
      }
      auto uuid_val =
        UUIDValueConversion::ReadParquetUUID(const_data_ptr_cast(stats.data()));
      return Value::UUID(uuid_val);
    }
    case LogicalTypeId::SQLNULL:
    case LogicalTypeId::INTERVAL:
      return Value();
    default:
      throw InternalException("Unsupported type for stats %s", type.ToString());
  }
}

bool IsVariantNull(std::string_view str) {
  return str.size() == 1 && str[0] == '\0';
}

// The conversion is best-effort and non-fatal: when the statistics of a
// particular (sub)node cannot be converted, that node is left as UNKNOWN stats
// (which makes it "not fully shredded", so consumers fall back to a full scan
// for that field) instead of discarding the statistics of the entire variant.
static void ConvertUnshreddedStats(BaseStatistics& result,
                                   optional_ptr<BaseStatistics> input_p) {
  D_ASSERT(result.GetType().id() == LogicalTypeId::UINTEGER);

  if (!input_p) {
    //! No overlay statistics -> conservatively unknown (this node is not "fully
    //! shredded")
    result.Copy(BaseStatistics::CreateUnknown(LogicalType::UINTEGER));
    return;
  }
  auto& input = *input_p;
  D_ASSERT(input.GetType().id() == LogicalTypeId::BLOB);
  result.CopyValidity(input);

  if (!result.CanHaveNoNull()) {
    //! The overlay is entirely NULL -> no overlay values -> fully shredded
    return;
  }
  if (!StringStats::HasMinMax(input)) {
    //! The overlay may contain values but we can't tell what they are (e.g. the
    //! writer dropped min/max for a large blob value) -> conservatively unknown
    //! so this node is treated as not fully shredded
    result.Copy(BaseStatistics::CreateUnknown(LogicalType::UINTEGER));
    return;
  }

  auto min = StringStats::Min(input);
  auto max = StringStats::Max(input);
  if (IsVariantNull(min) && IsVariantNull(max)) {
    //! All non-shredded values are NULL or VARIANT_NULL, set the stats to
    //! indicate this
    NumericStats::SetMin<uint32_t>(result, 0);
    NumericStats::SetMax<uint32_t>(result, 0);
    result.SetHasNoNull();
  }
  //! else: there are real overlay values -> leave min/max unset, so this node
  //! is not fully shredded
}

static void ConvertShreddedStats(BaseStatistics& result,
                                 optional_ptr<BaseStatistics> input_p);

static void ConvertShreddedStatsItem(BaseStatistics& result,
                                     BaseStatistics& input) {
  D_ASSERT(result.GetType().id() == LogicalTypeId::STRUCT);
  D_ASSERT(input.GetType().id() == LogicalTypeId::STRUCT);

  // result variant stats
  auto& untyped_value_index_stats =
    StructStats::GetChildStats(result, VariantStats::UNTYPED_VALUE_INDEX);
  auto& typed_value_result =
    StructStats::GetChildStats(result, VariantStats::TYPED_VALUE_INDEX);

  // input parquet stats
  auto& value_stats = StructStats::GetChildStats(input, 0);
  auto& typed_value_input = StructStats::GetChildStats(input, 1);

  ConvertUnshreddedStats(untyped_value_index_stats, value_stats);
  ConvertShreddedStats(typed_value_result, typed_value_input);
}

static void ConvertShreddedStats(BaseStatistics& result,
                                 optional_ptr<BaseStatistics> input_p) {
  if (!input_p) {
    //! No statistics for this shredded subtree -> leave it unknown
    //! (conservative)
    result.Copy(BaseStatistics::CreateUnknown(result.GetType()));
    return;
  }
  auto& input = *input_p;
  result.CopyValidity(input);

  auto type_id = result.GetType().id();
  if (type_id == LogicalTypeId::LIST) {
    ConvertShreddedStatsItem(ListStats::GetChildStats(result),
                             ListStats::GetChildStats(input));
    return;
  }
  if (StructType::IsStruct(type_id)) {
    auto field_count = StructType::GetChildCount(result.GetType());
    for (idx_t i = 0; i < field_count; i++) {
      ConvertShreddedStatsItem(StructStats::GetChildStats(result, i),
                               StructStats::GetChildStats(input, i));
    }
    return;
  }
  //! Primitive leaf - copy the parquet stats if the types line up, otherwise
  //! leave it unknown
  if (result.GetType() == input.GetType()) {
    result.Copy(input);
  } else {
    result.Copy(BaseStatistics::CreateUnknown(result.GetType()));
  }
}

static bool StringStatsAreValid(std::string_view stats, bool is_varchar,
                                StringStatsType stats_type) {
  if (stats_type == StringStatsType::TRUNCATED_STATS) {
    // truncated stats can contain invalid UTF8 due to truncation - this is fine
    return true;
  }
  // for exact stats we need the stats to be valid because we might emit them
  // we could optionally convert these into truncated stats...
  // but if a file has corrupt exact string stats it's likely these are bogus,
  // so just ignore them
  return StringColumnReader::IsValid(
    stats.data(), UnsafeNumericCast<uint32_t>(stats.size()), is_varchar);
}

std::unique_ptr<BaseStatistics>
ParquetStatisticsUtils::TransformParquetStatistics(
  const LogicalType& type, const ParquetColumnSchema& schema,
  const duckdb_parquet::Statistics& parquet_stats, bool can_have_nan) {
  switch (type.id()) {
    case LogicalTypeId::BOOLEAN:
    case LogicalTypeId::UTINYINT:
    case LogicalTypeId::USMALLINT:
    case LogicalTypeId::UINTEGER:
    case LogicalTypeId::UBIGINT:
    case LogicalTypeId::TINYINT:
    case LogicalTypeId::SMALLINT:
    case LogicalTypeId::INTEGER:
    case LogicalTypeId::BIGINT:
    case LogicalTypeId::DATE:
    case LogicalTypeId::TIME:
    case LogicalTypeId::TIME_NS:
    case LogicalTypeId::TIME_TZ:
    case LogicalTypeId::TIMESTAMP:
    case LogicalTypeId::TIMESTAMP_TZ:
    case LogicalTypeId::TIMESTAMP_TZ_NS:
    case LogicalTypeId::TIMESTAMP_SEC:
    case LogicalTypeId::TIMESTAMP_MS:
    case LogicalTypeId::TIMESTAMP_NS:
    case LogicalTypeId::DECIMAL:
    case LogicalTypeId::UUID:
      return CreateNumericStats(type, schema, parquet_stats);
    case LogicalTypeId::FLOAT:
    case LogicalTypeId::DOUBLE:
      if (CanHaveNaN(parquet_stats, can_have_nan)) {
        // The column can contain NaN values - create stats without an upper max
        // value, as NaN compares larger than anything else and is not included
        // in the Parquet min/max
        return CreateFloatingPointStats(type, schema, parquet_stats);
      } else {
        // Otherwise we use the numeric stats as usual
        return CreateNumericStats(type, schema, parquet_stats);
      }
    case LogicalTypeId::BLOB:
    case LogicalTypeId::VARCHAR: {
      if (schema.schema_type != ParquetColumnSchemaType::COLUMN) {
        break;
      }
      const bool is_varchar = type.id() == LogicalTypeId::VARCHAR;
      auto min_stats_type = parquet_stats.__isset.is_min_value_exact &&
                                parquet_stats.is_min_value_exact
                              ? StringStatsType::EXACT_STATS
                              : StringStatsType::TRUNCATED_STATS;
      auto max_stats_type = parquet_stats.__isset.is_max_value_exact &&
                                parquet_stats.is_max_value_exact
                              ? StringStatsType::EXACT_STATS
                              : StringStatsType::TRUNCATED_STATS;
      auto min_stats = FindMin(type, schema, parquet_stats);
      if (min_stats &&
          !StringStatsAreValid(*min_stats, is_varchar, min_stats_type)) {
        min_stats.reset();
      }
      auto max_stats = FindMax(type, schema, parquet_stats);
      if (max_stats &&
          !StringStatsAreValid(*max_stats, is_varchar, max_stats_type)) {
        max_stats.reset();
      }
      if (min_stats && max_stats &&
          min_stats_type == StringStatsType::EXACT_STATS &&
          max_stats_type == StringStatsType::EXACT_STATS &&
          *min_stats == *max_stats) {
        auto constant_stats = StringStats::CreateEmpty(type);
        StringStats::FromConstant(constant_stats, string_t(*min_stats));
        return constant_stats.ToUnique();
      }
      auto string_stats = StringStats::CreateUnknown(type);
      if (min_stats) {
        StringStats::SetMin(string_stats, string_t(*min_stats), min_stats_type);
      }
      if (max_stats) {
        StringStats::SetMax(string_stats, string_t(*max_stats), max_stats_type);
      }
      return string_stats.ToUnique();
    }
    default:
      break;
  }  // end of type switch

  // no specific stats, only create unknown stats to hold validity information
  auto unknown_stats = BaseStatistics::CreateUnknown(type);
  return unknown_stats.ToUnique();
}

static constexpr std::array kLowSides{
  &GeometryExtent::x_min, &GeometryExtent::y_min, &GeometryExtent::z_min,
  &GeometryExtent::m_min};
static constexpr std::array kHighSides{
  &GeometryExtent::x_max, &GeometryExtent::y_max, &GeometryExtent::z_max,
  &GeometryExtent::m_max};

struct CoordinateBounds {
  bool Known() const noexcept { return min && max; }

  std::optional<double> min;
  std::optional<double> max;
};

static CoordinateBounds BoundsOf(const ParquetColumnSchema& coordinates,
                                 const ArenaSpan<ColumnChunk>& columns,
                                 bool can_have_nan) {
  if (coordinates.column_index >= columns.size() ||
      !columns[coordinates.column_index].__isset.meta_data) {
    return {};
  }
  const auto& stats = columns[coordinates.column_index].meta_data.statistics;
  if (ParquetStatisticsUtils::CanHaveNaN(stats, can_have_nan)) {
    return {};
  }
  const auto& type = coordinates.type;
  const auto number = [&](std::optional<std::string_view> stored,
                          float outwards) -> std::optional<double> {
    const auto value = ValueOf(type, coordinates, stored);
    if (value.IsNull()) {
      return std::nullopt;
    }
    return type.id() == LogicalTypeId::FLOAT
             ? std::nextafter(value.GetValue<float>(), outwards)
             : value.GetValue<double>();
  };
  constexpr auto kInfinity = std::numeric_limits<float>::infinity();
  return {.min = number(FindMin(type, coordinates, stats), -kInfinity),
          .max = number(FindMax(type, coordinates, stats), kInfinity)};
}

static GeometryExtent ExtentOfVertices(const ParquetColumnSchema& shapes,
                                       const ArenaSpan<ColumnChunk>& columns,
                                       bool can_have_nan) {
  auto extent = GeometryExtent::Unknown();
  const auto* vertices = &shapes;
  while (vertices->type.id() == LogicalTypeId::LIST) {
    vertices = &vertices->children[0];
  }
  const auto vertex = irs::geo::LayoutOf(shapes.type).vertex;
  auto coordinates = vertices->children.begin();
  for (size_t axis = 0; axis != irs::geo::kAxes; ++axis) {
    if (!irs::geo::HasAxis(vertex, axis)) {
      continue;
    }
    if (const auto bounds = BoundsOf(*coordinates++, columns, can_have_nan);
        bounds.Known()) {
      extent.*kLowSides[axis] = *bounds.min;
      extent.*kHighSides[axis] = *bounds.max;
    }
  }
  return extent;
}

static GeometryExtent ExtentOfBoxes(std::span<const ParquetColumnSchema> sides,
                                    const ArenaSpan<ColumnChunk>& columns,
                                    bool can_have_nan) {
  auto extent = GeometryExtent::Unknown();
  for (size_t axis = 0; axis != 2; ++axis) {
    const auto low = BoundsOf(sides[axis], columns, can_have_nan);
    const auto high = BoundsOf(sides[axis + 2], columns, can_have_nan);
    if (low.Known() && high.Known() && *low.min <= *high.min &&
        *low.max <= *high.max) {
      extent.*kLowSides[axis] = *low.min;
      extent.*kHighSides[axis] = *high.max;
    }
  }
  return extent;
}

static GeometryExtent ExtentOf(const duckdb_parquet::BoundingBox& box) {
  auto extent = GeometryExtent::Unknown();
  extent.x_min = box.xmin;
  extent.x_max = box.xmax;
  extent.y_min = box.ymin;
  extent.y_max = box.ymax;
  if (box.__isset.zmin && box.__isset.zmax) {
    extent.z_min = box.zmin;
    extent.z_max = box.zmax;
  }
  if (box.__isset.mmin && box.__isset.mmax) {
    extent.m_min = box.mmin;
    extent.m_max = box.mmax;
  }
  return extent;
}

static std::unique_ptr<BaseStatistics> GeometryColumnStatistics(
  const ParquetColumnSchema& schema, const ArenaSpan<ColumnChunk>& columns,
  bool can_have_nan) {
  const auto& metadata = columns[schema.column_index].meta_data;
  const bool is_native = schema.encoding != GeometryType::INVALID;
  const auto& geospatial = metadata.geospatial_statistics;
  const bool has_box =
    metadata.__isset.geospatial_statistics && geospatial.__isset.bbox;
  const std::span sides = std::span{schema.children}.subspan(1);
  if (!metadata.__isset.statistics && !has_box && sides.empty()) {
    return nullptr;
  }

  auto stats = GeometryStats::CreateUnknown(schema.type);
  auto& types = GeometryStats::GetTypes(stats);
  if (is_native) {
    types = GeometryTypeSet::Empty();
    types.Add(schema.encoding,
              irs::geo::LayoutOf(schema.children[0].type).vertex);
  } else if (metadata.__isset.geospatial_statistics &&
             geospatial.__isset.geospatial_types) {
    auto listed = GeometryTypeSet::Empty();
    if (!geospatial.geospatial_types.empty() &&
        absl::c_all_of(geospatial.geospatial_types, [&](int32_t type) {
          return listed.TryAddWKBType(type);
        })) {
      types = listed;
    }
  }

  const auto model = ModelOf(schema.type);
  auto& extent = GeometryStats::GetExtent(stats);
  const auto stored = [&] {
    if (is_native) {
      return ExtentOfVertices(schema.children[0], columns, can_have_nan);
    }
    if (has_box) {
      return ExtentOf(geospatial.bbox);
    }
    return sides.empty() ? GeometryExtent::Unknown()
                         : ExtentOfBoxes(sides, columns, can_have_nan);
  }();
  extent = stored.KnownAxes(model);
  if (model == GeometryModel::SPHERE &&
      (is_native || !schema.boxes_cover_arcs) &&
      !types.HasOnly(GeometryType::POINT)) {
    extent = irs::geo::CoverArcs(extent);
  }
  return stats.ToUnique();
}

std::unique_ptr<BaseStatistics>
ParquetStatisticsUtils::TransformColumnStatistics(
  const ParquetColumnSchema& schema, const ArenaSpan<ColumnChunk>& columns,
  bool can_have_nan) {
  // Not supported types
  auto& type = schema.type;
  if (type.id() == LogicalTypeId::ARRAY) {
    return nullptr;
  }

  std::unique_ptr<BaseStatistics> row_group_stats;

  if (type.id() == LogicalTypeId::LIST || type.id() == LogicalTypeId::MAP) {
    auto list_stats = ListStats::CreateUnknown(type);
    auto& child_schema = schema.children[0];
    auto child_stats = ParquetStatisticsUtils::TransformColumnStatistics(
      child_schema, columns, can_have_nan);
    ListStats::SetChildStats(list_stats, std::move(child_stats));
    row_group_stats = list_stats.ToUnique();
    return row_group_stats;
  }
  // Structs are handled differently (they dont have stats)
  if (StructType::IsStruct(type)) {
    auto struct_stats = StructStats::CreateUnknown(type);
    // Recurse into child readers
    for (idx_t i = 0; i < schema.children.size(); i++) {
      auto& child_schema = schema.children[i];
      auto child_stats = ParquetStatisticsUtils::TransformColumnStatistics(
        child_schema, columns, can_have_nan);
      StructStats::SetChildStats(struct_stats, i, std::move(child_stats));
    }
    row_group_stats = struct_stats.ToUnique();
    return row_group_stats;
  } else if (schema.schema_type == ParquetColumnSchemaType::VARIANT) {
    auto children_count = schema.children.size();
    if (children_count != 3) {
      return nullptr;
    }
    //! Create the VARIANT stats
    auto& typed_value = schema.children[2];
    LogicalType logical_type;
    if (!VariantColumnReader::TypedValueLayoutToType(typed_value.type,
                                                     logical_type)) {
      //! We couldn't convert the parquet typed_value to a structured type
      //! (likely because a nested 'typed_value' field is missing)
      return nullptr;
    }
    auto variant_stats = VariantStats::CreateShredded(
      VariantStats::GetShreddingType(logical_type));

    //! Take the root stats
    auto& shredded_stats = VariantStats::GetShreddedStats(variant_stats);
    auto& untyped_value_index_stats = StructStats::GetChildStats(
      shredded_stats, VariantStats::UNTYPED_VALUE_INDEX);
    auto& typed_value_stats = StructStats::GetChildStats(
      shredded_stats, VariantStats::TYPED_VALUE_INDEX);

    //! Convert the root 'value' -> 'untyped_value_index'
    auto& value = schema.children[1];
    D_ASSERT(value.name == "value");
    auto value_stats = ParquetStatisticsUtils::TransformColumnStatistics(
      value, columns, can_have_nan);
    //! Best-effort: nodes whose stats can't be converted are left UNKNOWN (not
    //! fully shredded) rather than discarding the statistics for the entire
    //! variant column
    ConvertUnshreddedStats(untyped_value_index_stats, value_stats.get());

    auto parquet_typed_value_stats =
      ParquetStatisticsUtils::TransformColumnStatistics(typed_value, columns,
                                                        can_have_nan);
    ConvertShreddedStats(typed_value_stats, parquet_typed_value_stats.get());
    //! Set validity to UNKNOWN
    variant_stats.SetHasNoNull();
    variant_stats.SetHasNull();
    return variant_stats.ToUnique();
  }

  // Otherwise, its a standard column with stats
  auto& column_chunk = columns[schema.column_index];
  if (!column_chunk.__isset.meta_data) {
    return nullptr;
  }
  const auto& metadata = column_chunk.meta_data;
  const auto& parquet_stats = metadata.statistics;
  if (GeoType::IsGeo(type)) {
    row_group_stats = GeometryColumnStatistics(schema, columns, can_have_nan);
  } else if (metadata.__isset.statistics) {
    row_group_stats =
      TransformParquetStatistics(type, schema, parquet_stats, can_have_nan);
  }

  // null count is generic
  if (row_group_stats) {
    row_group_stats->Set(StatsInfo::CAN_HAVE_NULL_AND_VALID_VALUES);
    const auto rows = metadata.num_values;
    const bool counts_coordinates =
      GeoType::IsGeo(type) &&
      schema.children[0].type.id() == LogicalTypeId::LIST;
    if (const auto nulls = parquet_stats.null_count;
        parquet_stats.__isset.null_count && counts_coordinates) {
      if (nulls == 0) {
        row_group_stats->Set(StatsInfo::CANNOT_HAVE_NULL_VALUES);
      }
    } else if (parquet_stats.__isset.null_count && nulls >= 0 &&
               nulls <= (schema.max_define != 0 ? rows : 0)) {
      row_group_stats->SetCounts(static_cast<idx_t>(nulls),
                                 static_cast<idx_t>(rows - nulls));
    }
    if (schema.max_repeat != 0) {
      row_group_stats->ResetAdditiveStatistics();
    }
  }
  return row_group_stats;
}

static bool UsesNormalizedIntervalHash(
  ParquetBloomFilterHashStrategy hash_strategy) {
  return hash_strategy ==
         ParquetBloomFilterHashStrategy::NORMALIZED_INTERVAL_V1;
}

static bool IsBloomFilterColumn(const Expression& expr,
                                ParquetBloomFilterHashStrategy hash_strategy) {
  if (expr.GetExpressionClass() == ExpressionClass::BOUND_REF) {
    return downCast<BoundReferenceExpression>(expr).Index() == 0;
  }
  if (!UsesNormalizedIntervalHash(hash_strategy) ||
      expr.GetExpressionClass() != ExpressionClass::BOUND_FUNCTION) {
    return false;
  }
  auto& function = downCast<BoundFunctionExpression>(expr);
  if (function.Function().GetName() != "normalized_interval" ||
      function.GetChildren().size() != 1) {
    return false;
  }
  auto& child = *function.GetChildren()[0];
  return child.GetExpressionClass() == ExpressionClass::BOUND_REF &&
         downCast<BoundReferenceExpression>(child).Index() == 0;
}

// Bloom filters can only probe IN lists over this column and constants of the
// same type.
static optional_ptr<const BoundOperatorExpression> GetBloomFilterInExpression(
  const Expression& expr, ParquetBloomFilterHashStrategy hash_strategy) {
  if (expr.GetExpressionClass() != ExpressionClass::BOUND_OPERATOR ||
      expr.GetExpressionType() != ExpressionType::COMPARE_IN) {
    return nullptr;
  }
  auto& in_expr = downCast<BoundOperatorExpression>(expr);
  auto& children = in_expr.GetChildren();
  if (children.size() <= 1 ||
      !IsBloomFilterColumn(*children[0], hash_strategy)) {
    return nullptr;
  }
  auto& column = *children[0];
  for (idx_t child_idx = 1; child_idx < children.size(); ++child_idx) {
    if (children[child_idx]->GetExpressionClass() !=
        ExpressionClass::BOUND_CONSTANT) {
      return nullptr;
    }
    auto& constant =
      downCast<BoundConstantExpression>(*children[child_idx]).GetValue();
    if (!constant.IsNull() && column.GetReturnType() != constant.type()) {
      return nullptr;
    }
  }
  return in_expr;
}

static optional_ptr<const BoundConstantExpression> GetBloomFilterConstant(
  const Expression& expr, ParquetBloomFilterHashStrategy hash_strategy) {
  if (!BoundComparisonExpression::IsComparison(expr)) {
    return nullptr;
  }
  auto& comp = downCast<BoundFunctionExpression>(expr);
  if (comp.GetExpressionType() != ExpressionType::COMPARE_EQUAL &&
      comp.GetExpressionType() != ExpressionType::COMPARE_NOT_DISTINCT_FROM) {
    return nullptr;
  }
  auto& left = BoundComparisonExpression::Left(comp);
  auto& right = BoundComparisonExpression::Right(comp);
  optional_ptr<const Expression> column;
  optional_ptr<const BoundConstantExpression> constant;
  if (IsBloomFilterColumn(left, hash_strategy) &&
      right.GetExpressionClass() == ExpressionClass::BOUND_CONSTANT) {
    column = left;
    constant = downCast<BoundConstantExpression>(right);
  } else if (IsBloomFilterColumn(right, hash_strategy) &&
             left.GetExpressionClass() == ExpressionClass::BOUND_CONSTANT) {
    column = right;
    constant = downCast<BoundConstantExpression>(left);
  } else {
    return nullptr;
  }
  if (constant->GetValue().IsNull() ||
      column->GetReturnType() != constant->GetValue().type()) {
    return nullptr;
  }
  return constant;
}

static bool HasFilterConstants(const Expression& expr,
                               ParquetBloomFilterHashStrategy hash_strategy) {
  if (BoundComparisonExpression::IsComparison(expr)) {
    return GetBloomFilterConstant(expr, hash_strategy) != nullptr;
  }
  if (GetBloomFilterInExpression(expr, hash_strategy)) {
    return true;
  }
  auto optional_filter_child = ExpressionFilter::GetOptionalFilterChild(expr);
  if (optional_filter_child) {
    return HasFilterConstants(*optional_filter_child, hash_strategy);
  }
  if (expr.GetExpressionClass() != ExpressionClass::BOUND_CONJUNCTION) {
    return false;
  }
  const auto has_constant = [&](const auto& child) {
    return HasFilterConstants(*child, hash_strategy);
  };
  const auto& children =
    downCast<BoundConjunctionExpression>(expr).GetChildren();
  return expr.GetExpressionType() == ExpressionType::CONJUNCTION_AND
           ? absl::c_any_of(children, has_constant)
           : absl::c_all_of(children, has_constant);
}

static bool HasFilterConstants(const TableFilter& duckdb_filter,
                               ParquetBloomFilterHashStrategy hash_strategy) {
  auto& expr_filter = ExpressionFilter::GetExpressionFilter(
    duckdb_filter, "ParquetStatistics::HasFilterConstants");
  return HasFilterConstants(*expr_filter.expr, hash_strategy);
}

template<typename T>
static uint64_t ValueXH64FixedWidth(const Value& constant) {
  T val;
  if (constant.type().id() == LogicalTypeId::DECIMAL) {
    val = Hugeint::Cast<T>(IntegralValue::Get(constant));
  } else {
    val = constant.GetValue<T>();
  }
  return XXH64(&val, sizeof(val), 0);
}

template<typename T>
static uint64_t ValueXH64FixedWidth(T val) {
  return XXH64(&val, sizeof(val), 0);
}

static std::optional<uint64_t> TryHashTime(const Value& constant,
                                           const ParquetColumnSchema& schema) {
  switch (constant.type().id()) {
    case LogicalTypeId::TIME: {
      auto value = constant.GetValue<dtime_t>().value;
      switch (schema.type_info) {
        case ParquetExtraTypeInfo::UNIT_MS:
          return ValueXH64FixedWidth(
            NumericCast<int32_t>(value / Interval::MICROS_PER_MSEC));
        case ParquetExtraTypeInfo::UNIT_MICROS:
          return ValueXH64FixedWidth(value);
        case ParquetExtraTypeInfo::UNIT_NS:
          // TIME loses sub-microsecond precision, so the Parquet hash cannot be
          // recovered.
          return std::nullopt;
        default:
          return std::nullopt;
      }
    }
    case LogicalTypeId::TIME_NS: {
      auto value = constant.GetValue<dtime_ns_t>().value;
      switch (schema.type_info) {
        case ParquetExtraTypeInfo::UNIT_MS:
          return ValueXH64FixedWidth(
            NumericCast<int32_t>(value / Interval::NANOS_PER_MSEC));
        case ParquetExtraTypeInfo::UNIT_MICROS:
          return ValueXH64FixedWidth(value / Interval::NANOS_PER_MICRO);
        case ParquetExtraTypeInfo::UNIT_NS:
          return ValueXH64FixedWidth(value);
        default:
          return std::nullopt;
      }
    }
    case LogicalTypeId::TIME_TZ: {
      auto value = Time::NormalizeTimeTZ(constant.GetValue<dtime_tz_t>()).value;
      switch (schema.type_info) {
        case ParquetExtraTypeInfo::UNIT_MS:
          return ValueXH64FixedWidth(
            NumericCast<int32_t>(value / Interval::MICROS_PER_MSEC));
        case ParquetExtraTypeInfo::UNIT_MICROS:
          return ValueXH64FixedWidth(value);
        case ParquetExtraTypeInfo::UNIT_NS:
          // TIME_TZ loses sub-microsecond precision, so the Parquet hash cannot
          // be recovered.
          return std::nullopt;
        default:
          return std::nullopt;
      }
    }
    default:
      return std::nullopt;
  }
}

// Recreate the Parquet millisecond hash input from DuckDB's microsecond
// timestamp representation.
static std::optional<uint64_t> TryHashTimestamp(
  const Value& constant, const ParquetColumnSchema& schema) {
  D_ASSERT(constant.type().id() == LogicalTypeId::TIMESTAMP ||
           constant.type().id() == LogicalTypeId::TIMESTAMP_TZ);
  auto value = constant.GetValue<int64_t>();
  switch (schema.type_info) {
    case ParquetExtraTypeInfo::UNIT_MS:
      // DuckDB stores timestamps in microseconds, while the Parquet bloom
      // filter hashes the stored milliseconds.
      if (timestamp_t{value}.IsFinite()) {
        value /= Interval::MICROS_PER_MSEC;
      }
      return ValueXH64FixedWidth(value);
    case ParquetExtraTypeInfo::UNIT_MICROS:
      return ValueXH64FixedWidth(value);
    default:
      return std::nullopt;
  }
}

static uint64_t HashNormalizedInterval(const Value& constant) {
  return ParquetIntervalUtils::HashNormalized(constant.GetValue<interval_t>());
}

// TODO we can only this if the parquet representation of the type exactly
// matches the duckdb rep!
// TODO TEST THIS!
// TODO perhaps we can re-use some writer infra here
static std::optional<uint64_t> ValueXXH64(
  const Value& constant, const ParquetColumnSchema& schema,
  ParquetBloomFilterHashStrategy hash_strategy) {
  // Handle logical types whose Parquet representation needs special hashing.
  switch (constant.type().id()) {
    case LogicalTypeId::UUID: {
      data_t bytes[16];
      BaseUUID::ToBlob(constant.GetValue<hugeint_t>(), bytes);
      return XXH64(bytes, sizeof(bytes), 0);
    }
    case LogicalTypeId::TIME:
    case LogicalTypeId::TIME_NS:
    case LogicalTypeId::TIME_TZ:
      return TryHashTime(constant, schema);
    case LogicalTypeId::TIMESTAMP:
    case LogicalTypeId::TIMESTAMP_TZ:
      return TryHashTimestamp(constant, schema);
    case LogicalTypeId::INTERVAL:
      return UsesNormalizedIntervalHash(hash_strategy)
               ? std::optional<uint64_t>(HashNormalizedInterval(constant))
               : std::nullopt;
    case LogicalTypeId::DECIMAL:
      if (schema.parquet_type == duckdb_parquet::Type::INT32) {
        return ValueXH64FixedWidth<int32_t>(constant);
      } else if (schema.parquet_type == duckdb_parquet::Type::INT64) {
        return ValueXH64FixedWidth<int64_t>(constant);
      }
      // We do not support bloom filter hashing for FLBA/BYTE_ARRAY decimals
      // yet. Returning nullopt safely disables pruning for this column without
      // throwing an error, which is necessary for reading Parquet files
      // generated by other systems.
      return std::nullopt;
    default:
      break;
  }

  switch (constant.type().InternalType()) {
    case PhysicalType::UINT8:
      return ValueXH64FixedWidth<int32_t>(constant);
    case PhysicalType::INT8:
      return ValueXH64FixedWidth<int32_t>(constant);
    case PhysicalType::UINT16:
      return ValueXH64FixedWidth<int32_t>(constant);
    case PhysicalType::INT16:
      return ValueXH64FixedWidth<int32_t>(constant);
    case PhysicalType::UINT32:
      return ValueXH64FixedWidth<uint32_t>(constant);
    case PhysicalType::INT32:
      return ValueXH64FixedWidth<int32_t>(constant);
    case PhysicalType::UINT64:
      return ValueXH64FixedWidth<uint64_t>(constant);
    case PhysicalType::INT64:
      return ValueXH64FixedWidth<int64_t>(constant);
    case PhysicalType::INT128:
      // We do not support bloom filter hashing for hugeints/large decimals yet.
      // Returning nullopt safely disables pruning. Throwing an exception would
      // crash valid reads.
      return std::nullopt;
    case PhysicalType::FLOAT:
      return ValueXH64FixedWidth<float>(constant);
    case PhysicalType::DOUBLE:
      return ValueXH64FixedWidth<double>(constant);
    case PhysicalType::VARCHAR: {
      auto& val = StringValue::Get(constant);
      return XXH64(val.data(), val.size(), 0);
    }
    default:
      return std::nullopt;
  }
}

static bool BloomFilterExcludes(const Value& constant,
                                ParquetBloomFilter& bloom_filter,
                                const ParquetColumnSchema& schema,
                                ParquetBloomFilterHashStrategy hash_strategy) {
  // Floating-point equality treats positive and negative zero as equal, but
  // Parquet hashes their bit patterns. Likewise, all NaN payloads compare
  // equal, so no single hash can rule out a row group containing one.
  switch (constant.type().InternalType()) {
    case PhysicalType::FLOAT: {
      auto float_value = constant.GetValue<float>();
      if (Value::IsNan(float_value)) {
        return false;
      }
      if (float_value == 0.0f) {
        return !bloom_filter.FilterCheck(ValueXH64FixedWidth(0.0f)) &&
               !bloom_filter.FilterCheck(ValueXH64FixedWidth(-0.0f));
      }
      break;
    }
    case PhysicalType::DOUBLE: {
      auto double_value = constant.GetValue<double>();
      if (Value::IsNan(double_value)) {
        return false;
      }
      if (double_value == 0.0) {
        return !bloom_filter.FilterCheck(ValueXH64FixedWidth(0.0)) &&
               !bloom_filter.FilterCheck(ValueXH64FixedWidth(-0.0));
      }
      break;
    }
    default:
      break;
  }

  auto hash = ValueXXH64(constant, schema, hash_strategy);
  return hash && !bloom_filter.FilterCheck(*hash);
}

static bool ApplyBloomFilter(const Expression& expr,
                             ParquetBloomFilter& bloom_filter,
                             const ParquetColumnSchema& schema,
                             ParquetBloomFilterHashStrategy hash_strategy) {
  if (BoundComparisonExpression::IsComparison(expr)) {
    auto constant = GetBloomFilterConstant(expr, hash_strategy);
    if (!constant) {
      return false;
    }
    return BloomFilterExcludes(constant->GetValue(), bloom_filter, schema,
                               hash_strategy);
  }
  auto in_expr = GetBloomFilterInExpression(expr, hash_strategy);
  if (in_expr) {
    auto& children = in_expr->GetChildren();
    // An IN filter is excluded only when every candidate is absent.
    for (idx_t child_idx = 1; child_idx < children.size(); ++child_idx) {
      auto& constant =
        downCast<BoundConstantExpression>(*children[child_idx]).GetValue();
      if (constant.IsNull()) {
        continue;
      }
      if (!BloomFilterExcludes(constant, bloom_filter, schema, hash_strategy)) {
        return false;
      }
    }
    return true;
  }
  auto optional_filter_child = ExpressionFilter::GetOptionalFilterChild(expr);
  if (optional_filter_child) {
    return ApplyBloomFilter(*optional_filter_child, bloom_filter, schema,
                            hash_strategy);
  }
  if (expr.GetExpressionClass() != ExpressionClass::BOUND_CONJUNCTION) {
    return false;
  }
  switch (expr.GetExpressionType()) {
    case ExpressionType::CONJUNCTION_AND: {
      bool any_children_true = false;
      ExpressionIterator::EnumerateChildren(expr, [&](const Expression& child) {
        any_children_true |=
          ApplyBloomFilter(child, bloom_filter, schema, hash_strategy);
      });
      return any_children_true;
    }
    case ExpressionType::CONJUNCTION_OR: {
      bool all_children_true = true;
      ExpressionIterator::EnumerateChildren(expr, [&](const Expression& child) {
        all_children_true &=
          ApplyBloomFilter(child, bloom_filter, schema, hash_strategy);
      });
      return all_children_true;
    }
    default:
      return false;
  }
}

static bool ApplyBloomFilter(const TableFilter& duckdb_filter,
                             ParquetBloomFilter& bloom_filter,
                             const ParquetColumnSchema& schema,
                             ParquetBloomFilterHashStrategy hash_strategy) {
  auto& expr_filter = ExpressionFilter::GetExpressionFilter(
    duckdb_filter, "ParquetStatistics::ApplyBloomFilter");
  return ApplyBloomFilter(*expr_filter.expr, bloom_filter, schema,
                          hash_strategy);
}

ParquetIntervalBloomFilterVersion
ParquetStatisticsUtils::GetIntervalBloomFilterVersion(
  const duckdb_parquet::FileMetaData& file_meta_data) {
  if (!file_meta_data.__isset.key_value_metadata) {
    return ParquetIntervalBloomFilterVersion::NONE;
  }
  for (const auto& kv : file_meta_data.key_value_metadata) {
    if (kv.key == INTERVAL_BLOOM_FILTER_KEY && kv.__isset.value &&
        kv.value == INTERVAL_BLOOM_FILTER_VALUE) {
      return ParquetIntervalBloomFilterVersion::NORMALIZED_V1;
    }
  }
  return ParquetIntervalBloomFilterVersion::NONE;
}

std::optional<ParquetBloomFilterHashStrategy>
ParquetStatisticsUtils::GetBloomFilterHashStrategy(
  const ParquetColumnSchema& schema,
  ParquetIntervalBloomFilterVersion interval_bloom_filter_version) {
  switch (schema.type.id()) {
    case LogicalTypeId::TINYINT:
    case LogicalTypeId::UTINYINT:
    case LogicalTypeId::SMALLINT:
    case LogicalTypeId::USMALLINT:
    case LogicalTypeId::INTEGER:
    case LogicalTypeId::UINTEGER:
    case LogicalTypeId::BIGINT:
    case LogicalTypeId::UBIGINT:
      if (schema.parquet_type != duckdb_parquet::Type::INT32 &&
          schema.parquet_type != duckdb_parquet::Type::INT64) {
        return std::nullopt;
      }
      return ParquetBloomFilterHashStrategy::STANDARD;
    case LogicalTypeId::FLOAT:
    case LogicalTypeId::DOUBLE:
    case LogicalTypeId::VARCHAR:
    case LogicalTypeId::BLOB:
    case LogicalTypeId::DATE:
      return ParquetBloomFilterHashStrategy::STANDARD;
    case LogicalTypeId::INTERVAL:
      if (interval_bloom_filter_version ==
            ParquetIntervalBloomFilterVersion::NORMALIZED_V1 &&
          schema.parquet_type == duckdb_parquet::Type::FIXED_LEN_BYTE_ARRAY &&
          schema.type_length == 12) {
        return ParquetBloomFilterHashStrategy::NORMALIZED_INTERVAL_V1;
      }
      return std::nullopt;
    case LogicalTypeId::UUID:
      if (schema.parquet_type == duckdb_parquet::Type::FIXED_LEN_BYTE_ARRAY &&
          schema.type_length == 16) {
        return ParquetBloomFilterHashStrategy::STANDARD;
      }
      return std::nullopt;
    case LogicalTypeId::DECIMAL:
      // We currently only support decimal bloom filters backed by 32-bit or
      // 64-bit integers.
      if (schema.parquet_type == duckdb_parquet::Type::INT32 ||
          schema.parquet_type == duckdb_parquet::Type::INT64) {
        return ParquetBloomFilterHashStrategy::STANDARD;
      }
      return std::nullopt;
    case LogicalTypeId::TIMESTAMP:
    case LogicalTypeId::TIMESTAMP_TZ:
      // When type info is UNIT_NS, DuckDB type TIMESTAMP_NS/TIMESTAMP_TZ_NS is
      // used.
      if (schema.parquet_type == duckdb_parquet::Type::INT64 &&
          (schema.type_info == ParquetExtraTypeInfo::UNIT_MS ||
           schema.type_info == ParquetExtraTypeInfo::UNIT_MICROS)) {
        return ParquetBloomFilterHashStrategy::STANDARD;
      }
      return std::nullopt;
    case LogicalTypeId::TIMESTAMP_NS:
    case LogicalTypeId::TIMESTAMP_TZ_NS:
      if (schema.parquet_type == duckdb_parquet::Type::INT64 &&
          schema.type_info == ParquetExtraTypeInfo::UNIT_NS) {
        return ParquetBloomFilterHashStrategy::STANDARD;
      }
      return std::nullopt;
    case LogicalTypeId::TIME:
    case LogicalTypeId::TIME_TZ: {
      // Nanosecond values lose sub-microsecond precision when read as TIME or
      // TIME_TZ.
      if (schema.parquet_type == duckdb_parquet::Type::INT32 &&
          schema.type_info == ParquetExtraTypeInfo::UNIT_MS) {
        return ParquetBloomFilterHashStrategy::STANDARD;
      }
      if (schema.parquet_type == duckdb_parquet::Type::INT64 &&
          schema.type_info == ParquetExtraTypeInfo::UNIT_MICROS) {
        return ParquetBloomFilterHashStrategy::STANDARD;
      }
      return std::nullopt;
    }
    case LogicalTypeId::TIME_NS: {
      if (schema.parquet_type == duckdb_parquet::Type::INT32 &&
          schema.type_info == ParquetExtraTypeInfo::UNIT_MS) {
        return ParquetBloomFilterHashStrategy::STANDARD;
      }
      if (schema.parquet_type == duckdb_parquet::Type::INT64 &&
          schema.type_info == ParquetExtraTypeInfo::UNIT_MICROS) {
        return ParquetBloomFilterHashStrategy::STANDARD;
      }
      if (schema.parquet_type == duckdb_parquet::Type::INT64 &&
          schema.type_info == ParquetExtraTypeInfo::UNIT_NS) {
        return ParquetBloomFilterHashStrategy::STANDARD;
      }
      return std::nullopt;
    }
    default:
      return std::nullopt;
  }
}

bool ParquetStatisticsUtils::BloomFilterExcludes(
  const TableFilter& duckdb_filter, const duckdb_parquet::ColumnChunk& column,
  ThriftFileTransport& transport, Allocator& allocator,
  const ParquetColumnSchema& schema,
  ParquetBloomFilterHashStrategy hash_strategy, const ParquetReader& reader,
  int16_t row_group_ordinal) {
  const auto& column_meta_data = column.meta_data;
  if (!HasFilterConstants(duckdb_filter, hash_strategy) ||
      !column_meta_data.__isset.bloom_filter_offset ||
      column_meta_data.bloom_filter_offset <= 0) {
    return false;
  }

  auto bloom_filter_start =
    UnsafeNumericCast<idx_t>(column_meta_data.bloom_filter_offset);
  if (bloom_filter_start >= transport.GetSize()) {
    return false;
  }
  idx_t bloom_filter_length = 0;
  if (column_meta_data.__isset.bloom_filter_length) {
    if (column_meta_data.bloom_filter_length <= 0) {
      return false;
    }
    bloom_filter_length =
      UnsafeNumericCast<idx_t>(column_meta_data.bloom_filter_length);
    if (bloom_filter_length > transport.GetSize() ||
        bloom_filter_start > transport.GetSize() - bloom_filter_length) {
      return false;
    }
  }

  transport.SetLocation(bloom_filter_start);
  if (bloom_filter_length > 0) {
    transport.Prefetch(bloom_filter_start, bloom_filter_length);
  }

  duckdb_parquet::BloomFilterHeader filter_header;
  ArenaAllocator header_arena(allocator);
  ResizeableBuffer header_copy;
  AllocatedData header_plain;
  CryptoMetaData crypto{allocator};
  bool is_encrypted = false;
  if (const auto& file_crypto = reader.metadata->crypto_metadata) {
    const auto file =
      ParquetCrypto::UniqueFileIdentifier(file_crypto->encryption_algorithm);
    is_encrypted = ParquetCrypto::EncryptsColumn(file, column);
    crypto.Initialize(file, row_group_ordinal,
                      NumericCast<int16_t>(schema.column_index),
                      ParquetCrypto::BLOOM_FILTER_HEADER);
  }
  if (is_encrypted) {
    header_plain = reader.ReadEncrypted(transport, crypto);
    ThriftCompactReader header(header_plain.get(), header_plain.GetSize());
    ThriftRead(header, header_arena, filter_header);
  } else {
    ReadThrift(transport, header_arena, allocator, header_copy, filter_header);
  }
  if (!filter_header.algorithm.__isset.BLOCK ||
      !filter_header.compression.__isset.UNCOMPRESSED ||
      !filter_header.hash.__isset.XXHASH) {
    return false;
  }
  if (filter_header.numBytes <= 0) {
    return false;
  }
  auto bloom_filter_data_start = transport.GetLocation();
  auto bloom_filter_data_size =
    UnsafeNumericCast<idx_t>(filter_header.numBytes);
  if (bloom_filter_data_size % sizeof(ParquetBloomBlock) != 0) {
    return false;
  }
  const auto stored_size =
    bloom_filter_data_size + (is_encrypted ? ParquetCrypto::FRAMING_BYTES : 0);
  if (bloom_filter_data_start < bloom_filter_start ||
      stored_size > transport.GetSize() ||
      bloom_filter_data_start > transport.GetSize() - stored_size) {
    return false;
  }
  if (bloom_filter_length > 0) {
    auto bloom_filter_header_size =
      bloom_filter_data_start - bloom_filter_start;
    if (bloom_filter_header_size > bloom_filter_length ||
        stored_size != bloom_filter_length - bloom_filter_header_size) {
      return false;
    }
  }

  auto new_buffer =
    std::make_unique<ResizeableBuffer>(allocator, bloom_filter_data_size);
  const auto bitset_size = UnsafeNumericCast<uint32_t>(bloom_filter_data_size);
  if (is_encrypted) {
    crypto.SetModule(ParquetCrypto::BLOOM_FILTER_BITSET);
    reader.ReadDataEncrypted(transport, new_buffer->ptr, bitset_size, crypto);
  } else {
    transport.read(new_buffer->ptr, bitset_size);
  }
  ParquetBloomFilter bloom_filter(std::move(new_buffer));
  return ApplyBloomFilter(duckdb_filter, bloom_filter, schema, hash_strategy);
}

ParquetBloomFilter::ParquetBloomFilter(
  idx_t num_entries, double bloom_filter_false_positive_ratio) {
  // see http://tfk.mit.edu/pdf/bloom.pdf
  constexpr double k = 8.0;
  const double f = bloom_filter_false_positive_ratio;
  const double n = LossyNumericCast<double>(num_entries);
  const double bytes = std::min(-n / std::log1p(-std::pow(f, 1 / k)),
                                LossyNumericCast<double>(MAXIMUM_SIZE));
  const auto b = std::max<idx_t>(
    std::bit_ceil(LossyNumericCast<idx_t>(bytes)) / sizeof(ParquetBloomBlock),
    1);

  D_ASSERT(std::has_single_bit(b));

  data = std::make_unique<ResizeableBuffer>(Allocator::DefaultAllocator(),
                                            sizeof(ParquetBloomBlock) * b);
  data->zero();
  block_count = data->len / sizeof(ParquetBloomBlock);
  D_ASSERT(data->len % sizeof(ParquetBloomBlock) == 0);
}

ParquetBloomFilter::ParquetBloomFilter(
  std::unique_ptr<ResizeableBuffer> data_p) {
  D_ASSERT(data_p->len % sizeof(ParquetBloomBlock) == 0);
  data = std::move(data_p);
  block_count = data->len / sizeof(ParquetBloomBlock);
  D_ASSERT(data->len % sizeof(ParquetBloomBlock) == 0);
}

void ParquetBloomFilter::FilterInsert(uint64_t x) {
  auto blocks = reinterpret_cast<ParquetBloomBlock*>(data->ptr);
  uint64_t i = ((x >> 32) * block_count) >> 32;
  auto& b = blocks[i];
  ParquetBloomBlock::BlockInsert(b, x);
}

bool ParquetBloomFilter::FilterCheck(uint64_t x) {
  auto blocks = reinterpret_cast<ParquetBloomBlock*>(data->ptr);
  auto i = ((x >> 32) * block_count) >> 32;
  return ParquetBloomBlock::BlockCheck(blocks[i], x);
}

ResizeableBuffer* ParquetBloomFilter::Get() { return data.get(); }

}  // namespace duckdb
