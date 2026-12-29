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

#pragma once

#include "iresearch/types/date.hpp"
#include "iresearch/types/interval.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "server/parser/parsed_expression.hpp"
#include "server/remote/iceberg/math.hpp"
#include "server/remote/iceberg/statistics/predicate_stats.hpp"

namespace duckdb {

class IcebergTableSchema;
struct IcebergColumnDefinition;

enum class IcebergTransformType : uint8_t {
  IDENTITY,
  BUCKET,
  TRUNCATE,
  YEAR,
  MONTH,
  DAY,
  HOUR,
  VOID,
  INVALID,
};

struct IcebergTransform {
 public:
  IcebergTransform();
  IcebergTransform(const std::string& transform);

 public:
  operator IcebergTransformType() const { return Type(); }

 public:
  //! Singleton iceberg transform, used as stand-in when there is no partition
  //! field
  static const IcebergTransform& Identity() {
    static auto identity = IcebergTransform("identity");
    return identity;
  }
  idx_t GetBucketModulo() const {
    D_ASSERT(type == IcebergTransformType::BUCKET);
    return modulo;
  }
  idx_t GetTruncateWidth() const {
    D_ASSERT(type == IcebergTransformType::TRUNCATE);
    return width;
  }
  IcebergTransformType Type() const {
    D_ASSERT(type != IcebergTransformType::INVALID);
    return type;
  }
  const std::string& RawType() const { return raw_transform; }

  static IcebergTransform FromExpression(
    const ParsedExpression& expr, const IcebergTableSchema& schema,
    std::vector<std::reference_wrapper<const IcebergColumnDefinition>>&
      source_columns);

  static bool TransformFunctionSupported(const std::string& transform_name);
  LogicalType GetSerializedType(const LogicalType& input) const;
  LogicalType GetBoundsType(const LogicalType& input) const;
  std::string PartitionValueToString(const Value& partition_value) const;
  void SetBucketOrTruncateValue(idx_t value);

 private:
  //! Preserve the input for debugging
  std::string raw_transform;
  IcebergTransformType type;
  idx_t modulo;
  idx_t width;
};

struct IdentityTransform {
  static Value ApplyTransform(const Value& constant,
                              const IcebergTransform& transform) {
    return constant;
  }
  static bool CompareEqual(const Value& constant,
                           const IcebergPredicateStats& stats) {
    return constant >= stats.lower_bound && constant <= stats.upper_bound;
  }
  static bool CompareLessThan(const Value& constant,
                              const IcebergPredicateStats& stats) {
    return stats.lower_bound < constant;
  }
  static bool CompareLessThanOrEqual(const Value& constant,
                                     const IcebergPredicateStats& stats) {
    return stats.lower_bound <= constant;
  }
  static bool CompareGreaterThan(const Value& constant,
                                 const IcebergPredicateStats& stats) {
    return stats.upper_bound > constant;
  }
  static bool CompareGreaterThanOrEqual(const Value& constant,
                                        const IcebergPredicateStats& stats) {
    return stats.upper_bound >= constant;
  }
};

struct TruncateTransform {
  static Value ApplyTransform(const Value& constant,
                              const IcebergTransform& transform);
  static bool CompareEqual(const Value& constant,
                           const IcebergPredicateStats& stats) {
    return constant >= stats.lower_bound && constant <= stats.upper_bound;
  }
  static bool CompareLessThan(const Value& constant,
                              const IcebergPredicateStats& stats) {
    return stats.lower_bound <= constant;
  }
  static bool CompareLessThanOrEqual(const Value& constant,
                                     const IcebergPredicateStats& stats) {
    return stats.lower_bound <= constant;
  }
  static bool CompareGreaterThan(const Value& constant,
                                 const IcebergPredicateStats& stats) {
    return stats.upper_bound >= constant;
  }
  static bool CompareGreaterThanOrEqual(const Value& constant,
                                        const IcebergPredicateStats& stats) {
    return stats.upper_bound >= constant;
  }
};

struct YearTransform {
  static Value ApplyTransform(const Value& constant,
                              const IcebergTransform& transform) {
    switch (constant.type().id()) {
      case LogicalTypeId::TIMESTAMP: {
        auto val = constant.GetValue<timestamp_t>();
        auto components = Timestamp::GetComponents(val);
        return Value::INTEGER(components.year - Date::EPOCH_YEAR);
      }
      case LogicalTypeId::TIMESTAMP_TZ: {
        timestamp_t val(constant.GetValue<timestamp_tz_t>());
        auto components = Timestamp::GetComponents(val);
        return Value::INTEGER(components.year - Date::EPOCH_YEAR);
      }
      case LogicalTypeId::TIMESTAMP_NS: {
        auto val = constant.GetValue<timestamp_ns_t>();
        auto micros = IcebergNanosToMicrosFloor(val.value);
        auto components = Timestamp::GetComponents(timestamp_t(micros));
        return Value::INTEGER(components.year - Date::EPOCH_YEAR);
      }
      case LogicalTypeId::TIMESTAMP_TZ_NS: {
        auto val = constant.GetValue<timestamp_tz_ns_t>();
        auto micros = IcebergNanosToMicrosFloor(val.value);
        auto components = Timestamp::GetComponents(timestamp_t(micros));
        return Value::INTEGER(components.year - Date::EPOCH_YEAR);
      }
      case LogicalTypeId::DATE: {
        int32_t year;
        int32_t month;
        int32_t day;
        Date::Convert(constant.GetValue<date_t>(), year, month, day);
        return Value::INTEGER(year - Date::EPOCH_YEAR);
      }
      default:
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
          ERR_MSG("'year' transform for type ", constant.type().ToString()));
    }
    return constant;
  }
  static bool CompareEqual(const Value& constant,
                           const IcebergPredicateStats& stats) {
    return constant >= stats.lower_bound && constant <= stats.upper_bound;
  }
  static bool CompareLessThan(const Value& constant,
                              const IcebergPredicateStats& stats) {
    return stats.lower_bound <= constant;
  }
  static bool CompareLessThanOrEqual(const Value& constant,
                                     const IcebergPredicateStats& stats) {
    return stats.lower_bound <= constant;
  }
  static bool CompareGreaterThan(const Value& constant,
                                 const IcebergPredicateStats& stats) {
    return stats.upper_bound >= constant;
  }
  static bool CompareGreaterThanOrEqual(const Value& constant,
                                        const IcebergPredicateStats& stats) {
    return stats.upper_bound >= constant;
  }
};

struct MonthTransform {
  static Value ApplyTransform(const Value& constant,
                              const IcebergTransform& transform) {
    switch (constant.type().id()) {
      case LogicalTypeId::TIMESTAMP: {
        auto val = constant.GetValue<timestamp_t>();
        auto components = Timestamp::GetComponents(val);
        return Value::INTEGER((components.year - Date::EPOCH_YEAR) * 12 +
                              (components.month - 1));
      }
      case LogicalTypeId::TIMESTAMP_TZ: {
        timestamp_t val(constant.GetValue<timestamp_tz_t>());
        auto components = Timestamp::GetComponents(val);
        return Value::INTEGER((components.year - Date::EPOCH_YEAR) * 12 +
                              (components.month - 1));
      }
      case LogicalTypeId::TIMESTAMP_NS: {
        auto val = constant.GetValue<timestamp_ns_t>();
        auto micros = IcebergNanosToMicrosFloor(val.value);
        auto components = Timestamp::GetComponents(timestamp_t(micros));
        return Value::INTEGER((components.year - Date::EPOCH_YEAR) * 12 +
                              (components.month - 1));
      }
      case LogicalTypeId::TIMESTAMP_TZ_NS: {
        auto val = constant.GetValue<timestamp_tz_ns_t>();
        auto micros = IcebergNanosToMicrosFloor(val.value);
        auto components = Timestamp::GetComponents(timestamp_t(micros));
        return Value::INTEGER((components.year - Date::EPOCH_YEAR) * 12 +
                              (components.month - 1));
      }
      case LogicalTypeId::DATE: {
        int32_t year, month, day;
        Date::Convert(constant.GetValue<date_t>(), year, month, day);
        return Value::INTEGER((year - Date::EPOCH_YEAR) * 12 + (month - 1));
      }
      default:
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
          ERR_MSG("'month' transform for type ", constant.type().ToString()));
    }
    return constant;
  }
  static bool CompareEqual(const Value& constant,
                           const IcebergPredicateStats& stats) {
    return constant >= stats.lower_bound && constant <= stats.upper_bound;
  }
  static bool CompareLessThan(const Value& constant,
                              const IcebergPredicateStats& stats) {
    return stats.lower_bound <= constant;
  }
  static bool CompareLessThanOrEqual(const Value& constant,
                                     const IcebergPredicateStats& stats) {
    return stats.lower_bound <= constant;
  }
  static bool CompareGreaterThan(const Value& constant,
                                 const IcebergPredicateStats& stats) {
    return stats.upper_bound >= constant;
  }
  static bool CompareGreaterThanOrEqual(const Value& constant,
                                        const IcebergPredicateStats& stats) {
    return stats.upper_bound >= constant;
  }
};

struct DayTransform {
  static Value ApplyTransform(const Value& constant,
                              const IcebergTransform& transform) {
    switch (constant.type().id()) {
      case LogicalTypeId::TIMESTAMP: {
        auto val = constant.GetValue<timestamp_t>();
        return Value::INTEGER(static_cast<int32_t>(
          IcebergFloorDiv(val.value, Interval::MICROS_PER_DAY)));
      }
      case LogicalTypeId::TIMESTAMP_TZ: {
        auto val = constant.GetValue<timestamp_tz_t>();
        return Value::INTEGER(static_cast<int32_t>(
          IcebergFloorDiv(val.value, Interval::MICROS_PER_DAY)));
      }
      case LogicalTypeId::TIMESTAMP_NS: {
        auto val = constant.GetValue<timestamp_ns_t>();
        return Value::INTEGER(static_cast<int32_t>(
          IcebergFloorDiv(val.value, Interval::NANOS_PER_DAY)));
      }
      case LogicalTypeId::TIMESTAMP_TZ_NS: {
        auto val = constant.GetValue<timestamp_tz_ns_t>();
        return Value::INTEGER(static_cast<int32_t>(
          IcebergFloorDiv(val.value, Interval::NANOS_PER_DAY)));
      }
      case LogicalTypeId::DATE: {
        auto val = constant.GetValue<date_t>();
        return Value::INTEGER(val.days);
      }
      default:
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
          ERR_MSG("'day' transform for type ", constant.type().ToString()));
    }
    return constant;
  }
  static bool CompareEqual(const Value& constant,
                           const IcebergPredicateStats& stats) {
    return constant >= stats.lower_bound && constant <= stats.upper_bound;
  }
  static bool CompareLessThan(const Value& constant,
                              const IcebergPredicateStats& stats) {
    return stats.lower_bound <= constant;
  }
  static bool CompareLessThanOrEqual(const Value& constant,
                                     const IcebergPredicateStats& stats) {
    return stats.lower_bound <= constant;
  }
  static bool CompareGreaterThan(const Value& constant,
                                 const IcebergPredicateStats& stats) {
    return stats.upper_bound >= constant;
  }
  static bool CompareGreaterThanOrEqual(const Value& constant,
                                        const IcebergPredicateStats& stats) {
    return stats.upper_bound >= constant;
  }
};

struct HourTransform {
  static Value ApplyTransform(const Value& constant,
                              const IcebergTransform& transform) {
    switch (constant.type().id()) {
      case LogicalTypeId::TIMESTAMP: {
        auto val = constant.GetValue<timestamp_t>();
        return Value::INTEGER(static_cast<int32_t>(
          // Negative timestamps (time before epoch) must round towards negative
          // infinity, but C++ `/` truncates toward zero, so we use floor
          // division here to ensure the correct behavior.
          IcebergFloorDiv(val.value, Interval::MICROS_PER_HOUR)));
      }
      case LogicalTypeId::TIMESTAMP_TZ: {
        auto val = constant.GetValue<timestamp_tz_t>();
        return Value::INTEGER(static_cast<int32_t>(
          IcebergFloorDiv(val.value, Interval::MICROS_PER_HOUR)));
      }
      case LogicalTypeId::TIMESTAMP_NS: {
        auto val = constant.GetValue<timestamp_ns_t>();
        return Value::INTEGER(static_cast<int32_t>(
          IcebergFloorDiv(val.value, Interval::NANOS_PER_HOUR)));
      }
      case LogicalTypeId::TIMESTAMP_TZ_NS: {
        auto val = constant.GetValue<timestamp_tz_ns_t>();
        return Value::INTEGER(static_cast<int32_t>(
          IcebergFloorDiv(val.value, Interval::NANOS_PER_HOUR)));
      }
      default:
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
          ERR_MSG("'hour' transform for type ", constant.type().ToString()));
    }
    return constant;
  }
  static bool CompareEqual(const Value& constant,
                           const IcebergPredicateStats& stats) {
    return constant >= stats.lower_bound && constant <= stats.upper_bound;
  }
  static bool CompareLessThan(const Value& constant,
                              const IcebergPredicateStats& stats) {
    return stats.lower_bound <= constant;
  }
  static bool CompareLessThanOrEqual(const Value& constant,
                                     const IcebergPredicateStats& stats) {
    return stats.lower_bound <= constant;
  }
  static bool CompareGreaterThan(const Value& constant,
                                 const IcebergPredicateStats& stats) {
    return stats.upper_bound >= constant;
  }
  static bool CompareGreaterThanOrEqual(const Value& constant,
                                        const IcebergPredicateStats& stats) {
    return stats.upper_bound >= constant;
  }
};

struct BucketTransform {
  static Value ApplyTransform(const Value& constant,
                              const IcebergTransform& transform);

  static bool CompareEqual(const Value& constant,
                           const IcebergPredicateStats& stats) {
    // ApplyTransform returns null for null inputs (Iceberg spec) and for
    // unsupported types; in both cases skip filtering (conservative).
    if (constant.IsNull()) {
      return true;
    }
    if (!stats.lower_bound || stats.lower_bound->IsNull()) {
      return true;
    }
    if (!stats.upper_bound || stats.upper_bound->IsNull()) {
      return true;
    }

    int32_t bucket_id = constant.GetValue<int32_t>();
    int32_t lower_bucket = stats.lower_bound->GetValue<int32_t>();
    int32_t upper_bucket = stats.upper_bound->GetValue<int32_t>();
    return (bucket_id >= lower_bucket && bucket_id <= upper_bucket);
  }
  static bool CompareLessThan(const Value& constant,
                              const IcebergPredicateStats& stats) {
    // Bucket transform doesn't preserve order, so we can't filter on <
    return true;
  }
  static bool CompareLessThanOrEqual(const Value& constant,
                                     const IcebergPredicateStats& stats) {
    // Bucket transform doesn't preserve order, so we can't filter on <=
    return true;
  }
  static bool CompareGreaterThan(const Value& constant,
                                 const IcebergPredicateStats& stats) {
    // Bucket transform doesn't preserve order, so we can't filter on >
    return true;
  }
  static bool CompareGreaterThanOrEqual(const Value& constant,
                                        const IcebergPredicateStats& stats) {
    // Bucket transform doesn't preserve order, so we can't filter on >=
    return true;
  }
};

}  // namespace duckdb
