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

#include "server/parser/parsed_expression.hpp"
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
  std::string PartitionValueToString(const Value& partition_value) const;
  void SetBucketOrTruncateValue(idx_t value);

 private:
  //! Preserve the input for debugging
  std::string raw_transform;
  IcebergTransformType type;
  idx_t modulo;
  idx_t width;
};

struct RangeTransform {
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

struct IdentityTransform : RangeTransform {
  static const Value& ApplyTransform(const Value& constant,
                                     const IcebergTransform&) {
    return constant;
  }
  static bool CompareLessThan(const Value& constant,
                              const IcebergPredicateStats& stats) {
    return stats.lower_bound < constant;
  }
  static bool CompareGreaterThan(const Value& constant,
                                 const IcebergPredicateStats& stats) {
    return stats.upper_bound > constant;
  }
};

struct TruncateTransform : RangeTransform {
  static Value ApplyTransform(const Value& constant,
                              const IcebergTransform& transform);
};

struct YearTransform : RangeTransform {
  static Value ApplyTransform(const Value& constant, const IcebergTransform&);
};

struct MonthTransform : RangeTransform {
  static Value ApplyTransform(const Value& constant, const IcebergTransform&);
};

struct DayTransform : RangeTransform {
  static Value ApplyTransform(const Value& constant, const IcebergTransform&);
};

struct HourTransform : RangeTransform {
  static Value ApplyTransform(const Value& constant, const IcebergTransform&);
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
