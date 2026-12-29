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

#include <cmath>
#include <limits>
#include <span>
#include <type_traits>
#include <utility>

#include "iresearch/types/expression_type.hpp"
#include "iresearch/types/limits.hpp"
#include "iresearch/types/operator/comparison.hpp"
#include "iresearch/types/statistics/numeric_union.hpp"
#include "iresearch/types/statistics/propagate_result.hpp"
#include "iresearch/types/type_util.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"

namespace duckdb {

class BaseStatistics;
struct SelectionVector;
class Vector;
class Value;

struct NumericStatsData {
  //! Whether or not the value has a max value
  bool has_min;
  //! Whether or not the segment has a min value
  bool has_max;
  bool has_sum;
  //! The minimum value of the segment
  NumericValueUnion min;
  //! The maximum value of the segment
  NumericValueUnion max;
  hugeint_t sum;
};

struct NumericStats {
  //! Unknown statistics - i.e. "has_min" is false, "has_max" is false
  static BaseStatistics CreateUnknown(LogicalType type);
  //! Empty statistics - min and max start from the maximum and minimum of the
  //! stored type
  static BaseStatistics CreateEmpty(LogicalType type);

  template<typename T>
  static constexpr std::pair<T, T> EmptyBounds() {
    return {std::is_floating_point_v<T> ? std::numeric_limits<T>::quiet_NaN()
                                        : NumericLimits<T>::Maximum(),
            NumericLimits<T>::Minimum()};
  }

  //! Returns true if the stats has a constant value
  static bool IsConstant(const BaseStatistics& stats);
  template<typename T>
  static bool IsConstant(T min, T max) {
    if (GreaterThan::Operation(max, min)) {
      return false;
    }
    if constexpr (std::is_floating_point_v<T>) {
      // -0.0 == 0.0, so a zero range is only constant if both bounds have the
      // same sign
      return min != T(0) || std::signbit(min) == std::signbit(max);
    } else {
      return true;
    }
  }
  //! Returns true if the stats has both a min and max value defined
  static bool HasMinMax(const BaseStatistics& stats);
  //! Returns true if the stats has a min value defined
  static bool HasMin(const BaseStatistics& stats);
  //! Returns true if the stats has a max value defined
  static bool HasMax(const BaseStatistics& stats);
  //! Returns the min value - throws an exception if there is no min value
  static Value Min(const BaseStatistics& stats);
  //! Returns the max value - throws an exception if there is no max value
  static Value Max(const BaseStatistics& stats);
  static bool TryCastRange(const BaseStatistics& stats, double& min,
                           double& max);
  static bool TryCastRange(const BaseStatistics& stats, hugeint_t& min,
                           hugeint_t& max);
  static bool HoldsValuesBelowInfinity(const BaseStatistics& stats);
  //! Sets the min value of the statistics
  static void SetMin(BaseStatistics& stats, const Value& val);
  //! Sets the max value of the statistics
  static void SetMax(BaseStatistics& stats, const Value& val);

  template<typename T>
  static void SetMax(BaseStatistics& stats, T val) {
    auto& nstats = GetDataUnsafe(stats);
    nstats.has_max = true;
    nstats.max.GetReferenceUnsafe<T>() = val;
  }

  template<typename T>
  static void SetMin(BaseStatistics& stats, T val) {
    auto& nstats = GetDataUnsafe(stats);
    nstats.has_min = true;
    nstats.min.GetReferenceUnsafe<T>() = val;
  }

  //! Check whether or not a given comparison with a constant could possibly be
  //! satisfied by rows given the statistics
  static FilterPropagateResult CheckZonemap(const BaseStatistics& stats,
                                            ExpressionType comparison_type,
                                            std::span<const Value> constants);

  template<typename T>
  static FilterPropagateResult CheckRange(ExpressionType comparison, T min,
                                          T max, T constant) {
    switch (comparison) {
      case ExpressionType::COMPARE_EQUAL:
      case ExpressionType::COMPARE_NOT_DISTINCT_FROM:
        if (Equals::Operation(constant, min) &&
            Equals::Operation(constant, max)) {
          return FilterPropagateResult::FILTER_ALWAYS_TRUE;
        }
        if (LessThan::Operation(constant, min) ||
            GreaterThan::Operation(constant, max)) {
          return FilterPropagateResult::FILTER_ALWAYS_FALSE;
        }
        return FilterPropagateResult::NO_PRUNING_POSSIBLE;
      case ExpressionType::COMPARE_NOTEQUAL:
      case ExpressionType::COMPARE_DISTINCT_FROM:
        if (LessThan::Operation(constant, min) ||
            GreaterThan::Operation(constant, max)) {
          return FilterPropagateResult::FILTER_ALWAYS_TRUE;
        }
        if (Equals::Operation(constant, min) &&
            Equals::Operation(constant, max)) {
          return FilterPropagateResult::FILTER_ALWAYS_FALSE;
        }
        return FilterPropagateResult::NO_PRUNING_POSSIBLE;
      case ExpressionType::COMPARE_GREATERTHANOREQUALTO:
        if (GreaterThanEquals::Operation(min, constant)) {
          return FilterPropagateResult::FILTER_ALWAYS_TRUE;
        }
        return GreaterThanEquals::Operation(max, constant)
                 ? FilterPropagateResult::NO_PRUNING_POSSIBLE
                 : FilterPropagateResult::FILTER_ALWAYS_FALSE;
      case ExpressionType::COMPARE_GREATERTHAN:
        if (GreaterThan::Operation(min, constant)) {
          return FilterPropagateResult::FILTER_ALWAYS_TRUE;
        }
        return GreaterThan::Operation(max, constant)
                 ? FilterPropagateResult::NO_PRUNING_POSSIBLE
                 : FilterPropagateResult::FILTER_ALWAYS_FALSE;
      case ExpressionType::COMPARE_LESSTHANOREQUALTO:
        if (LessThanEquals::Operation(max, constant)) {
          return FilterPropagateResult::FILTER_ALWAYS_TRUE;
        }
        return LessThanEquals::Operation(min, constant)
                 ? FilterPropagateResult::NO_PRUNING_POSSIBLE
                 : FilterPropagateResult::FILTER_ALWAYS_FALSE;
      case ExpressionType::COMPARE_LESSTHAN:
        if (LessThan::Operation(max, constant)) {
          return FilterPropagateResult::FILTER_ALWAYS_TRUE;
        }
        return LessThan::Operation(min, constant)
                 ? FilterPropagateResult::NO_PRUNING_POSSIBLE
                 : FilterPropagateResult::FILTER_ALWAYS_FALSE;
      default:
        return FilterPropagateResult::NO_PRUNING_POSSIBLE;
    }
  }

  //! Whether the constants cover every value in [min, max] - only meaningful
  //! for integral types
  static bool ConstantsCoverRange(const BaseStatistics& stats,
                                  std::span<const Value> constants);

  static void Merge(BaseStatistics& stats, const BaseStatistics& other_p);
  static void ClampMin(BaseStatistics& stats, const BaseStatistics& other);
  static void ClampMax(BaseStatistics& stats, const BaseStatistics& other);

  static void Serialize(const BaseStatistics& stats, Serializer& serializer);
  static void Deserialize(Deserializer& deserializer, BaseStatistics& stats);

  static child_list_t<Value> ToStruct(const BaseStatistics& stats);

  template<typename T>
  static inline void UpdateValue(T new_value, T& min, T& max) {
    min = LessThan::Operation(new_value, min) ? new_value : min;
    max = GreaterThan::Operation(new_value, max) ? new_value : max;
    if constexpr (std::is_floating_point_v<T>) {
      // -0.0 == 0.0: prefer -0.0 as min and 0.0 as max so IsConstant can detect
      // mixed zeros
      if (new_value == T(0)) {
        if (std::signbit(new_value)) {
          min = min == T(0) ? new_value : min;
        } else {
          max = max == T(0) ? new_value : max;
        }
      }
    }
  }
  template<typename T>
  static inline void Update(NumericStatsData& nstats, T new_value) {
    UpdateValue<T>(new_value, nstats.min.GetReferenceUnsafe<T>(),
                   nstats.max.GetReferenceUnsafe<T>());
  }

  static void Verify(const BaseStatistics& stats, const Vector& vector,
                     const SelectionVector& sel, idx_t count);

  template<typename T>
  static T GetMin(const BaseStatistics& stats) {
    if (!HasMin(stats)) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INTERNAL_ERROR),
        ERR_MSG("GetMin() called on statistics that does not have min"));
    }
    return GetMinUnsafe<T>(stats);
  }
  template<typename T>
  static T GetMax(const BaseStatistics& stats) {
    if (!HasMax(stats)) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INTERNAL_ERROR),
        ERR_MSG("GetMax() called on statistics that does not have max"));
    }
    return GetMaxUnsafe<T>(stats);
  }
  template<typename T>
  static T GetMinUnsafe(const BaseStatistics& stats) {
    return Load<T>(const_data_ptr_cast(
      &GetBoundUnsafe(stats, true, GetTypeId<T>(), sizeof(T)).value_));
  }
  template<typename T>
  static T GetMaxUnsafe(const BaseStatistics& stats) {
    return Load<T>(const_data_ptr_cast(
      &GetBoundUnsafe(stats, false, GetTypeId<T>(), sizeof(T)).value_));
  }

 private:
  static NumericStatsData& GetDataUnsafe(BaseStatistics& stats);
  static const NumericStatsData& GetDataUnsafe(const BaseStatistics& stats);
  static const NumericValueUnion& GetBoundUnsafe(const BaseStatistics& stats,
                                                 bool min, PhysicalType type,
                                                 idx_t size);
  static Value MinOrNull(const BaseStatistics& stats);
  static Value MaxOrNull(const BaseStatistics& stats);
  template<typename T>
  static void TemplatedVerify(const BaseStatistics& stats, const Vector& vector,
                              const SelectionVector& sel, idx_t count);
};

}  // namespace duckdb
