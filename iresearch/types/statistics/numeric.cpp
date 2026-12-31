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

#include "iresearch/types/statistics/numeric.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>

#include "iresearch/types/cast/default.hpp"
#include "iresearch/types/operator/cast.hpp"
#include "iresearch/types/operator/comparison.hpp"
#include "iresearch/types/operator/decimal_cast.hpp"
#include "iresearch/types/operator/subtract.hpp"
#include "iresearch/types/physical_type_axis.hpp"
#include "iresearch/types/statistics/base.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/math/numeric_cast.hpp"
#include "iresearch/utils/serializer/deserializer.hpp"
#include "iresearch/utils/serializer/serializer.hpp"
#include "iresearch/vector/vector.hpp"

namespace duckdb {
namespace {

bool BoundsOrderValues(const LogicalType& type) {
  return type.id() != LogicalTypeId::SQLNULL &&
         type.id() != LogicalTypeId::TIME_TZ;
}

template<typename T>
bool TryCastBounds(const BaseStatistics& stats, T& min, T& max) {
  const auto& type = stats.GetType();
  if (!type.IsNumeric() || !NumericStats::HasMinMax(stats)) {
    return false;
  }
  return irs::Resolve<FixedWidthTypes>(
    type.InternalType(), [&]<typename S> IRS_FORCE_INLINE {
      if constexpr (std::is_same_v<S, interval_t>) {
        return false;
      } else {
        const auto lower = NumericStats::GetMinUnsafe<S>(stats);
        const auto upper = NumericStats::GetMaxUnsafe<S>(stats);
        if constexpr (std::is_same_v<S, int16_t> ||
                      std::is_same_v<S, int32_t> ||
                      std::is_same_v<S, int64_t> ||
                      std::is_same_v<S, hugeint_t>) {
          if (type.id() == LogicalTypeId::DECIMAL) {
            CastParameters parameters;
            const auto width = DecimalType::GetWidth(type);
            const auto scale = DecimalType::GetScale(type);
            return TryCastFromDecimal::Operation(lower, min, parameters, width,
                                                 scale) &&
                   TryCastFromDecimal::Operation(upper, max, parameters, width,
                                                 scale);
          }
        }
        return TryCast::Operation(lower, min) && TryCast::Operation(upper, max);
      }
    });
}

}  // namespace

BaseStatistics NumericStats::CreateUnknown(LogicalType type) {
  BaseStatistics result(std::move(type));
  result.InitializeUnknown();
  SetMin(result, Value(result.GetType()));
  SetMax(result, Value(result.GetType()));
  return result;
}

BaseStatistics NumericStats::CreateEmpty(LogicalType type) {
  BaseStatistics result(std::move(type));
  result.InitializeEmpty();
  irs::Resolve<FixedWidthTypes>(result.GetType().InternalType(),
                                [&]<typename T> IRS_FORCE_INLINE {
                                  const auto [min, max] = EmptyBounds<T>();
                                  SetMin(result, min);
                                  SetMax(result, max);
                                });
  return result;
}

NumericStatsData& NumericStats::GetDataUnsafe(BaseStatistics& stats) {
  D_ASSERT(stats.GetStatsType() == StatisticsType::NUMERIC_STATS);
  return stats.stats_union.numeric_data;
}

const NumericStatsData& NumericStats::GetDataUnsafe(
  const BaseStatistics& stats) {
  D_ASSERT(stats.GetStatsType() == StatisticsType::NUMERIC_STATS);
  return stats.stats_union.numeric_data;
}

const NumericValueUnion& NumericStats::GetBoundUnsafe(
  const BaseStatistics& stats, bool min, PhysicalType type, idx_t size) {
  auto& data = GetDataUnsafe(stats);
  D_ASSERT(min ? data.has_min : data.has_max);
  D_ASSERT(type == stats.GetType().InternalType() ||
           (type == PhysicalType::INT8 &&
            stats.GetType().InternalType() == PhysicalType::BOOL));
  D_ASSERT(size == GetTypeIdSize(type));
  return min ? data.min : data.max;
}

void NumericStats::Merge(BaseStatistics& stats, const BaseStatistics& other) {
  if (other.GetType().id() == LogicalTypeId::VALIDITY) {
    return;
  }
  D_ASSERT(stats.GetType() == other.GetType());
  auto& data = GetDataUnsafe(stats);
  const auto& other_data = GetDataUnsafe(other);
  irs::Resolve<FixedWidthTypes>(
    stats.GetType().InternalType(), [&]<typename T> IRS_FORCE_INLINE {
      // If the min and max of the stats are not valid, we need to merge the min
      // and max of the other stats.
      if (data.has_min && data.has_max &&
          GreaterThan::Operation(GetMinUnsafe<T>(stats),
                                 GetMaxUnsafe<T>(stats))) {
        data.has_min = other_data.has_min;
        data.has_max = other_data.has_max;
        data.min = other_data.min;
        data.max = other_data.max;
        return;
      }
      if (other_data.has_min && data.has_min) {
        if (LessThan::Operation(GetMinUnsafe<T>(other),
                                GetMinUnsafe<T>(stats))) {
          data.min = other_data.min;
        }
      } else {
        data.has_min = false;
      }
      if (other_data.has_max && data.has_max) {
        if (GreaterThan::Operation(GetMaxUnsafe<T>(other),
                                   GetMaxUnsafe<T>(stats))) {
          data.max = other_data.max;
        }
      } else {
        data.has_max = false;
      }
    });
}

void NumericStats::ClampMin(BaseStatistics& stats,
                            const BaseStatistics& other) {
  D_ASSERT(stats.GetType() == other.GetType() && HasMin(stats) &&
           HasMin(other));
  irs::Resolve<FixedWidthTypes>(
    stats.GetType().InternalType(), [&]<typename T> IRS_FORCE_INLINE {
      if (LessThan::Operation(GetMinUnsafe<T>(stats), GetMinUnsafe<T>(other))) {
        GetDataUnsafe(stats).min = GetDataUnsafe(other).min;
      }
    });
}

void NumericStats::ClampMax(BaseStatistics& stats,
                            const BaseStatistics& other) {
  D_ASSERT(stats.GetType() == other.GetType() && HasMax(stats) &&
           HasMax(other));
  irs::Resolve<FixedWidthTypes>(
    stats.GetType().InternalType(), [&]<typename T> IRS_FORCE_INLINE {
      if (GreaterThan::Operation(GetMaxUnsafe<T>(stats),
                                 GetMaxUnsafe<T>(other))) {
        GetDataUnsafe(stats).max = GetDataUnsafe(other).max;
      }
    });
}

template<typename T>
FilterPropagateResult CheckZonemapTemplated(const BaseStatistics& stats,
                                            ExpressionType comparison_type,
                                            std::span<const Value> constants) {
  T min_value = NumericStats::GetMinUnsafe<T>(stats);
  T max_value = NumericStats::GetMaxUnsafe<T>(stats);
  for (auto& constant_value : constants) {
    D_ASSERT(constant_value.type() == stats.GetType());
    D_ASSERT(!constant_value.IsNull());
    T constant = constant_value.GetValueUnsafe<T>();
    auto prune_result = NumericStats::CheckRange<T>(comparison_type, min_value,
                                                    max_value, constant);
    if (prune_result == FilterPropagateResult::NO_PRUNING_POSSIBLE) {
      return FilterPropagateResult::NO_PRUNING_POSSIBLE;
    } else if (prune_result == FilterPropagateResult::FILTER_ALWAYS_TRUE) {
      return FilterPropagateResult::FILTER_ALWAYS_TRUE;
    }
  }
  return FilterPropagateResult::FILTER_ALWAYS_FALSE;
}

FilterPropagateResult NumericStats::CheckZonemap(
  const BaseStatistics& stats, ExpressionType comparison_type,
  std::span<const Value> constants) {
  if (!NumericStats::HasMinMax(stats)) {
    return FilterPropagateResult::NO_PRUNING_POSSIBLE;
  }
  D_ASSERT(stats.CanHaveNoNull());
  return irs::Resolve<FixedWidthTypes>(
    stats.GetType().InternalType(), [&]<typename T> IRS_FORCE_INLINE {
      return CheckZonemapTemplated<T>(stats, comparison_type, constants);
    });
}

bool NumericStats::ConstantsCoverRange(const BaseStatistics& stats,
                                       std::span<const Value> constants) {
  auto& type = stats.GetType();
  // values are compared as hugeint_t, which cannot hold large UINT128 values
  hugeint_t min_value;
  hugeint_t max_value;
  if (!type.IsIntegral() || type.InternalType() == PhysicalType::UINT128 ||
      !TryCastRange(stats, min_value, max_value)) {
    return false;
  }
  // covering [min, max] requires at least max - min + 1 constants
  hugeint_t range;
  if (!TrySubtractOperator::Operation(max_value, min_value, range) ||
      range >= NumericCast<int64_t>(constants.size())) {
    return false;
  }
  std::vector<hugeint_t> values;
  values.reserve(constants.size());
  for (auto& constant_value : constants) {
    if (constant_value.type() != type) {
      return false;
    }
    auto constant = constant_value.GetValue<hugeint_t>();
    if (constant >= min_value && constant <= max_value) {
      values.push_back(constant);
    }
  }
  absl::c_sort(values);
  if (values.empty() || values.front() != min_value ||
      values.back() != max_value) {
    return false;
  }
  for (idx_t i = 1; i < values.size(); i++) {
    if (values[i - 1] != values[i] && values[i - 1] + 1 != values[i]) {
      return false;
    }
  }
  return true;
}

bool NumericStats::IsConstant(const BaseStatistics& stats) {
  const auto& data = GetDataUnsafe(stats);
  if (!data.has_min || !data.has_max) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INTERNAL_ERROR),
      ERR_MSG(
        "IsConstant() called on statistics that does not have min and max"));
  }
  return irs::Resolve<FixedWidthTypes>(
    stats.GetType().InternalType(), [&]<typename T> IRS_FORCE_INLINE {
      return IsConstant(GetMinUnsafe<T>(stats), GetMaxUnsafe<T>(stats));
    });
}

void SetNumericValueInternal(const Value& input, const LogicalType& type,
                             NumericValueUnion& val, bool& has_val) {
  if (input.IsNull()) {
    has_val = false;
    return;
  }
  if (input.type().InternalType() != type.InternalType()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("SetMin or SetMax called with Value that does not "
                            "match statistics' column value"));
  }
  has_val = true;
  irs::Resolve<FixedWidthTypes>(
    type.InternalType(), [&]<typename T> IRS_FORCE_INLINE {
      val.GetReferenceUnsafe<T>() = input.GetValueUnsafe<T>();
    });
}

void NumericStats::SetMin(BaseStatistics& stats, const Value& new_min) {
  auto& data = NumericStats::GetDataUnsafe(stats);
  SetNumericValueInternal(new_min, stats.GetType(), data.min, data.has_min);
}

void NumericStats::SetMax(BaseStatistics& stats, const Value& new_max) {
  auto& data = NumericStats::GetDataUnsafe(stats);
  SetNumericValueInternal(new_max, stats.GetType(), data.max, data.has_max);
}

Value NumericValueUnionToValue(const LogicalType& type,
                               const NumericValueUnion& val) {
  return irs::Resolve<FixedWidthTypes>(
           type.InternalType(),
           [&]<typename T> IRS_FORCE_INLINE {
             return Value::CreateValue(val.GetReferenceUnsafe<T>());
           })
    .WithType(type);
}

bool NumericStats::HasMinMax(const BaseStatistics& stats) {
  return HasMin(stats) && HasMax(stats) &&
         irs::Resolve<FixedWidthTypes>(
           stats.GetType().InternalType(), [&]<typename T> IRS_FORCE_INLINE {
             return LessThanEquals::Operation(GetMinUnsafe<T>(stats),
                                              GetMaxUnsafe<T>(stats));
           });
}

bool NumericStats::HoldsValuesBelowInfinity(const BaseStatistics& stats) {
  if (stats.GetType().id() == LogicalTypeId::DATE) {
    return HasMin(stats) && GetMin<int32_t>(stats) < date_t::ninfinity().days;
  }
  return stats.GetType().IsTimestamp() && HasMin(stats) &&
         GetMin<int64_t>(stats) < timestamp_t::ninfinity().value;
}

bool NumericStats::TryCastRange(const BaseStatistics& stats, double& min,
                                double& max) {
  return TryCastBounds(stats, min, max);
}

bool NumericStats::TryCastRange(const BaseStatistics& stats, hugeint_t& min,
                                hugeint_t& max) {
  return TryCastBounds(stats, min, max);
}

bool NumericStats::HasMin(const BaseStatistics& stats) {
  return BoundsOrderValues(stats.GetType()) &&
         NumericStats::GetDataUnsafe(stats).has_min;
}

bool NumericStats::HasMax(const BaseStatistics& stats) {
  return BoundsOrderValues(stats.GetType()) &&
         NumericStats::GetDataUnsafe(stats).has_max;
}

Value NumericStats::Min(const BaseStatistics& stats) {
  if (!NumericStats::HasMin(stats)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INTERNAL_ERROR),
      ERR_MSG("Min() called on statistics that does not have min"));
  }
  return NumericValueUnionToValue(stats.GetType(),
                                  NumericStats::GetDataUnsafe(stats).min);
}

Value NumericStats::Max(const BaseStatistics& stats) {
  if (!NumericStats::HasMax(stats)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INTERNAL_ERROR),
      ERR_MSG("Max() called on statistics that does not have max"));
  }
  return NumericValueUnionToValue(stats.GetType(),
                                  NumericStats::GetDataUnsafe(stats).max);
}

Value NumericStats::MinOrNull(const BaseStatistics& stats) {
  if (!NumericStats::HasMin(stats)) {
    return Value(stats.GetType());
  }
  return NumericStats::Min(stats);
}

Value NumericStats::MaxOrNull(const BaseStatistics& stats) {
  if (!NumericStats::HasMax(stats)) {
    return Value(stats.GetType());
  }
  return NumericStats::Max(stats);
}

static void SerializeNumericStatsValue(const LogicalType& type,
                                       const NumericValueUnion& val,
                                       bool has_value, Serializer& serializer) {
  serializer.WriteProperty(100, "has_value", has_value);
  if (!has_value) {
    return;
  }
  irs::Resolve<FixedWidthTypes>(
    type.InternalType(), [&]<typename T> IRS_FORCE_INLINE {
      serializer.WriteProperty(101, "value", val.GetReferenceUnsafe<T>());
    });
}

static void DeserializeNumericStatsValue(const LogicalType& type,
                                         NumericValueUnion& result,
                                         bool& has_stats,
                                         Deserializer& deserializer) {
  auto has_value = deserializer.ReadProperty<bool>(100, "has_value");
  if (!has_value) {
    has_stats = false;
    return;
  }
  has_stats = true;
  irs::Resolve<FixedWidthTypes>(type.InternalType(),
                                [&]<typename T> IRS_FORCE_INLINE {
                                  result.GetReferenceUnsafe<T>() =
                                    deserializer.ReadProperty<T>(101, "value");
                                });
}

void NumericStats::Serialize(const BaseStatistics& stats,
                             Serializer& serializer) {
  auto& numeric_stats = NumericStats::GetDataUnsafe(stats);
  serializer.WriteObject(200, "min", [&](Serializer& object) {
    SerializeNumericStatsValue(stats.GetType(), numeric_stats.min,
                               numeric_stats.has_min, object);
  });
  serializer.WriteObject(201, "max", [&](Serializer& object) {
    SerializeNumericStatsValue(stats.GetType(), numeric_stats.max,
                               numeric_stats.has_max, object);
  });
}

void NumericStats::Deserialize(Deserializer& deserializer,
                               BaseStatistics& result) {
  auto& numeric_stats = NumericStats::GetDataUnsafe(result);
  deserializer.ReadObject(200, "min", [&](Deserializer& object) {
    DeserializeNumericStatsValue(result.GetType(), numeric_stats.min,
                                 numeric_stats.has_min, object);
  });
  deserializer.ReadObject(201, "max", [&](Deserializer& object) {
    DeserializeNumericStatsValue(result.GetType(), numeric_stats.max,
                                 numeric_stats.has_max, object);
  });
}

child_list_t<Value> NumericStats::ToStruct(const BaseStatistics& stats) {
  child_list_t<Value> result;
  if (NumericStats::HasMinMax(stats)) {
    result.emplace_back("min", NumericStats::MinOrNull(stats));
    result.emplace_back("max", NumericStats::MaxOrNull(stats));
  }
  const auto& type = stats.GetType();
  if (const auto sum = stats.Sum(); sum && BaseStatistics::CanHaveSum(type)) {
    result.emplace_back("sum", type.id() == LogicalTypeId::DECIMAL
                                 ? Value::DECIMAL(*sum, DecimalType::MaxWidth(),
                                                  DecimalType::GetScale(type))
                                 : Value::HUGEINT(*sum));
  }
  return result;
}

template<typename T>
void NumericStats::TemplatedVerify(const BaseStatistics& stats,
                                   const Vector& vector,
                                   const SelectionVector& sel, idx_t count) {
  auto entries = vector.Values<T>();
  auto min_value = NumericStats::MinOrNull(stats);
  auto max_value = NumericStats::MaxOrNull(stats);
  for (idx_t i = 0; i < count; i++) {
    auto idx = sel.get_index(i);
    auto entry = entries[idx];
    if (!entry.IsValid()) {
      continue;
    }
    if (!min_value.IsNull() &&
        LessThan::Operation(
          entry.GetValue(),
          min_value.GetValueUnsafe<T>())) {  // LCOV_EXCL_START
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INTERNAL_ERROR),
        ERR_MSG("Statistics mismatch: value is smaller than min.\nStatistics: ",
                stats.ToString(), "\nVector: ", vector.ToString()));
    }  // LCOV_EXCL_STOP
    if (!max_value.IsNull() &&
        GreaterThan::Operation(entry.GetValue(),
                               max_value.GetValueUnsafe<T>())) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INTERNAL_ERROR),
        ERR_MSG("Statistics mismatch: value is bigger than max.\nStatistics: ",
                stats.ToString(), "\nVector: ", vector.ToString()));
    }
  }
}

void NumericStats::Verify(const BaseStatistics& stats, const Vector& vector,
                          const SelectionVector& sel, idx_t count) {
  auto& type = stats.GetType();
  irs::Resolve<FixedWidthTypes>(
    type.InternalType(), [&]<typename T> IRS_FORCE_INLINE {
      if constexpr (!std::is_same_v<T, bool>) {
        TemplatedVerify<T>(stats, vector, sel, count);
      }
    });
}

}  // namespace duckdb
