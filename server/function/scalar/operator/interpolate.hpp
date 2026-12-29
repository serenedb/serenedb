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

#include <cstdint>
#include <limits>
#include <type_traits>

#include "iresearch/types/interval.hpp"
#include "iresearch/types/timestamp.hpp"
#include "iresearch/utils/math/numeric_cast.hpp"

namespace duckdb {

// Linear interpolation between two values
struct InterpolateOperator {
  template<typename TARGET_TYPE>
  static inline TARGET_TYPE Operation(const TARGET_TYPE& lo, const double d,
                                      const TARGET_TYPE& hi) {
    if constexpr (std::is_same_v<TARGET_TYPE, int64_t> ||
                  std::is_same_v<TARGET_TYPE, uint64_t>) {
      if (d >= 1 || !FitsDouble(lo) || !FitsDouble(hi)) [[unlikely]] {
        return InterpolateLarge(lo, d, hi);
      }
    }
    const auto delta = static_cast<double>(hi) - static_cast<double>(lo);
    return LossyNumericCast<TARGET_TYPE>(static_cast<double>(lo) + delta * d);
  }

  template<typename T>
  static constexpr bool FitsDouble(T value) {
    constexpr T LARGEST = T(1) << std::numeric_limits<double>::digits;
    if constexpr (std::is_signed_v<T>) {
      return value >= -LARGEST && value <= LARGEST;
    } else {
      return value <= LARGEST;
    }
  }

 private:
  static int64_t InterpolateLarge(int64_t lo, double d, int64_t hi);
  static uint64_t InterpolateLarge(uint64_t lo, double d, uint64_t hi);
};

template<>
double InterpolateOperator::Operation(const double& lo, const double d,
                                      const double& hi);
template<>
dtime_t InterpolateOperator::Operation(const dtime_t& lo, const double d,
                                       const dtime_t& hi);
template<>
dtime_tz_t InterpolateOperator::Operation(const dtime_tz_t& lo, const double d,
                                          const dtime_tz_t& hi);
template<>
timestamp_t InterpolateOperator::Operation(const timestamp_t& lo,
                                           const double d,
                                           const timestamp_t& hi);
template<>
hugeint_t InterpolateOperator::Operation(const hugeint_t& lo, const double d,
                                         const hugeint_t& hi);
template<>
interval_t InterpolateOperator::Operation(const interval_t& lo, const double d,
                                          const interval_t& hi);

}  // namespace duckdb
