////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
///
/// Licensed under the Apache License, Version 2.0 (the "License");
/// you may not use this file except in compliance with the License.
/// You may obtain a copy of the License at
///
///     http://www.apache.org/licenses/LICENSE-2.0
///
/// Unless required by applicable law or agreed to in writing, software
/// distributed under the License is distributed on an "AS IS" BASIS,
/// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
/// See the License for the specific language governing permissions and
/// limitations under the License.
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <algorithm>
#include <array>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <type_traits>

#include "iresearch/types/operator/date_trunc.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "server/function/scalar/date/civil_days.hpp"

namespace irs::buckets {

inline constexpr size_t kMaxRows = 256;
inline constexpr int64_t kMaxValue = int64_t{1} << 62;
inline constexpr int64_t kMaxWidth = int64_t{1} << 60;
inline constexpr int64_t kMaxDays = 1 << 19;

namespace detail {

template<bool kNumbers>
bool FloorToBuckets(const int64_t* IRS_RESTRICT values, size_t rows,
                    int64_t width, int64_t origin, int64_t* IRS_RESTRICT out) {
  SDB_ASSERT(rows != 0 && rows <= kMaxRows && width > 0);
  const int64_t pivot = values[0];
  if (pivot < -kMaxValue || pivot > kMaxValue || width > kMaxWidth ||
      origin < -kMaxWidth || origin > kMaxWidth) {
    return false;
  }
  constexpr int kUnitBits = 51;
  constexpr int kMaxShift = 11;
  const int shift =
    std::min(std::countr_zero(static_cast<uint64_t>(width)), kMaxShift);
  const int64_t low = pivot - (int64_t{1} << (kUnitBits - 1 + shift));
  const int64_t first =
    low - duckdb::DateTrunc::FloorMod<int64_t>(low - origin, width);
  const auto base =
    static_cast<uint64_t>(kNumbers ? (first - origin) / width : first);
  const double units_per_bucket = static_cast<double>(width >> shift);
  const double inverse = 1.0 / units_per_bucket;
  uint64_t seen = 0;
  for (size_t i = 0; i < rows; ++i) {
    const uint64_t units =
      (static_cast<uint64_t>(values[i]) - static_cast<uint64_t>(first)) >>
      shift;
    seen |= units;
    const double bucket = __builtin_floor(civil::PlusHalf(units) * inverse);
    const double result = kNumbers ? bucket : bucket * units_per_bucket;
    const uint64_t whole = std::bit_cast<uint64_t>(result + 0x1p52) -
                           std::bit_cast<uint64_t>(0x1p52);
    out[i] = static_cast<int64_t>(base + (whole << (kNumbers ? 0 : shift)));
  }
  return seen >> kUnitBits == 0;
}

}  // namespace detail

inline bool BucketStarts(const int64_t* values, size_t rows, int64_t width,
                         int64_t origin, int64_t* starts) {
  return detail::FloorToBuckets<false>(values, rows, width, origin, starts);
}

inline bool BucketNumbers(const int64_t* values, size_t rows, int64_t width,
                          int64_t origin, int64_t* numbers) {
  return detail::FloorToBuckets<true>(values, rows, width, origin, numbers);
}

inline bool DayStarts(const int32_t* IRS_RESTRICT dates, size_t rows,
                      int64_t width, int64_t origin,
                      int32_t* IRS_RESTRICT starts) {
  if (width > kMaxDays) {
    return false;
  }
  const auto days = static_cast<uint32_t>(width);
  const auto lead = static_cast<uint32_t>(duckdb::DateTrunc::FloorMod<int64_t>(
    -int64_t{civil::kEpochDay} - origin, width));
  const uint32_t shift = civil::kEpochDay + lead;
  bool covered = true;
  for (size_t i = 0; i < rows; ++i) {
    covered &= civil::IsDayOfFourDigitYear(dates[i]);
    const uint32_t bucket = civil::FloorDivide(
      static_cast<uint32_t>(dates[i]) + shift, static_cast<float>(days));
    starts[i] = static_cast<int32_t>(bucket * days - shift);
  }
  return covered;
}

class MonthBuckets {
 public:
  MonthBuckets(int64_t width, int64_t origin)
    : _width{static_cast<uint32_t>(width)},
      _lead{static_cast<uint32_t>(
        duckdb::DateTrunc::FloorMod<int64_t>(-kEraMonths - origin, width))},
      _first{-(kEraMonths + origin + _lead) / width} {
    SDB_ASSERT(Covers(width, origin));
  }

  static constexpr bool Covers(int64_t width, int64_t origin) {
    return width > 0 && width <= kEraMonths && origin >= -kMaxOrigin &&
           origin <= kMaxOrigin;
  }

  template<typename T>
  bool Starts(const T* IRS_RESTRICT values, size_t rows,
              T* IRS_RESTRICT starts) const {
    Days days;
    if (!LoadDays(values, rows, days)) {
      return false;
    }
    ToStarts(days, rows);
    using Word = std::make_unsigned_t<T>;
    constexpr Word kPerDay = std::is_same_v<T, int64_t> ? kMicrosPerDay : 1;
    for (size_t i = 0; i < rows; ++i) {
      starts[i] =
        static_cast<T>(Word{days[i]} * kPerDay - Word{kEpochDay} * kPerDay);
    }
    return true;
  }

  bool Numbers(const int64_t* IRS_RESTRICT micros, size_t rows,
               int64_t* IRS_RESTRICT numbers) const {
    Days days;
    if (!LoadDays(micros, rows, days)) {
      return false;
    }
    for (size_t i = 0; i < rows; ++i) {
      days[i] = Number(days[i]);
    }
    for (size_t i = 0; i < rows; ++i) {
      numbers[i] = _first + days[i];
    }
    return true;
  }

 private:
  using Days = std::array<uint32_t, kMaxRows>;

  static constexpr uint32_t kMonthsPerYear = 12;
  static constexpr uint32_t kEras = 8;
  static constexpr uint32_t kEraDays = kEras * civil::kDaysPer400Years;
  static constexpr uint32_t kEpochDay = civil::kEpochDay + kEraDays;
  static constexpr int64_t kEraMonths = int64_t{kEras} * 400 * kMonthsPerYear;
  static constexpr int64_t kMaxOrigin = std::numeric_limits<int32_t>::max();
  static constexpr int64_t kMicrosPerDay = civil::kMicrosPerDay;

  static bool LoadDays(const int64_t* IRS_RESTRICT micros, size_t rows,
                       Days& days) {
    bool covered = true;
    for (size_t i = 0; i < rows; ++i) {
      covered &= civil::IsFourDigitYear(micros[i]);
    }
    if (!covered) {
      return false;
    }
    for (size_t i = 0; i < rows; ++i) {
      days[i] = civil::DayOfMicros(static_cast<uint64_t>(micros[i]) +
                                   uint64_t{kEpochDay} * kMicrosPerDay);
    }
    return true;
  }

  static bool LoadDays(const int32_t* IRS_RESTRICT dates, size_t rows,
                       Days& days) {
    bool covered = true;
    for (size_t i = 0; i < rows; ++i) {
      covered &= civil::IsDayOfFourDigitYear(dates[i]);
      days[i] = static_cast<uint32_t>(dates[i]) + kEpochDay;
    }
    return covered;
  }

  IRS_FORCE_INLINE uint32_t Number(uint32_t day) const {
    const auto civil = civil::SplitDay(day - kEraDays);
    const uint32_t month = uint32_t{kEraMonths} +
                           (civil.century * 100 + civil.year) * kMonthsPerYear +
                           civil.Month() - 1;
    return civil::FloorDivide(month + _lead, static_cast<float>(_width));
  }

  void ToStarts(Days& days, size_t rows) const {
    if (_width == 1) {
      for (size_t i = 0; i < rows; ++i) {
        days[i] += 1 - civil::SplitDay(days[i] - kEraDays).Day();
      }
      return;
    }
    constexpr uint32_t kMarch = 3;
    for (size_t i = 0; i < rows; ++i) {
      const uint32_t month = Number(days[i]) * _width - _lead + 1 - kMarch;
      const uint32_t year = civil::FloorDivide(month, float{kMonthsPerYear});
      days[i] = civil::MonthStart(civil::Hundreds(year), year,
                                  month - year * kMonthsPerYear + kMarch);
    }
  }

  uint32_t _width;
  uint32_t _lead;
  int64_t _first;
};

}  // namespace irs::buckets
