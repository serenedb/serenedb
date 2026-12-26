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

#include <cstdint>
#include <cstring>

#include "fmt/format.h"
#include "iresearch/common/typedefs.hpp"

namespace duckdb {

struct CivilDate {
  int32_t year;
  uint32_t month;
  uint32_t day;
};

static constexpr int32_t CIVIL_MIN_DAYS = -12699422;
static constexpr int32_t CIVIL_MAX_DAYS = 1061042400;
static constexpr int32_t CIVIL_FOUR_DIGIT_MIN_DAYS = -719162;
static constexpr int32_t CIVIL_FOUR_DIGIT_MAX_DAYS = 2932896;
static constexpr int64_t CIVIL_MICROS_PER_DAY = 86400000000;
static constexpr int64_t CIVIL_NANOS_PER_DAY = CIVIL_MICROS_PER_DAY * 1000;
static constexpr idx_t CIVIL_TIMESTAMP_MAX_LENGTH =
  sizeof("9999-12-31 23:59:59.999999999") - 1;

constexpr CivilDate DaysToCivil(int32_t days) noexcept {
  constexpr uint32_t ERAS = 82;
  constexpr uint32_t SHIFT = 719468 + 146097 * ERAS;
  const uint32_t shifted = static_cast<uint32_t>(days) + SHIFT;
  const uint32_t n1 = 4 * shifted + 3;
  const uint32_t century = n1 / 146097;
  const uint32_t n2 = 4 * (n1 % 146097 / 4) + 3;
  const uint64_t p2 = uint64_t{2939745} * n2;
  const uint32_t year_of_century = static_cast<uint32_t>(p2 >> 32);
  const uint32_t day_of_year = static_cast<uint32_t>(p2) / 2939745 / 4;
  const uint32_t n3 = 2141 * day_of_year + 197913;
  const uint32_t month = n3 >> 16;
  const uint32_t day = (n3 & 0xFFFF) / 2141;
  const uint32_t jan_feb = day_of_year >= 306;
  return {static_cast<int32_t>(100 * century + year_of_century - 400 * ERAS +
                               jan_feb),
          jan_feb ? month - 12 : month, day + 1};
}

inline char* WriteDigitPair(char* out, uint32_t value) {
  memcpy(out, fmt::detail::digits2(value), 2);
  return out + 2;
}

inline idx_t WriteCivilDate(char* out, uint32_t year, uint32_t month,
                            uint32_t day) {
  WriteDigitPair(out, year / 100);
  WriteDigitPair(out + 2, year % 100);
  out[4] = '-';
  WriteDigitPair(out + 5, month);
  out[7] = '-';
  WriteDigitPair(out + 8, day);
  return 10;
}

inline idx_t FormatCivilDate(char* out, int32_t days) {
  const auto date = DaysToCivil(days);
  return WriteCivilDate(out, static_cast<uint32_t>(date.year), date.month,
                        date.day);
}

template<int64_t PER_DAY>
[[gnu::always_inline]] constexpr void SplitCivilDays(int64_t value,
                                                     int64_t& days,
                                                     int64_t& time) {
  days = value / PER_DAY - (value % PER_DAY < 0);
  time = static_cast<int64_t>(static_cast<uint64_t>(value) -
                              static_cast<uint64_t>(days) * PER_DAY);
}

template<int64_t PER_DAY>
[[gnu::always_inline]] constexpr void SplitCivilDays(int64_t value,
                                                     int64_t offset,
                                                     int64_t& days,
                                                     int64_t& time) {
  int64_t local = 0;
  if (__builtin_add_overflow(value, offset, &local)) [[unlikely]] {
    const int64_t day = value < 0 ? -1 : 1;
    SplitCivilDays<PER_DAY>(value - day * PER_DAY + offset, days, time);
    days += day;
    return;
  }
  SplitCivilDays<PER_DAY>(local, days, time);
}

//! A timestamp of a four-digit year as text, its fraction without trailing
//! zeros; 0 outside those years
template<uint32_t FRACTION_DIGITS>
idx_t FormatCivilTimestamp(char* out, int64_t days, uint64_t time) {
  constexpr uint64_t PER_SECOND = FRACTION_DIGITS == 9 ? 1000000000 : 1000000;
  if (days < CIVIL_FOUR_DIGIT_MIN_DAYS || days > CIVIL_FOUR_DIGIT_MAX_DAYS) {
    return 0;
  }
  FormatCivilDate(out, static_cast<int32_t>(days));
  out[10] = ' ';
  const auto seconds = static_cast<uint32_t>(time / PER_SECOND);
  auto fraction = time % PER_SECOND;
  WriteDigitPair(out + 11, seconds / 3600);
  out[13] = ':';
  WriteDigitPair(out + 14, seconds / 60 % 60);
  out[16] = ':';
  WriteDigitPair(out + 17, seconds % 60);
  if (fraction == 0) {
    return 19;
  }
  out[19] = '.';
  char* digits = out + 20;
  if constexpr (FRACTION_DIGITS == 9) {
    *digits++ = static_cast<char>('0' + fraction / 100000000);
    fraction %= 100000000;
    digits = WriteDigitPair(digits, static_cast<uint32_t>(fraction / 1000000));
    fraction %= 1000000;
  }
  WriteDigitPair(digits, static_cast<uint32_t>(fraction / 10000));
  WriteDigitPair(digits + 2, static_cast<uint32_t>(fraction / 100 % 100));
  WriteDigitPair(digits + 4, static_cast<uint32_t>(fraction % 100));
  idx_t size = 20 + FRACTION_DIGITS;
  while (out[size - 1] == '0') {
    --size;
  }
  return size;
}

template<int64_t PER_DAY>
[[gnu::always_inline]] inline idx_t FormatCivilInstant(char* out, int64_t value,
                                                       int64_t offset = 0) {
  int64_t days;
  int64_t time;
  SplitCivilDays<PER_DAY>(value, offset, days, time);
  return FormatCivilTimestamp<PER_DAY == CIVIL_NANOS_PER_DAY ? 9 : 6>(
    out, days, static_cast<uint64_t>(time));
}

}  // namespace duckdb
