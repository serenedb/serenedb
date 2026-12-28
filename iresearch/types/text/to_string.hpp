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

#include <absl/strings/str_cat.h>
#include <absl/strings/str_format.h>

#include <type_traits>
#include <vector>

#include "fmt/format.h"
#include "iresearch/types/decimal.hpp"
#include "iresearch/types/hugeint.hpp"
#include "iresearch/types/interval.hpp"
#include "iresearch/types/string_type.hpp"
#include "iresearch/types/text/civil_date.hpp"
#include "iresearch/types/text/number.hpp"
#include "iresearch/types/uhugeint.hpp"
#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/error/exception.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/utils/math/numeric_cast.hpp"
#include "iresearch/vector/string.hpp"
#include "iresearch/vector/vector.hpp"

namespace duckdb {

//! NumericHelper is a static class that holds helper functions for
//! integers/doubles
class NumericHelper {
 public:
  template<typename T>
  static int UnsignedLength(T value) {
    static_assert(std::is_integral<T>::value && sizeof(T) <= sizeof(uint64_t),
                  "UnsignedLength takes 64 bits");
    return static_cast<int>(NumberText::Digits(static_cast<uint64_t>(value)));
  }

  template<typename SIGNED, typename UNSIGNED>
  static int SignedLength(SIGNED value) {
    int sign = -(value < 0);
    UNSIGNED unsigned_value = UNSIGNED(value ^ sign) + UNSIGNED(-sign);
    return UnsignedLength(unsigned_value) - sign;
  }

  // Formats value in reverse and returns a pointer to the beginning.
  template<typename T>
  static char* FormatUnsigned(T value, char* ptr) {
    static_assert(std::is_integral<T>::value && sizeof(T) <= sizeof(uint64_t),
                  "FormatUnsigned takes 64 bits");
    const auto magnitude = static_cast<uint64_t>(value);
    const auto digits = NumberText::Digits(magnitude);
    ptr -= digits;
    NumberText::Portable::WriteUnsignedExact(magnitude, digits, ptr);
    return ptr;
  }

  template<typename T>
  static string_t FormatSigned(T value, StringHeap& heap) {
    return StringVector::WriteToHeap(
      heap.GetAllocator(), NumberText::SLACK, [&](char* buffer) {
        char* end;
        if constexpr (std::is_same<T, hugeint_t>::value) {
          end = NumberText::WriteSigned(value, buffer);
        } else if constexpr (std::is_same<T, uhugeint_t>::value) {
          end = NumberText::WriteUnsigned(value, buffer);
        } else if constexpr (std::is_signed<T>::value) {
          end = NumberText::WriteSigned(static_cast<int64_t>(value), buffer);
        } else {
          end = NumberText::WriteUnsigned(static_cast<uint64_t>(value), buffer);
        }
        return NumericCast<idx_t>(end - buffer);
      });
  }

  template<typename T>
  static std::string ToString(T value) {
    if constexpr (std::is_floating_point_v<T>) {
      return absl::StrFormat("%f", value);
    } else {
      return absl::StrCat(value);
    }
  }
};

template<>
std::string NumericHelper::ToString(hugeint_t value);

template<>
std::string NumericHelper::ToString(uhugeint_t value);

struct DateToStringCast {
  static idx_t YearLength(int32_t& year, idx_t& year_length, bool& add_bc) {
    // format is YYYY-MM-DD with optional (BC) at the end
    // regular length is 10
    idx_t length = 6;
    year_length = 4;
    add_bc = false;
    if (year <= 0) {
      // add (BC) suffix
      length += 5;
      year = -year + 1;
      add_bc = true;
    }

    // potentially add extra characters depending on length of year
    year_length += year >= 10000;
    year_length += year >= 100000;
    year_length += year >= 1000000;
    year_length += year >= 10000000;
    length += year_length;
    return length;
  }

  static void FormatComponent(char*& ptr, int32_t number) {
    ptr[0] = '-';
    memcpy(ptr + 1, fmt::detail::digits2(UnsafeNumericCast<size_t>(number)), 2);
    ptr += 3;
  }

  static void Format(char* data, int32_t year, int32_t month, int32_t day,
                     idx_t year_length, bool add_bc) {
    // now we write the string, first write the year
    auto endptr = data + year_length;
    endptr = NumericHelper::FormatUnsigned(year, endptr);
    // add optional leading zeros
    while (endptr > data) {
      *--endptr = '0';
    }
    // now write the month and day
    auto ptr = data + year_length;
    FormatComponent(ptr, month);
    FormatComponent(ptr, day);
    // optionally add BC to the end of the date
    if (add_bc) {
      memcpy(ptr, " (BC)", 5);  // NOLINT
    }
  }

  static constexpr idx_t MAX_LENGTH = 19;
  static idx_t Write(date_t date, char* data);
  static idx_t WriteFields(int32_t year, int32_t month, int32_t day,
                           char* data);
};

struct TimeToStringCast {
  static constexpr idx_t MAX_LENGTH = 15 + 6;
  static idx_t Write(dtime_t time, char* data);
  static idx_t Write(dtime_ns_t time, char* data);
};

struct TimeTzToStringCast {
  static constexpr idx_t MAX_LENGTH = TimeToStringCast::MAX_LENGTH + 9;
  static idx_t Write(dtime_tz_t value, char* data);
};

struct TimestampToStringCast {
  static constexpr idx_t MAX_LENGTH =
    DateToStringCast::MAX_LENGTH + 1 + TimeToStringCast::MAX_LENGTH + 3;
  static idx_t Write(timestamp_t timestamp, char* data);
  static idx_t Write(timestamp_ns_t timestamp, char* data);
};

struct IntervalToStringCast {
  static constexpr idx_t MAX_LENGTH = 70;

  static void FormatSignedNumber(int64_t value, char buffer[], idx_t& length) {
    int sign = -(value < 0);
    auto unsigned_value = NumericCast<uint64_t>((value ^ sign) - sign);
    length += NumericCast<idx_t>(
      NumericHelper::UnsignedLength<uint64_t>(unsigned_value) - sign);
    auto endptr = buffer + length;
    endptr = NumericHelper::FormatUnsigned<uint64_t>(unsigned_value, endptr);
    if (sign) {
      *--endptr = '-';
    }
  }

  static void FormatIntervalValue(int32_t value, char buffer[], idx_t& length,
                                  const char* name, idx_t name_len,
                                  bool& last_was_negative) {
    if (value == 0) {
      return;
    }
    if (length != 0) {
      // space if there is already something in the buffer
      buffer[length++] = ' ';
    }
    if (value > 0 && last_was_negative) {
      // PG marks the flip back to positive: "-2 years +4 days 05:01:03"
      buffer[length++] = '+';
    }
    last_was_negative = value < 0;
    FormatSignedNumber(value, buffer, length);
    // append the name together with a potential "s" (for plurals)
    memcpy(buffer + length, name, name_len);
    length += name_len;
    if (value != 1) {  // PG: only value==1 is singular, -1 is plural
      buffer[length++] = 's';
    }
  }

  //! Formats an interval to a buffer, the buffer should be >=70 characters
  //! years: 17 characters (max value: "-2147483647 years")
  //! months: 9 (max value: "12 months")
  //! days: 16 characters (max value: "-2147483647 days")
  //! time: 24 characters (max value: -2562047788:00:00.123456)
  //! spaces between all characters (+3 characters)
  //! Total: 70 characters
  //! Returns the length of the interval
  static idx_t Format(interval_t interval, char buffer[]) {
    idx_t length = 0;
    bool last_was_negative = false;
    if (interval.months != 0) {
      int32_t years = interval.months / 12;
      int32_t months = interval.months - years * 12;
      // format the years and months
      FormatIntervalValue(years, buffer, length, " year", 5, last_was_negative);
      FormatIntervalValue(months, buffer, length, " mon", 4, last_was_negative);
    }
    if (interval.days != 0) {
      // format the days
      FormatIntervalValue(interval.days, buffer, length, " day", 4,
                          last_was_negative);
    }
    if (interval.micros != 0) {
      if (length != 0) {
        // space if there is already something in the buffer
        buffer[length++] = ' ';
      }
      auto micros = static_cast<uint64_t>(interval.micros);
      if (interval.micros < 0) {
        buffer[length++] = '-';
        micros = 0 - micros;
      } else if (last_was_negative) {
        // PG-compatible: explicit '+' for mixed-sign intervals
        // (e.g. "-3 days +05:00:00"), on the field where the sign flips back
        buffer[length++] = '+';
      }
      const uint64_t hours = micros / Interval::MICROS_PER_HOUR;
      const auto digits = std::max<uint32_t>(NumberText::Digits(hours), 2);
      char* const text = buffer + length;
      length += digits - 2 +
                WriteCivilTime<6>(text + digits - 2,
                                  micros % Interval::MICROS_PER_HOUR);
      if (hours < 100) {
        WriteDigitPair(text, static_cast<uint32_t>(hours));
      } else {
        NumberText::Portable::WriteUnsignedExact(hours, digits, text);
      }
    } else if (length == 0) {
      // empty interval: default to 00:00:00
      memcpy(buffer, "00:00:00", 8);  // NOLINT
      return 8;
    }
    return length;
  }
};

}  // namespace duckdb
