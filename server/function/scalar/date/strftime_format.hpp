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

#include <absl/algorithm/container.h>

#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

<<<<<<< HEAD
#include "iresearch/utils/containers/small_vector.hpp"
=======
#include "iresearch/types/date.hpp"
#include "iresearch/types/string_heap.hpp"
#include "iresearch/types/string_type.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/error/query_location.hpp"
>>>>>>> origin/main
#include "server/function/scalar/date/civil_read.hpp"
#include "server/function/scalar/date/civil_write.hpp"
#include "server/function/scalar_function.hpp"

namespace duckdb {

enum class StrTimeSpecifier : uint8_t {
  ABBREVIATED_WEEKDAY_NAME =
    0,                    // %a - Abbreviated weekday name. (Sun, Mon, ...)
  FULL_WEEKDAY_NAME = 1,  // %A Full weekday name. (Sunday, Monday, ...)
  WEEKDAY_DECIMAL = 2,    // %w - Weekday as a decimal number. (0, 1, ..., 6)
  DAY_OF_MONTH_PADDED =
    3,  // %d - Day of the month as a zero-padded decimal. (01, 02, ..., 31)
  DAY_OF_MONTH =
    4,  // %-d - Day of the month as a decimal number. (1, 2, ..., 30)
  ABBREVIATED_MONTH_NAME =
    5,                  // %b - Abbreviated month name. (Jan, Feb, ..., Dec)
  FULL_MONTH_NAME = 6,  // %B - Full month name. (January, February, ...)
  MONTH_DECIMAL_PADDED =
    7,  // %m - Month as a zero-padded decimal number. (01, 02, ..., 12)
  MONTH_DECIMAL = 8,  // %-m - Month as a decimal number. (1, 2, ..., 12)
  YEAR_WITHOUT_CENTURY_PADDED =
    9,  // %y - Year without century as a zero-padded decimal number. (00, 01,
        // ..., 99)
  YEAR_WITHOUT_CENTURY =
    10,  // %-y - Year without century as a decimal number. (0, 1, ..., 99)
  YEAR_DECIMAL =
    11,  // %Y - Year with century as a decimal number. (2013, 2019 etc.)
  HOUR_24_PADDED = 12,  // %H - Hour (24-hour clock) as a zero-padded decimal
                        // number. (00, 01, ..., 23)
  HOUR_24_DECIMAL =
    13,  // %-H - Hour (24-hour clock) as a decimal number. (0, 1, ..., 23)
  HOUR_12_PADDED = 14,  // %I - Hour (12-hour clock) as a zero-padded decimal
                        // number. (01, 02, ..., 12)
  HOUR_12_DECIMAL =
    15,        // %-I - Hour (12-hour clock) as a decimal number. (1, 2, ... 12)
  AM_PM = 16,  // %p - Locale's AM or PM. (AM, PM)
  MINUTE_PADDED =
    17,  // %M - Minute as a zero-padded decimal number. (00, 01, ..., 59)
  MINUTE_DECIMAL = 18,  // %-M - Minute as a decimal number. (0, 1, ..., 59)
  SECOND_PADDED =
    19,  // %S - Second as a zero-padded decimal number. (00, 01, ..., 59)
  SECOND_DECIMAL = 20,      // %-S - Second as a decimal number. (0, 1, ..., 59)
  MICROSECOND_PADDED = 21,  // %f - Microsecond as a decimal number, zero-padded
                            // on the left. (000000 - 999999)
  MILLISECOND_PADDED = 22,  // %g - Millisecond as a decimal number, zero-padded
                            // on the left. (000 - 999)
  UTC_OFFSET = 23,          // %z - UTC offset in the form +HHMM or -HHMM. ( )
  TZ_NAME = 24,             // %Z - Time zone name. ( )
  DAY_OF_YEAR_PADDED = 25,  // %j - Day of the year as a zero-padded decimal
                            // number. (001, 002, ..., 366)
  DAY_OF_YEAR_DECIMAL =
    26,  // %-j - Day of the year as a decimal number. (1, 2, ..., 366)
  WEEK_NUMBER_PADDED_SUN_FIRST =
    27,  // %U - Week number of the year (Sunday as the first day of the week).
         // All days in a new year preceding the first Sunday are considered to
         // be in week 0. (00, 01, ..., 53)
  WEEK_NUMBER_PADDED_MON_FIRST =
    28,  // %W - Week number of the year (Monday as the first day of the week).
         // All days in a new year preceding the first Monday are considered to
         // be in week 0. (00, 01, ..., 53)
  LOCALE_APPROPRIATE_DATE_AND_TIME =
    29,  // %c - Locale's appropriate date and time representation. (Mon Sep 30
         // 07:06:05 2013)
  LOCALE_APPROPRIATE_DATE =
    30,  // %x - Locale's appropriate date representation. (09/30/13)
  LOCALE_APPROPRIATE_TIME =
    31,  // %X - Locale's appropriate time representation. (07:06:05)
  NANOSECOND_PADDED = 32,  // %n - Nanosecond as a decimal number, zero-padded
                           // on the left. (000000000 - 999999999)
  // Python 3.6 ISO directives
  // https://docs.python.org/3/library/datetime.html#strftime-and-strptime-format-codes
  YEAR_ISO = 33,  // %G - ISO 8601 year with century representing the year that
                  // contains the greater part of the ISO week
  WEEKDAY_ISO =
    34,  // %u - ISO 8601 weekday as a decimal number where 1 is Monday (1..7)
  WEEK_NUMBER_ISO =
    35,  // %V - ISO 8601 week as a decimal number with Monday as the first day
         // of the week. Week 01 is the week containing Jan 4. (01..53)
};

struct StrTimeFormat {
 public:
  virtual ~StrTimeFormat() = default;

  static std::string ParseFormatSpecifier(std::string_view format_string,
                                          StrTimeFormat& format);
  static void ParseOrThrow(std::string_view format_string,
                           StrTimeFormat& format, QueryLocation location = {});

  bool HasFormatSpecifier(StrTimeSpecifier s) const {
    return absl::c_linear_search(specifiers, s);
  }
  //! If the string format is empty
  bool Empty() const { return format_specifier.empty(); }

  //! The full format specifier, for error messages
  std::string format_specifier;
  //! The format specifiers
  irs::containers::SmallVector<StrTimeSpecifier, 16> specifiers;
  //! The literals that appear in between the format specifiers
  //! The following must hold: literals.size() = specifiers.size() + 1
  //! Format is literals[0], specifiers[0], literals[1], ..., specifiers[n - 1],
  //! literals[n]
  std::vector<std::string> literals;
  //! The constant size that appears in the format string
  idx_t constant_size = 0;

 protected:
  //! The max numeric width of the specifier (if it is parsed as a number), or
  //! -1 if it is not a number
  std::vector<int> numeric_width;

  virtual void AddFormatSpecifier(StrTimeSpecifier specifier);
  virtual void Finish() {}

<<<<<<< HEAD
 private:
  static std::string AppendFormat(std::string_view format_string,
                                  StrTimeFormat& format);
=======
struct StrfTimeParts {
  int32_t year = 0;
  int32_t month = 0;
  int32_t day = 0;
  int32_t hour = 0;
  int32_t minute = 0;
  int32_t second = 0;
  int32_t nanos = 0;
  int32_t utc_offset = 0;
  int32_t iso_weekday = 0;
  int32_t day_of_year = 0;
  int32_t iso_week = 0;
  int32_t iso_year = 0;
};

struct StrfTimeFormat
  : public StrTimeFormat {  // NOLINT: work-around bug in clang-tidy
  IRS_FORCE_INLINE string_t FormatRow(const StrfTimeParts& parts,
                                      std::string_view tz_name,
                                      StringHeap& heap) const {
    string_t target = heap.EmptyString(GetLength(parts, tz_name));
    WriteRow(parts, tz_name, target.GetDataWriteable());
    target.Finalize();
    return target;
  }
  string_t FormatRow(date_t date, dtime_t time, int32_t nanos, int32_t offset,
                     std::string_view tz_name, StringHeap& heap) const;

  static std::string Format(timestamp_t timestamp, const std::string& format);

  std::optional<irs::civil::WritePlan> MakePlan(int32_t offset,
                                                std::string_view tz_name) const;
  void KeepPlan();

  void ConvertDateVector(const Vector& input, Vector& result) const;
  void ConvertTimestampVector(const Vector& input, Vector& result) const;
  void ConvertTimestampNSVector(const Vector& input, Vector& result) const;

 protected:
  //! The variable-length specifiers. To determine total string size, these need
  //! to be checked.
  std::vector<StrTimeSpecifier> var_length_specifiers;
  bool uses_weekday = false;
  bool uses_day_of_year = false;
  bool uses_iso_week = false;

 protected:
  void AddFormatSpecifier(std::string preceding_literal,
                          StrTimeSpecifier specifier) override;
  StrfTimeParts PartsOf(date_t date, dtime_t time, int32_t nanos,
                        int32_t offset) const;
  template<typename T>
  StrfTimeParts PartsOf(T input) const;
  static idx_t GetSpecifierLength(StrTimeSpecifier specifier,
                                  const StrfTimeParts& parts,
                                  std::string_view tz_name);
  idx_t GetLength(const StrfTimeParts& parts, std::string_view tz_name) const;
  void WriteRow(const StrfTimeParts& parts, std::string_view tz_name,
                char* target) const;

  template<typename T>
  void ConvertVector(const Vector& input, Vector& result) const;

  char* WriteString(char* target, const string_t& str) const;
  char* Write2(char* target, uint8_t value) const;
  char* WritePadded2(char* target, uint32_t value) const;
  char* WritePadded3(char* target, uint32_t value) const;
  char* WritePadded(char* target, uint32_t value, size_t padding) const;
  char* WriteYear(char* target, int32_t year) const;
  char* WriteSpecifier(StrTimeSpecifier specifier, const StrfTimeParts& parts,
                       std::string_view tz_name, char* target) const;
  bool AddToPlan(irs::civil::WritePlanner& planner, StrTimeSpecifier specifier,
                 int32_t offset, std::string_view tz_name) const;

 private:
  std::shared_ptr<const irs::civil::WritePlan> plan;
>>>>>>> origin/main
};

struct StrpTimeFormat
  : public StrTimeFormat {  // NOLINT: work-around bug in clang-tidy
 public:
  StrpTimeFormat() {}

  //! Type-safe parsing argument
  struct ParseResult {
    int32_t data[8];  // year, month, day, hour, min, sec, ns, offset
    std::string tz;
    std::string_view error_message;
    std::string_view expected;
    optional_idx error_position;

    bool is_special;
    date_t special;

    int32_t GetMicros() const;

    date_t ToDate();
    dtime_t ToTime();
    int64_t ToTimeNS();
    timestamp_t ToTimestamp();
    timestamp_ns_t ToTimestampNS();

    bool TryTo(date_t& result);
    bool TryTo(timestamp_t& result);
    bool TryTo(timestamp_ns_t& result);

    std::string FormatError(std::string_view input,
                            std::string_view format_specifier) const;
  };

 public:
  bool operator==(const StrpTimeFormat& other) const {
    return format_specifier == other.format_specifier;
  }

  bool Parse(string_t str, ParseResult& result, bool strict = false) const;

  bool Parse(const char* data, size_t size, ParseResult& result,
             bool strict = false) const;

  bool TryParse(std::string_view text, date_t& result,
                std::string* error_message = nullptr) const;
  bool TryParse(std::string_view text, timestamp_t& result,
                std::string* error_message = nullptr) const;
  bool TryParse(std::string_view text, timestamp_ns_t& result,
                std::string* error_message = nullptr) const;

  const irs::civil::PlansBySize& Plans() const { return plans; }

 protected:
  static std::string FormatStrpTimeError(std::string_view input,
                                         optional_idx position);
  void AddFormatSpecifier(StrTimeSpecifier specifier) override;
  int NumericSpecifierWidth(StrTimeSpecifier specifier);
  int32_t TryParseCollection(const char* data, idx_t& pos, idx_t size,
                             const string_t collection[],
                             idx_t collection_count) const;
  void Finish() final;

 private:
  template<typename T>
  bool TryParseAs(std::string_view text, T& result, std::string_view type,
                  std::string* error_message) const;

  irs::civil::PlansBySize plans;
};

}  // namespace duckdb
