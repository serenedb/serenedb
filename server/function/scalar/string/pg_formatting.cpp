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

#include "server/function/scalar/string/pg_formatting.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_format.h>
#include <fast_float/fast_float.h>

#include <algorithm>
#include <array>
#include <cmath>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <limits>
#include <numeric>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <system_error>
#include <type_traits>
#include <utility>
#include <vector>

#include "iresearch/types/date.hpp"
#include "iresearch/types/decimal.hpp"
#include "iresearch/types/hugeint.hpp"
#include "iresearch/types/interval.hpp"
#include "iresearch/types/operator/date_trunc.hpp"
#include "iresearch/types/text/number.hpp"
#include "iresearch/types/time.hpp"
#include "iresearch/types/time_zone_names.hpp"
#include "iresearch/types/timestamp.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/icu/datetime/zone_lut_cache.hpp"
#include "iresearch/utils/icu/utf8_utils.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/executor/binary.hpp"
#include "iresearch/vector/executor/unary.hpp"
#include "server/catalog/types/logical.hpp"
#include "server/execution/dml/insert_limits.hpp"
#include "server/execution/expression/state.hpp"
#include "server/function/binder.hpp"
#include "server/function/builtin/loader.hpp"
#include "server/function/scalar/date/civil_rows.hpp"
#include "server/function/scalar/timestamptz/date_func.hpp"
#include "server/function/scalar_function.hpp"
#include "server/planner/expression/cast.hpp"

namespace sdb::connector {
namespace {

namespace civil = irs::civil;

constexpr size_t kDchMaxItemSize = 32;
constexpr int32_t kNumMaxItemSize = 8;
constexpr int32_t kMaxRomanLength = 15;
constexpr int32_t kHoursPerDay = 24;
constexpr int32_t kMonthsPerYear = 12;
constexpr int32_t kDaysPerMonth = 30;
constexpr int32_t kMinsPerHour = 60;
constexpr int32_t kSecsPerMinute = 60;
constexpr int32_t kSecsPerHour = 3600;
constexpr int32_t kMaxTzDispHour = 15;
constexpr int64_t kUsecsPerSec = 1'000'000;
constexpr int64_t kUsecsPerMinute = 60 * kUsecsPerSec;
constexpr int64_t kUsecsPerHour = 60 * kUsecsPerMinute;
constexpr int64_t kUsecsPerDay = 24 * kUsecsPerHour;
constexpr int32_t kUnixEpochJulianDay = 2440588;
constexpr int32_t kPostgresEpochJulianDay = 2451545;
constexpr int32_t kDateEndJulianDay = 2147483494;
constexpr int64_t kPostgresEpochUsecs =
  int64_t{kPostgresEpochJulianDay - kUnixEpochJulianDay} * kUsecsPerDay;
constexpr int64_t kMinTimestampUsecs =
  int64_t{-kUnixEpochJulianDay} * kUsecsPerDay;
constexpr int32_t kMaxTimestampPrecision = 6;
constexpr int32_t kKeywordIndexSize = '~' - ' ';
constexpr size_t kZoneTokenMaxLength = 10;
constexpr uint8_t kNumericWidth = duckdb::Decimal::MAX_WIDTH_DECIMAL;
constexpr uint8_t kNumericDefaultScale = 3;
constexpr int32_t kNumericMinSignificantDigits = 16;
constexpr size_t kCommaYearDigits = 3;
constexpr int64_t kBeyondInt32 = int64_t{1} << 32;
constexpr fast_float::parse_options kSignedInteger{
  fast_float::chars_format::allow_leading_plus};

constexpr std::string_view kMonthsFull[] = {
  "January", "February", "March",     "April",   "May",      "June",
  "July",    "August",   "September", "October", "November", "December",
};
constexpr std::string_view kMonthsShort[] = {
  "Jan", "Feb", "Mar", "Apr", "May", "Jun",
  "Jul", "Aug", "Sep", "Oct", "Nov", "Dec",
};
constexpr std::string_view kDaysFull[] = {
  "Sunday", "Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday",
};
constexpr std::string_view kDaysShort[] = {
  "Sun", "Mon", "Tue", "Wed", "Thu", "Fri", "Sat",
};
constexpr std::string_view kRomanMonthsUpper[] = {
  "XII", "XI", "X", "IX", "VIII", "VII", "VI", "V", "IV", "III", "II", "I",
};
constexpr std::string_view kRomanMonthsLower[] = {
  "xii", "xi", "x", "ix", "viii", "vii", "vi", "v", "iv", "iii", "ii", "i",
};
constexpr std::string_view kMeridiemShort[] = {"am", "pm", "AM", "PM"};
constexpr std::string_view kMeridiemLong[] = {"a.m.", "p.m.", "A.M.", "P.M."};
constexpr std::string_view kEraShort[] = {"ad", "bc", "AD", "BC"};
constexpr std::string_view kEraLong[] = {"a.d.", "b.c.", "A.D.", "B.C."};
constexpr std::string_view kRomanOnes[] = {
  "I", "II", "III", "IV", "V", "VI", "VII", "VIII", "IX",
};
constexpr std::string_view kRomanTens[] = {
  "X", "XX", "XXX", "XL", "L", "LX", "LXX", "LXXX", "XC",
};
constexpr std::string_view kRomanHundreds[] = {
  "C", "CC", "CCC", "CD", "D", "DC", "DCC", "DCCC", "CM",
};
constexpr std::string_view kUtcZoneIds[] = {
  "UTC",       "Etc/UTC",       "UCT",  "Etc/UCT",
  "Universal", "Etc/Universal", "Zulu", "Etc/Zulu",
};
constexpr std::string_view kGmtZoneIds[] = {
  "GMT",       "Etc/GMT", "GMT0",      "Etc/GMT0",  "GMT+0",
  "Etc/GMT+0", "GMT-0",   "Etc/GMT-0", "Greenwich", "Etc/Greenwich",
};
constexpr std::array<int64_t, kMaxTimestampPrecision + 1> kTimestampScales = {
  1000000, 100000, 10000, 1000, 100, 10, 1,
};
constexpr std::array<int64_t, kMaxTimestampPrecision + 1> kTimestampOffsets = {
  500000, 50000, 5000, 500, 50, 5, 0,
};

int32_t DateToJulian(int32_t year, int32_t month, int32_t day) {
  int64_t shifted_year = year;
  int64_t shifted_month = month;
  if (month > 2) {
    shifted_month += 1;
    shifted_year += 4800;
  } else {
    shifted_month += 13;
    shifted_year += 4799;
  }
  const int64_t century = shifted_year / 100;
  const int64_t julian = shifted_year * 365 - 32167 + shifted_year / 4 -
                         century + century / 4 + 7834 * shifted_month / 256 +
                         day;
  return static_cast<int32_t>(julian);
}

void JulianToDate(int32_t julian_day, int32_t& year, int32_t& month,
                  int32_t& day) {
  auto julian = static_cast<uint32_t>(julian_day);
  julian += 32044;
  uint32_t quad = julian / 146097;
  const uint32_t extra = (julian - quad * 146097) * 4 + 3;
  julian += 60 + quad * 3 + extra / 146097;
  quad = julian / 1461;
  julian -= quad * 1461;
  auto y = static_cast<int32_t>(julian * 4 / 1461);
  julian = (y != 0 ? (julian + 305) % 365 : (julian + 306) % 366) + 123;
  y += static_cast<int32_t>(quad * 4);
  year = y - 4800;
  quad = julian * 2141 / 65536;
  day = static_cast<int32_t>(julian - 7834 * quad / 256);
  month = static_cast<int32_t>((quad + 10) % kMonthsPerYear + 1);
}

int32_t JulianToWeekday(int32_t julian_day) {
  julian_day += 1;
  julian_day %= 7;
  if (julian_day < 0) {
    julian_day += 7;
  }
  return julian_day;
}

int32_t IsoWeekToJulian(int32_t year, int32_t week) {
  const int32_t day4 = DateToJulian(year, 1, 4);
  const int32_t day0 = JulianToWeekday(day4 - 1);
  return static_cast<int32_t>((int64_t{week} - 1) * 7 + day4 - day0);
}

void IsoWeekDateToDate(int32_t week, int32_t weekday, int32_t& year,
                       int32_t& month, int32_t& day) {
  const int64_t julian_day =
    int64_t{IsoWeekToJulian(year, week)} + (weekday > 1 ? weekday - 2 : 6);
  JulianToDate(static_cast<int32_t>(julian_day), year, month, day);
}

int32_t WrappingNegate(int32_t value) {
  return static_cast<int32_t>(0U - static_cast<uint32_t>(value));
}

struct IsoWeek {
  int32_t year;
  int32_t week;
};

IsoWeek DateToIsoWeek(int32_t year, int32_t month, int32_t day) {
  const int32_t day_number = DateToJulian(year, month, day);
  int32_t start = IsoWeekToJulian(year, 1);
  if (day_number < start) {
    start = IsoWeekToJulian(--year, 1);
  }
  int32_t week = (day_number - start) / 7 + 1;
  if (week >= 52) {
    if (const int32_t next = IsoWeekToJulian(year + 1, 1); day_number >= next) {
      ++year;
      week = (day_number - next) / 7 + 1;
    }
  }
  return {year, week};
}

int32_t DateToIsoYearDay(int32_t year, int32_t month, int32_t day) {
  return DateToJulian(year, month, day) -
         IsoWeekToJulian(DateToIsoWeek(year, month, day).year, 1) + 1;
}

bool IsValidJulian(int32_t year, int32_t month) {
  return (year > -4713 || (year == -4713 && month >= 11)) &&
         (year < 5874898 || (year == 5874898 && month < 6));
}

size_t CharLength(std::string_view str) {
  return std::min<size_t>(irs::utf8_utils::LengthFromChar8<1>(
                            static_cast<irs::byte_type>(str.front())),
                          str.size());
}

size_t CharLength(const char* str) {
  const auto length =
    irs::utf8_utils::LengthFromChar8<1>(static_cast<irs::byte_type>(*str));
  size_t i = 1;
  while (i < length && str[i] != '\0') {
    ++i;
  }
  return i;
}

bool IsSeparatorChar(char c) {
  return c > 0x20 && c < 0x7f && !absl::ascii_isalnum(c);
}

enum class NodeType : uint8_t {
  kAction,
  kChar,
  kSeparator,
  kSpace,
};

enum class DateMode : uint8_t {
  kNone,
  kGregorian,
  kIsoWeek,
};

enum class SuffixType : uint8_t {
  kPrefix,
  kPostfix,
};

constexpr uint8_t kSuffixFillMode = 0x01;
constexpr uint8_t kSuffixOrdinalUpper = 0x02;
constexpr uint8_t kSuffixOrdinalLower = 0x04;
constexpr uint8_t kSuffixSpell = 0x08;
constexpr uint8_t kSuffixTranslate = 0x10;

struct KeySuffix {
  std::string_view name;
  uint8_t id;
  SuffixType type;
};

constexpr KeySuffix kDchSuffixes[] = {
  {"FM", kSuffixFillMode, SuffixType::kPrefix},
  {"fm", kSuffixFillMode, SuffixType::kPrefix},
  {"TM", kSuffixTranslate, SuffixType::kPrefix},
  {"tm", kSuffixTranslate, SuffixType::kPrefix},
  {"TH", kSuffixOrdinalUpper, SuffixType::kPostfix},
  {"th", kSuffixOrdinalLower, SuffixType::kPostfix},
  {"SP", kSuffixSpell, SuffixType::kPostfix},
};

enum class DchKey : uint8_t {
  kAdPeriods,
  kAmPeriods,
  kAd,
  kAm,
  kBcPeriods,
  kBc,
  kCc,
  kDayUpper,
  kDdd,
  kDd,
  kDyUpper,
  kDayCapitalized,
  kDyCapitalized,
  kD,
  kFf1,
  kFf2,
  kFf3,
  kFf4,
  kFf5,
  kFf6,
  kFx,
  kHh24,
  kHh12,
  kHh,
  kIddd,
  kId,
  kIw,
  kIyyy,
  kIyy,
  kIy,
  kI,
  kJ,
  kMi,
  kMm,
  kMonthUpper,
  kMonUpper,
  kMs,
  kMonthCapitalized,
  kMonCapitalized,
  kOf,
  kPmPeriods,
  kPm,
  kQ,
  kRmUpper,
  kSsss,
  kSs,
  kTzh,
  kTzm,
  kTzUpper,
  kUs,
  kWw,
  kW,
  kYCommaYyy,
  kYyyy,
  kYyy,
  kYy,
  kY,
  kAdPeriodsLower,
  kAmPeriodsLower,
  kAdLower,
  kAmLower,
  kBcPeriodsLower,
  kBcLower,
  kDayLower,
  kDyLower,
  kMonthLower,
  kMonLower,
  kPmPeriodsLower,
  kPmLower,
  kRmLower,
  kTzLower,
};

struct DchKeyword {
  std::string_view name;
  DchKey id;
  bool is_digit;
  DateMode date_mode;
};

constexpr DchKeyword kDchKeywords[] = {
  {"A.D.", DchKey::kAdPeriods, false, DateMode::kNone},
  {"A.M.", DchKey::kAmPeriods, false, DateMode::kNone},
  {"AD", DchKey::kAd, false, DateMode::kNone},
  {"AM", DchKey::kAm, false, DateMode::kNone},
  {"B.C.", DchKey::kBcPeriods, false, DateMode::kNone},
  {"BC", DchKey::kBc, false, DateMode::kNone},
  {"CC", DchKey::kCc, true, DateMode::kNone},
  {"DAY", DchKey::kDayUpper, false, DateMode::kNone},
  {"DDD", DchKey::kDdd, true, DateMode::kGregorian},
  {"DD", DchKey::kDd, true, DateMode::kGregorian},
  {"DY", DchKey::kDyUpper, false, DateMode::kNone},
  {"Day", DchKey::kDayCapitalized, false, DateMode::kNone},
  {"Dy", DchKey::kDyCapitalized, false, DateMode::kNone},
  {"D", DchKey::kD, true, DateMode::kGregorian},
  {"FF1", DchKey::kFf1, true, DateMode::kNone},
  {"FF2", DchKey::kFf2, true, DateMode::kNone},
  {"FF3", DchKey::kFf3, true, DateMode::kNone},
  {"FF4", DchKey::kFf4, true, DateMode::kNone},
  {"FF5", DchKey::kFf5, true, DateMode::kNone},
  {"FF6", DchKey::kFf6, true, DateMode::kNone},
  {"FX", DchKey::kFx, false, DateMode::kNone},
  {"HH24", DchKey::kHh24, true, DateMode::kNone},
  {"HH12", DchKey::kHh12, true, DateMode::kNone},
  {"HH", DchKey::kHh, true, DateMode::kNone},
  {"IDDD", DchKey::kIddd, true, DateMode::kIsoWeek},
  {"ID", DchKey::kId, true, DateMode::kIsoWeek},
  {"IW", DchKey::kIw, true, DateMode::kIsoWeek},
  {"IYYY", DchKey::kIyyy, true, DateMode::kIsoWeek},
  {"IYY", DchKey::kIyy, true, DateMode::kIsoWeek},
  {"IY", DchKey::kIy, true, DateMode::kIsoWeek},
  {"I", DchKey::kI, true, DateMode::kIsoWeek},
  {"J", DchKey::kJ, true, DateMode::kNone},
  {"MI", DchKey::kMi, true, DateMode::kNone},
  {"MM", DchKey::kMm, true, DateMode::kGregorian},
  {"MONTH", DchKey::kMonthUpper, false, DateMode::kGregorian},
  {"MON", DchKey::kMonUpper, false, DateMode::kGregorian},
  {"MS", DchKey::kMs, true, DateMode::kNone},
  {"Month", DchKey::kMonthCapitalized, false, DateMode::kGregorian},
  {"Mon", DchKey::kMonCapitalized, false, DateMode::kGregorian},
  {"OF", DchKey::kOf, false, DateMode::kNone},
  {"P.M.", DchKey::kPmPeriods, false, DateMode::kNone},
  {"PM", DchKey::kPm, false, DateMode::kNone},
  {"Q", DchKey::kQ, true, DateMode::kNone},
  {"RM", DchKey::kRmUpper, false, DateMode::kGregorian},
  {"SSSSS", DchKey::kSsss, true, DateMode::kNone},
  {"SSSS", DchKey::kSsss, true, DateMode::kNone},
  {"SS", DchKey::kSs, true, DateMode::kNone},
  {"TZH", DchKey::kTzh, false, DateMode::kNone},
  {"TZM", DchKey::kTzm, true, DateMode::kNone},
  {"TZ", DchKey::kTzUpper, false, DateMode::kNone},
  {"US", DchKey::kUs, true, DateMode::kNone},
  {"WW", DchKey::kWw, true, DateMode::kGregorian},
  {"W", DchKey::kW, true, DateMode::kGregorian},
  {"Y,YYY", DchKey::kYCommaYyy, true, DateMode::kGregorian},
  {"YYYY", DchKey::kYyyy, true, DateMode::kGregorian},
  {"YYY", DchKey::kYyy, true, DateMode::kGregorian},
  {"YY", DchKey::kYy, true, DateMode::kGregorian},
  {"Y", DchKey::kY, true, DateMode::kGregorian},
  {"a.d.", DchKey::kAdPeriodsLower, false, DateMode::kNone},
  {"a.m.", DchKey::kAmPeriodsLower, false, DateMode::kNone},
  {"ad", DchKey::kAdLower, false, DateMode::kNone},
  {"am", DchKey::kAmLower, false, DateMode::kNone},
  {"b.c.", DchKey::kBcPeriodsLower, false, DateMode::kNone},
  {"bc", DchKey::kBcLower, false, DateMode::kNone},
  {"cc", DchKey::kCc, true, DateMode::kNone},
  {"day", DchKey::kDayLower, false, DateMode::kNone},
  {"ddd", DchKey::kDdd, true, DateMode::kGregorian},
  {"dd", DchKey::kDd, true, DateMode::kGregorian},
  {"dy", DchKey::kDyLower, false, DateMode::kNone},
  {"d", DchKey::kD, true, DateMode::kGregorian},
  {"ff1", DchKey::kFf1, true, DateMode::kNone},
  {"ff2", DchKey::kFf2, true, DateMode::kNone},
  {"ff3", DchKey::kFf3, true, DateMode::kNone},
  {"ff4", DchKey::kFf4, true, DateMode::kNone},
  {"ff5", DchKey::kFf5, true, DateMode::kNone},
  {"ff6", DchKey::kFf6, true, DateMode::kNone},
  {"fx", DchKey::kFx, false, DateMode::kNone},
  {"hh24", DchKey::kHh24, true, DateMode::kNone},
  {"hh12", DchKey::kHh12, true, DateMode::kNone},
  {"hh", DchKey::kHh, true, DateMode::kNone},
  {"iddd", DchKey::kIddd, true, DateMode::kIsoWeek},
  {"id", DchKey::kId, true, DateMode::kIsoWeek},
  {"iw", DchKey::kIw, true, DateMode::kIsoWeek},
  {"iyyy", DchKey::kIyyy, true, DateMode::kIsoWeek},
  {"iyy", DchKey::kIyy, true, DateMode::kIsoWeek},
  {"iy", DchKey::kIy, true, DateMode::kIsoWeek},
  {"i", DchKey::kI, true, DateMode::kIsoWeek},
  {"j", DchKey::kJ, true, DateMode::kNone},
  {"mi", DchKey::kMi, true, DateMode::kNone},
  {"mm", DchKey::kMm, true, DateMode::kGregorian},
  {"month", DchKey::kMonthLower, false, DateMode::kGregorian},
  {"mon", DchKey::kMonLower, false, DateMode::kGregorian},
  {"ms", DchKey::kMs, true, DateMode::kNone},
  {"of", DchKey::kOf, false, DateMode::kNone},
  {"p.m.", DchKey::kPmPeriodsLower, false, DateMode::kNone},
  {"pm", DchKey::kPmLower, false, DateMode::kNone},
  {"q", DchKey::kQ, true, DateMode::kNone},
  {"rm", DchKey::kRmLower, false, DateMode::kGregorian},
  {"sssss", DchKey::kSsss, true, DateMode::kNone},
  {"ssss", DchKey::kSsss, true, DateMode::kNone},
  {"ss", DchKey::kSs, true, DateMode::kNone},
  {"tzh", DchKey::kTzh, false, DateMode::kNone},
  {"tzm", DchKey::kTzm, true, DateMode::kNone},
  {"tz", DchKey::kTzLower, false, DateMode::kNone},
  {"us", DchKey::kUs, true, DateMode::kNone},
  {"ww", DchKey::kWw, true, DateMode::kGregorian},
  {"w", DchKey::kW, true, DateMode::kGregorian},
  {"y,yyy", DchKey::kYCommaYyy, true, DateMode::kGregorian},
  {"yyyy", DchKey::kYyyy, true, DateMode::kGregorian},
  {"yyy", DchKey::kYyy, true, DateMode::kGregorian},
  {"yy", DchKey::kYy, true, DateMode::kGregorian},
  {"y", DchKey::kY, true, DateMode::kGregorian},
};

enum class NumKey : uint8_t {
  kComma,
  kDecimalPoint,
  kZero,
  kNine,
  kBlank,
  kIsoCurrency,
  kLocaleDecimal,
  kEeee,
  kFillMode,
  kGroupSeparator,
  kCurrency,
  kMinus,
  kPlus,
  kAngleBrackets,
  kRomanUpper,
  kPlusMinus,
  kSpell,
  kLocaleSign,
  kOrdinalUpper,
  kMultiplier,
  kRomanLower,
  kOrdinalLower,
};

struct NumKeyword {
  std::string_view name;
  NumKey id;
};

constexpr NumKeyword kNumKeywords[] = {
  {",", NumKey::kComma},         {".", NumKey::kDecimalPoint},
  {"0", NumKey::kZero},          {"9", NumKey::kNine},
  {"B", NumKey::kBlank},         {"C", NumKey::kIsoCurrency},
  {"D", NumKey::kLocaleDecimal}, {"EEEE", NumKey::kEeee},
  {"FM", NumKey::kFillMode},     {"G", NumKey::kGroupSeparator},
  {"L", NumKey::kCurrency},      {"MI", NumKey::kMinus},
  {"PL", NumKey::kPlus},         {"PR", NumKey::kAngleBrackets},
  {"RN", NumKey::kRomanUpper},   {"SG", NumKey::kPlusMinus},
  {"SP", NumKey::kSpell},        {"S", NumKey::kLocaleSign},
  {"TH", NumKey::kOrdinalUpper}, {"V", NumKey::kMultiplier},
  {"b", NumKey::kBlank},         {"c", NumKey::kIsoCurrency},
  {"d", NumKey::kLocaleDecimal}, {"eeee", NumKey::kEeee},
  {"fm", NumKey::kFillMode},     {"g", NumKey::kGroupSeparator},
  {"l", NumKey::kCurrency},      {"mi", NumKey::kMinus},
  {"pl", NumKey::kPlus},         {"pr", NumKey::kAngleBrackets},
  {"rn", NumKey::kRomanLower},   {"sg", NumKey::kPlusMinus},
  {"sp", NumKey::kSpell},        {"s", NumKey::kLocaleSign},
  {"th", NumKey::kOrdinalLower}, {"v", NumKey::kMultiplier},
};

struct KeywordRange {
  uint16_t begin = 0;
  uint16_t end = 0;
};

using KeywordIndex = std::array<KeywordRange, kKeywordIndexSize>;

template<typename Keyword, size_t N>
consteval KeywordIndex BuildKeywordIndex(const Keyword (&keywords)[N]) {
  KeywordIndex index;
  for (size_t i = 0; i < N; ++i) {
    auto& range =
      index[static_cast<unsigned char>(keywords[i].name.front()) - ' '];
    if (range.begin == range.end) {
      range.begin = static_cast<uint16_t>(i);
    }
    range.end = static_cast<uint16_t>(i + 1);
  }
  return index;
}

constexpr KeywordIndex kDchIndex = BuildKeywordIndex(kDchKeywords);
constexpr KeywordIndex kNumIndex = BuildKeywordIndex(kNumKeywords);

template<typename Keyword, size_t N>
const Keyword* SearchKeyword(std::string_view str, const Keyword (&keywords)[N],
                             const KeywordIndex& index) {
  const auto c = static_cast<unsigned char>(str.front());
  if (c <= ' ' || c >= '~') {
    return nullptr;
  }
  const auto [begin, end] = index[c - ' '];
  for (auto i = begin; i < end; ++i) {
    if (str.starts_with(keywords[i].name)) {
      return &keywords[i];
    }
  }
  return nullptr;
}

const KeySuffix* SearchSuffix(std::string_view str, SuffixType type) {
  const auto* it = absl::c_find_if(kDchSuffixes, [&](const KeySuffix& s) {
    return s.type == type && str.starts_with(s.name);
  });
  return it == std::end(kDchSuffixes) ? nullptr : it;
}

template<typename Keyword>
struct FormatNode {
  NodeType type;
  uint8_t suffix;
  uint8_t length;
  bool any_width = false;
  std::array<char, 4> chars;
  const Keyword* key;

  std::string_view Character() const { return {chars.data(), length}; }
};

using DchNode = FormatNode<DchKeyword>;
using NumNode = FormatNode<NumKeyword>;

template<typename Keyword>
FormatNode<Keyword> MakeCharNode(NodeType type, std::string_view str) {
  FormatNode<Keyword> node{
    .type = type,
    .suffix = 0,
    .length = static_cast<uint8_t>(str.size()),
    .chars = {},
    .key = nullptr,
  };
  absl::c_copy(str, node.chars.begin());
  return node;
}

constexpr int32_t kNumDecimal = 1 << 0;
constexpr int32_t kNumZero = 1 << 1;
constexpr int32_t kNumBlank = 1 << 2;
constexpr int32_t kNumFillMode = 1 << 3;
constexpr int32_t kNumLocaleSign = 1 << 4;
constexpr int32_t kNumBracket = 1 << 5;
constexpr int32_t kNumMinus = 1 << 6;
constexpr int32_t kNumPlus = 1 << 7;
constexpr int32_t kNumRoman = 1 << 8;
constexpr int32_t kNumMulti = 1 << 9;
constexpr int32_t kNumEeee = 1 << 10;

enum class LocaleSign : uint8_t {
  kNone,
  kPre,
  kPost,
};

struct NumDesc {
  int32_t pre = 0;
  int32_t post = 0;
  int32_t flag = 0;
  int32_t pre_lsign_num = 0;
  int32_t multi = 0;
  int32_t zero_start = 0;
  int32_t zero_end = 0;
  LocaleSign lsign = LocaleSign::kNone;

  bool Has(int32_t mask) const { return (flag & mask) != 0; }
};

[[noreturn]] void ThrowNumberFormatError(std::string_view message) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR), ERR_MSG(message));
}

void PrepareNumDesc(NumDesc& num, NumKey id) {
  if (num.Has(kNumEeee) && id != NumKey::kEeee) {
    ThrowNumberFormatError("\"EEEE\" must be the last pattern used");
  }
  switch (id) {
    case NumKey::kNine:
      if (num.Has(kNumBracket)) {
        ThrowNumberFormatError("\"9\" must be ahead of \"PR\"");
      }
      if (num.Has(kNumMulti)) {
        ++num.multi;
        break;
      }
      if (num.Has(kNumDecimal)) {
        ++num.post;
      } else {
        ++num.pre;
      }
      break;
    case NumKey::kZero:
      if (num.Has(kNumBracket)) {
        ThrowNumberFormatError("\"0\" must be ahead of \"PR\"");
      }
      if (!num.Has(kNumZero) && !num.Has(kNumDecimal)) {
        num.flag |= kNumZero;
        num.zero_start = num.pre + 1;
      }
      if (!num.Has(kNumDecimal)) {
        ++num.pre;
      } else {
        ++num.post;
      }
      num.zero_end = num.pre + num.post;
      break;
    case NumKey::kBlank:
      if (num.pre == 0 && num.post == 0) {
        num.flag |= kNumBlank;
      }
      break;
    case NumKey::kLocaleDecimal:
    case NumKey::kDecimalPoint:
      if (num.Has(kNumDecimal)) {
        ThrowNumberFormatError("multiple decimal points");
      }
      if (num.Has(kNumMulti)) {
        ThrowNumberFormatError("cannot use \"V\" and decimal point together");
      }
      num.flag |= kNumDecimal;
      break;
    case NumKey::kFillMode:
      num.flag |= kNumFillMode;
      break;
    case NumKey::kLocaleSign:
      if (num.Has(kNumLocaleSign)) {
        ThrowNumberFormatError("cannot use \"S\" twice");
      }
      if (num.Has(kNumPlus) || num.Has(kNumMinus) || num.Has(kNumBracket)) {
        ThrowNumberFormatError(
          "cannot use \"S\" and \"PL\"/\"MI\"/\"SG\"/\"PR\" together");
      }
      if (!num.Has(kNumDecimal)) {
        num.lsign = LocaleSign::kPre;
        num.pre_lsign_num = num.pre;
        num.flag |= kNumLocaleSign;
      } else {
        num.lsign = LocaleSign::kPost;
        num.flag |= kNumLocaleSign;
      }
      break;
    case NumKey::kMinus:
      if (num.Has(kNumLocaleSign)) {
        ThrowNumberFormatError("cannot use \"S\" and \"MI\" together");
      }
      num.flag |= kNumMinus;
      break;
    case NumKey::kPlus:
      if (num.Has(kNumLocaleSign)) {
        ThrowNumberFormatError("cannot use \"S\" and \"PL\" together");
      }
      num.flag |= kNumPlus;
      break;
    case NumKey::kPlusMinus:
      if (num.Has(kNumLocaleSign)) {
        ThrowNumberFormatError("cannot use \"S\" and \"SG\" together");
      }
      num.flag |= kNumMinus | kNumPlus;
      break;
    case NumKey::kAngleBrackets:
      if (num.Has(kNumLocaleSign) || num.Has(kNumPlus) || num.Has(kNumMinus)) {
        ThrowNumberFormatError(
          "cannot use \"PR\" and \"S\"/\"PL\"/\"MI\"/\"SG\" together");
      }
      num.flag |= kNumBracket;
      break;
    case NumKey::kRomanUpper:
    case NumKey::kRomanLower:
      if (num.Has(kNumRoman)) {
        ThrowNumberFormatError("cannot use \"RN\" twice");
      }
      num.flag |= kNumRoman;
      break;
    case NumKey::kMultiplier:
      if (num.Has(kNumDecimal)) {
        ThrowNumberFormatError("cannot use \"V\" and decimal point together");
      }
      num.flag |= kNumMulti;
      break;
    case NumKey::kEeee:
      if (num.Has(kNumEeee)) {
        ThrowNumberFormatError("cannot use \"EEEE\" twice");
      }
      if (num.Has(kNumBlank) || num.Has(kNumFillMode) ||
          num.Has(kNumLocaleSign) || num.Has(kNumBracket) ||
          num.Has(kNumMinus) || num.Has(kNumPlus) || num.Has(kNumRoman) ||
          num.Has(kNumMulti)) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                        ERR_MSG("\"EEEE\" is incompatible with other formats"),
                        ERR_DETAIL("\"EEEE\" may only be used together with "
                                   "digit and decimal point patterns."));
      }
      num.flag |= kNumEeee;
      break;
    case NumKey::kComma:
    case NumKey::kIsoCurrency:
    case NumKey::kGroupSeparator:
    case NumKey::kCurrency:
    case NumKey::kSpell:
    case NumKey::kOrdinalUpper:
    case NumKey::kOrdinalLower:
      break;
  }
  if (num.Has(kNumRoman) && (num.flag & ~(kNumRoman | kNumFillMode)) != 0) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_SYNTAX_ERROR),
      ERR_MSG("\"RN\" is incompatible with other formats"),
      ERR_DETAIL("\"RN\" may only be used together with \"FM\"."));
  }
}

template<typename Keyword>
struct ParsedFormat {
  explicit ParsedFormat(std::string_view str);

  std::vector<FormatNode<Keyword>> nodes;
  NumDesc num;
};

bool HasOrdinal(uint8_t suffix) {
  return (suffix & (kSuffixOrdinalUpper | kSuffixOrdinalLower)) != 0;
}

bool IsNextSeparator(std::span<const DchNode> nodes, size_t index) {
  if (HasOrdinal(nodes[index].suffix)) {
    return true;
  }
  if (index + 1 == nodes.size()) {
    return true;
  }
  const auto& next = nodes[index + 1];
  if (next.type == NodeType::kAction) {
    return !next.key->is_digit;
  }
  return !(next.length == 1 && absl::ascii_isdigit(next.chars[0]));
}

template<typename Keyword>
ParsedFormat<Keyword>::ParsedFormat(std::string_view str) {
  constexpr bool kDateTime = std::is_same_v<Keyword, DchKeyword>;
  while (!str.empty()) {
    uint8_t suffix = 0;
    if constexpr (kDateTime) {
      if (const auto* prefix = SearchSuffix(str, SuffixType::kPrefix)) {
        suffix |= prefix->id;
        str.remove_prefix(prefix->name.size());
      }
    }
    if (str.empty()) {
      break;
    }
    const Keyword* key = nullptr;
    if constexpr (kDateTime) {
      key = SearchKeyword(str, kDchKeywords, kDchIndex);
    } else {
      key = SearchKeyword(str, kNumKeywords, kNumIndex);
    }
    if (key) {
      auto& node = nodes.emplace_back(FormatNode<Keyword>{
        .type = NodeType::kAction,
        .suffix = suffix,
        .length = 0,
        .chars = {},
        .key = key,
      });
      str.remove_prefix(key->name.size());
      if constexpr (kDateTime) {
        if (const auto* postfix = SearchSuffix(str, SuffixType::kPostfix)) {
          node.suffix |= postfix->id;
          str.remove_prefix(postfix->name.size());
        }
      } else {
        PrepareNumDesc(num, key->id);
      }
      continue;
    }
    if (str.front() == '"') {
      str.remove_prefix(1);
      while (!str.empty()) {
        if (str.front() == '"') {
          str.remove_prefix(1);
          break;
        }
        if (str.front() == '\\' && str.size() > 1) {
          str.remove_prefix(1);
        }
        const auto length = CharLength(str);
        nodes.push_back(
          MakeCharNode<Keyword>(NodeType::kChar, str.substr(0, length)));
        str.remove_prefix(length);
      }
      continue;
    }
    if (str.size() > 1 && str[0] == '\\' && str[1] == '"') {
      str.remove_prefix(1);
    }
    auto type = NodeType::kChar;
    if (absl::ascii_isspace(str.front())) {
      type = NodeType::kSpace;
    } else if constexpr (kDateTime) {
      if (IsSeparatorChar(str.front())) {
        type = NodeType::kSeparator;
      }
    }
    const auto length = CharLength(str);
    nodes.push_back(MakeCharNode<Keyword>(type, str.substr(0, length)));
    str.remove_prefix(length);
  }
  if constexpr (kDateTime) {
    for (size_t i = 0; i < nodes.size(); ++i) {
      auto& node = nodes[i];
      node.any_width =
        node.type == NodeType::kAction &&
        ((node.suffix & kSuffixFillMode) != 0 || IsNextSeparator(nodes, i));
    }
  }
}

std::string_view OrdinalSuffix(std::string_view number, bool upper) {
  auto last = number.back();
  if (!absl::ascii_isdigit(last)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION),
                    ERR_MSG("\"", number, "\" is not a number"));
  }
  if (number.size() > 1 && number[number.size() - 2] == '1') {
    last = '0';
  }
  if (last == '1') {
    return upper ? "ST" : "st";
  }
  if (last == '2') {
    return upper ? "ND" : "nd";
  }
  if (last == '3') {
    return upper ? "RD" : "rd";
  }
  return upper ? "TH" : "th";
}

char* WriteText(char* out, std::string_view text) {
  return absl::c_copy(text, out);
}

char* WriteNumber(char* out, int64_t value, int32_t width) {
  using duckdb::NumberText;
  if (value < 0) {
    *out++ = '-';
    --width;
  }
  const auto magnitude = NumberText::Magnitude(value);
  const auto digits = NumberText::Digits(magnitude);
  out = std::fill_n(out, width - static_cast<int32_t>(digits), '0');
  return NumberText::Portable::WriteUnsignedExact(magnitude, digits, out);
}

char* WriteOrdinal(char* out, const char* number, uint8_t suffix) {
  if (!HasOrdinal(suffix)) {
    return out;
  }
  return WriteText(out,
                   OrdinalSuffix({number, static_cast<size_t>(out - number)},
                                 (suffix & kSuffixOrdinalUpper) != 0));
}

char* WriteOrdinalNumber(char* out, int64_t value, int32_t width,
                         uint8_t suffix) {
  const char* const number = out;
  return WriteOrdinal(WriteNumber(out, value, width), number, suffix);
}

int32_t SignedWidth(bool fill_mode, int64_t value, int32_t width) {
  if (fill_mode) {
    return 0;
  }
  return value >= 0 ? width : width + 1;
}

enum class LetterCase : uint8_t {
  kUpper,
  kAsIs,
  kLower,
};

char* WriteName(char* out, std::string_view name, LetterCase letter_case,
                size_t width) {
  switch (letter_case) {
    case LetterCase::kUpper:
      out = absl::c_transform(name, out, absl::ascii_toupper);
      break;
    case LetterCase::kAsIs:
      out = WriteText(out, name);
      break;
    case LetterCase::kLower:
      out = absl::c_transform(name, out, absl::ascii_tolower);
      break;
  }
  return name.size() < width ? std::fill_n(out, width - name.size(), ' ') : out;
}

struct TmToChar {
  int32_t tm_sec = 0;
  int32_t tm_min = 0;
  int64_t tm_hour = 0;
  int32_t tm_mday = 1;
  int32_t tm_mon = 1;
  int32_t tm_year = 0;
  duckdb::date_t date;
  int64_t tm_gmtoff = 0;
  int32_t fsec = 0;
  std::string_view tzn;
};

[[noreturn]] IRS_NO_INLINE void ThrowIntervalFormat() {
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_INVALID_DATETIME_FORMAT),
    ERR_MSG("invalid format specification for an interval value"),
    ERR_HINT("Intervals are not tied to specific calendar dates."));
}

void RejectInterval(bool is_interval) {
  if (is_interval) {
    ThrowIntervalFormat();
  }
}

int32_t Weekday(const TmToChar& tm) {
  return duckdb::Date::ExtractISODayOfTheWeek(tm.date) % 7;
}

int32_t DayOfYear(const TmToChar& tm, bool is_interval) {
  if (is_interval) {
    return static_cast<int32_t>(
      (int64_t{tm.tm_year} * kMonthsPerYear + tm.tm_mon) * kDaysPerMonth +
      tm.tm_mday);
  }
  return duckdb::Date::ExtractDayOfTheYear(tm.date);
}

int32_t AdjustYear(int32_t year, bool is_interval) {
  if (is_interval) {
    return year;
  }
  return year <= 0 ? -(year - 1) : year;
}

int32_t ReportedYear(const TmToChar& tm, bool is_interval, bool iso_year) {
  return AdjustYear(iso_year
                      ? DateToIsoWeek(tm.tm_year, tm.tm_mon, tm.tm_mday).year
                      : tm.tm_year,
                    is_interval);
}

size_t FullNameWidth(const DchNode& node) {
  return (node.suffix & (kSuffixTranslate | kSuffixFillMode)) != 0 ? 0 : 9;
}

char* WriteMonth(char* out, const TmToChar& tm, bool is_interval,
                 std::span<const std::string_view> names,
                 LetterCase letter_case, size_t width) {
  RejectInterval(is_interval);
  return WriteName(out, names[tm.tm_mon - 1], letter_case, width);
}

char* WriteDay(char* out, const TmToChar& tm, bool is_interval,
               std::span<const std::string_view> names, LetterCase letter_case,
               size_t width) {
  RejectInterval(is_interval);
  return WriteName(out, names[Weekday(tm)], letter_case, width);
}

char* WriteRomanMonth(char* out, const DchNode& node, const TmToChar& tm,
                      std::span<const std::string_view> months) {
  if (!tm.tm_mon && !tm.tm_year) {
    return out;
  }
  int32_t month = 0;
  if (tm.tm_mon == 0) {
    month = tm.tm_year >= 0 ? 0 : kMonthsPerYear - 1;
  } else if (tm.tm_mon < 0) {
    month = -1 * (tm.tm_mon + 1);
  } else {
    month = kMonthsPerYear - tm.tm_mon;
  }
  return WriteName(out, months[month], LetterCase::kAsIs,
                   (node.suffix & kSuffixFillMode) != 0 ? 0 : 4);
}

char* DchToChar(std::span<const DchNode> nodes, bool is_interval,
                const TmToChar& tm, char* out) {
  const bool pm = tm.tm_hour % kHoursPerDay >= kHoursPerDay / 2;
  const auto gmtoff = std::abs(static_cast<int32_t>(tm.tm_gmtoff));
  for (const auto& node : nodes) {
    if (node.type != NodeType::kAction) {
      std::memcpy(out, node.chars.data(), node.chars.size());
      out += node.length;
      continue;
    }
    const bool fill_mode = (node.suffix & kSuffixFillMode) != 0;
    switch (node.key->id) {
      case DchKey::kAmPeriods:
      case DchKey::kPmPeriods:
        out = WriteText(out, pm ? "P.M." : "A.M.");
        break;
      case DchKey::kAm:
      case DchKey::kPm:
        out = WriteText(out, pm ? "PM" : "AM");
        break;
      case DchKey::kAmPeriodsLower:
      case DchKey::kPmPeriodsLower:
        out = WriteText(out, pm ? "p.m." : "a.m.");
        break;
      case DchKey::kAmLower:
      case DchKey::kPmLower:
        out = WriteText(out, pm ? "pm" : "am");
        break;
      case DchKey::kHh:
      case DchKey::kHh12: {
        const auto hour = tm.tm_hour % (kHoursPerDay / 2);
        out = WriteOrdinalNumber(out, hour == 0 ? kHoursPerDay / 2 : hour,
                                 SignedWidth(fill_mode, tm.tm_hour, 2),
                                 node.suffix);
        break;
      }
      case DchKey::kHh24:
        out = WriteOrdinalNumber(
          out, tm.tm_hour, SignedWidth(fill_mode, tm.tm_hour, 2), node.suffix);
        break;
      case DchKey::kMi:
        out = WriteOrdinalNumber(
          out, tm.tm_min, SignedWidth(fill_mode, tm.tm_min, 2), node.suffix);
        break;
      case DchKey::kSs:
        out = WriteOrdinalNumber(
          out, tm.tm_sec, SignedWidth(fill_mode, tm.tm_sec, 2), node.suffix);
        break;
      case DchKey::kFf1:
        out = WriteOrdinalNumber(out, tm.fsec / 100000, 1, node.suffix);
        break;
      case DchKey::kFf2:
        out = WriteOrdinalNumber(out, tm.fsec / 10000, 2, node.suffix);
        break;
      case DchKey::kFf3:
      case DchKey::kMs:
        out = WriteOrdinalNumber(out, tm.fsec / 1000, 3, node.suffix);
        break;
      case DchKey::kFf4:
        out = WriteOrdinalNumber(out, tm.fsec / 100, 4, node.suffix);
        break;
      case DchKey::kFf5:
        out = WriteOrdinalNumber(out, tm.fsec / 10, 5, node.suffix);
        break;
      case DchKey::kFf6:
      case DchKey::kUs:
        out = WriteOrdinalNumber(out, tm.fsec, 6, node.suffix);
        break;
      case DchKey::kSsss:
        out = WriteOrdinalNumber(
          out,
          tm.tm_hour * kSecsPerHour + tm.tm_min * kSecsPerMinute + tm.tm_sec, 0,
          node.suffix);
        break;
      case DchKey::kTzLower:
        RejectInterval(is_interval);
        out = WriteName(out, tm.tzn, LetterCase::kLower, 0);
        break;
      case DchKey::kTzUpper:
        RejectInterval(is_interval);
        out = WriteText(out, tm.tzn);
        break;
      case DchKey::kTzh:
        RejectInterval(is_interval);
        *out++ = tm.tm_gmtoff >= 0 ? '+' : '-';
        out = WriteNumber(out, gmtoff / kSecsPerHour, 2);
        break;
      case DchKey::kTzm:
        RejectInterval(is_interval);
        out = WriteNumber(out, gmtoff % kSecsPerHour / kSecsPerMinute, 2);
        break;
      case DchKey::kOf:
        RejectInterval(is_interval);
        *out++ = tm.tm_gmtoff >= 0 ? '+' : '-';
        out = WriteNumber(out, gmtoff / kSecsPerHour, fill_mode ? 0 : 2);
        if (gmtoff % kSecsPerHour != 0) {
          *out++ = ':';
          out = WriteNumber(out, gmtoff % kSecsPerHour / kSecsPerMinute, 2);
        }
        break;
      case DchKey::kAdPeriods:
      case DchKey::kBcPeriods:
        RejectInterval(is_interval);
        out = WriteText(out, tm.tm_year <= 0 ? "B.C." : "A.D.");
        break;
      case DchKey::kAd:
      case DchKey::kBc:
        RejectInterval(is_interval);
        out = WriteText(out, tm.tm_year <= 0 ? "BC" : "AD");
        break;
      case DchKey::kAdPeriodsLower:
      case DchKey::kBcPeriodsLower:
        RejectInterval(is_interval);
        out = WriteText(out, tm.tm_year <= 0 ? "b.c." : "a.d.");
        break;
      case DchKey::kAdLower:
      case DchKey::kBcLower:
        RejectInterval(is_interval);
        out = WriteText(out, tm.tm_year <= 0 ? "bc" : "ad");
        break;
      case DchKey::kMonthUpper:
        out = WriteMonth(out, tm, is_interval, kMonthsFull, LetterCase::kUpper,
                         FullNameWidth(node));
        break;
      case DchKey::kMonthCapitalized:
        out = WriteMonth(out, tm, is_interval, kMonthsFull, LetterCase::kAsIs,
                         FullNameWidth(node));
        break;
      case DchKey::kMonthLower:
        out = WriteMonth(out, tm, is_interval, kMonthsFull, LetterCase::kLower,
                         FullNameWidth(node));
        break;
      case DchKey::kMonUpper:
        out =
          WriteMonth(out, tm, is_interval, kMonthsShort, LetterCase::kUpper, 0);
        break;
      case DchKey::kMonCapitalized:
        out =
          WriteMonth(out, tm, is_interval, kMonthsShort, LetterCase::kAsIs, 0);
        break;
      case DchKey::kMonLower:
        out =
          WriteMonth(out, tm, is_interval, kMonthsShort, LetterCase::kLower, 0);
        break;
      case DchKey::kMm:
        out = WriteOrdinalNumber(
          out, tm.tm_mon, SignedWidth(fill_mode, tm.tm_mon, 2), node.suffix);
        break;
      case DchKey::kDayUpper:
        out = WriteDay(out, tm, is_interval, kDaysFull, LetterCase::kUpper,
                       FullNameWidth(node));
        break;
      case DchKey::kDayCapitalized:
        out = WriteDay(out, tm, is_interval, kDaysFull, LetterCase::kAsIs,
                       FullNameWidth(node));
        break;
      case DchKey::kDayLower:
        out = WriteDay(out, tm, is_interval, kDaysFull, LetterCase::kLower,
                       FullNameWidth(node));
        break;
      case DchKey::kDyUpper:
        out = WriteDay(out, tm, is_interval, kDaysShort, LetterCase::kUpper, 0);
        break;
      case DchKey::kDyCapitalized:
        out = WriteDay(out, tm, is_interval, kDaysShort, LetterCase::kAsIs, 0);
        break;
      case DchKey::kDyLower:
        out = WriteDay(out, tm, is_interval, kDaysShort, LetterCase::kLower, 0);
        break;
      case DchKey::kDdd:
        out = WriteOrdinalNumber(out, DayOfYear(tm, is_interval),
                                 fill_mode ? 0 : 3, node.suffix);
        break;
      case DchKey::kIddd:
        out = WriteOrdinalNumber(
          out, DateToIsoYearDay(tm.tm_year, tm.tm_mon, tm.tm_mday),
          fill_mode ? 0 : 3, node.suffix);
        break;
      case DchKey::kDd:
        out =
          WriteOrdinalNumber(out, tm.tm_mday, fill_mode ? 0 : 2, node.suffix);
        break;
      case DchKey::kD:
        RejectInterval(is_interval);
        out = WriteOrdinalNumber(out, Weekday(tm) + 1, 0, node.suffix);
        break;
      case DchKey::kId: {
        RejectInterval(is_interval);
        const auto weekday = Weekday(tm);
        out =
          WriteOrdinalNumber(out, weekday == 0 ? 7 : weekday, 0, node.suffix);
        break;
      }
      case DchKey::kWw:
        out = WriteOrdinalNumber(out, (DayOfYear(tm, is_interval) - 1) / 7 + 1,
                                 fill_mode ? 0 : 2, node.suffix);
        break;
      case DchKey::kIw:
        out = WriteOrdinalNumber(
          out, DateToIsoWeek(tm.tm_year, tm.tm_mon, tm.tm_mday).week,
          fill_mode ? 0 : 2, node.suffix);
        break;
      case DchKey::kQ:
        if (tm.tm_mon) {
          out =
            WriteOrdinalNumber(out, (tm.tm_mon - 1) / 3 + 1, 0, node.suffix);
        }
        break;
      case DchKey::kCc: {
        int32_t century = 0;
        if (is_interval) {
          century = tm.tm_year / 100;
        } else if (tm.tm_year > 0) {
          century = (tm.tm_year - 1) / 100 + 1;
        } else {
          century = tm.tm_year / 100 - 1;
        }
        const bool two_digits = century <= 99 && century >= -99;
        out = WriteOrdinalNumber(
          out, century, two_digits ? SignedWidth(fill_mode, century, 2) : 0,
          node.suffix);
        break;
      }
      case DchKey::kYCommaYyy: {
        const char* const number = out;
        const int32_t year = AdjustYear(tm.tm_year, is_interval);
        const int32_t millennia = year / 1000;
        out = WriteNumber(out, millennia, 0);
        *out++ = ',';
        out = WriteNumber(out, year - millennia * 1000, 3);
        out = WriteOrdinal(out, number, node.suffix);
        break;
      }
      case DchKey::kYyyy:
      case DchKey::kIyyy:
        out = WriteOrdinalNumber(
          out, ReportedYear(tm, is_interval, node.key->id == DchKey::kIyyy),
          SignedWidth(fill_mode, AdjustYear(tm.tm_year, is_interval), 4),
          node.suffix);
        break;
      case DchKey::kYyy:
      case DchKey::kIyy:
        out = WriteOrdinalNumber(
          out,
          ReportedYear(tm, is_interval, node.key->id == DchKey::kIyy) % 1000,
          SignedWidth(fill_mode, AdjustYear(tm.tm_year, is_interval), 3),
          node.suffix);
        break;
      case DchKey::kYy:
      case DchKey::kIy:
        out = WriteOrdinalNumber(
          out, ReportedYear(tm, is_interval, node.key->id == DchKey::kIy) % 100,
          SignedWidth(fill_mode, AdjustYear(tm.tm_year, is_interval), 2),
          node.suffix);
        break;
      case DchKey::kY:
      case DchKey::kI:
        out = WriteOrdinalNumber(
          out, ReportedYear(tm, is_interval, node.key->id == DchKey::kI) % 10,
          1, node.suffix);
        break;
      case DchKey::kRmUpper:
        out = WriteRomanMonth(out, node, tm, kRomanMonthsUpper);
        break;
      case DchKey::kRmLower:
        out = WriteRomanMonth(out, node, tm, kRomanMonthsLower);
        break;
      case DchKey::kW:
        out = WriteOrdinalNumber(out, (tm.tm_mday - 1) / 7 + 1, 0, node.suffix);
        break;
      case DchKey::kJ:
        out = WriteOrdinalNumber(
          out, DateToJulian(tm.tm_year, tm.tm_mon, tm.tm_mday), 0, node.suffix);
        break;
      case DchKey::kFx:
        break;
    }
  }
  return out;
}

struct DigitRun {
  civil::Word word;
  uint8_t first;
  uint8_t count;
};

std::optional<DigitRun> DigitsOf(DchKey key) {
  using enum DchKey;
  using enum civil::Word;
  switch (key) {
    case kYyyy:
      return DigitRun{kDate, 0, 4};
    case kYyy:
      return DigitRun{kDate, 1, 3};
    case kYy:
      return DigitRun{kDate, 2, 2};
    case kY:
      return DigitRun{kDate, 3, 1};
    case kMm:
      return DigitRun{kDate, 4, 2};
    case kDd:
      return DigitRun{kDate, 6, 2};
    case kHh24:
      return DigitRun{kClock, 0, 2};
    case kMi:
      return DigitRun{kClock, 2, 2};
    case kSs:
      return DigitRun{kClock, 4, 2};
    case kHh:
    case kHh12:
      return DigitRun{kClock, 6, 2};
    case kFf1:
      return DigitRun{kFraction, 0, 1};
    case kFf2:
      return DigitRun{kFraction, 0, 2};
    case kFf3:
    case kMs:
      return DigitRun{kFraction, 0, 3};
    case kFf4:
      return DigitRun{kFraction, 0, 4};
    case kFf5:
      return DigitRun{kFraction, 0, 5};
    case kFf6:
    case kUs:
      return DigitRun{kFraction, 0, 6};
    case kDdd:
      return DigitRun{kDay, 1, 3};
    case kId:
      return DigitRun{kDay, 5, 1};
    case kQ:
      return DigitRun{kDay, 7, 1};
    case kIyyy:
      return DigitRun{kWeek, 0, 4};
    case kIyy:
      return DigitRun{kWeek, 1, 3};
    case kIy:
      return DigitRun{kWeek, 2, 2};
    case kI:
      return DigitRun{kWeek, 3, 1};
    case kIw:
      return DigitRun{kWeek, 4, 2};
    case kWw:
      return DigitRun{kWeek, 6, 2};
    default:
      return std::nullopt;
  }
}

struct PartValues {
  civil::Word word;
  uint8_t part;
  int32_t first;
  int32_t last;
};

std::optional<PartValues> ValuesOf(DchKey key) {
  using enum DchKey;
  using enum civil::Word;
  switch (key) {
    case kMonthUpper:
    case kMonthCapitalized:
    case kMonthLower:
    case kMonUpper:
    case kMonCapitalized:
    case kMonLower:
    case kMm:
    case kRmUpper:
    case kRmLower:
      return PartValues{kDate, 2, 1, kMonthsPerYear};
    case kDd:
    case kW:
      return PartValues{kDate, 3, 1, 31};
    case kDayUpper:
    case kDayCapitalized:
    case kDayLower:
    case kDyUpper:
    case kDyCapitalized:
    case kDyLower:
    case kD:
      return PartValues{kDay, 2, 1, 7};
    case kAmPeriods:
    case kPmPeriods:
    case kAm:
    case kPm:
    case kAmPeriodsLower:
    case kPmPeriodsLower:
    case kAmLower:
    case kPmLower:
    case kHh24:
    case kHh12:
    case kHh:
      return PartValues{kClock, 0, 0, kHoursPerDay - 1};
    case kMi:
      return PartValues{kClock, 1, 0, kMinsPerHour - 1};
    case kSs:
      return PartValues{kClock, 2, 0, kSecsPerMinute - 1};
    default:
      return std::nullopt;
  }
}

TmToChar TmWith(const PartValues& values, int32_t value) {
  constexpr int32_t kDayBeforeMonday = 3;
  TmToChar tm;
  if (values.word == civil::Word::kDay) {
    tm.date = duckdb::date_t{kDayBeforeMonday + value};
  } else if (values.word == civil::Word::kDate) {
    (values.part == 2 ? tm.tm_mon : tm.tm_mday) = value;
  } else if (values.part == 0) {
    tm.tm_hour = value;
  } else {
    (values.part == 1 ? tm.tm_min : tm.tm_sec) = value;
  }
  return tm;
}

bool IsZoneKey(DchKey key) {
  using enum DchKey;
  return key == kOf || key == kTzh || key == kTzm || key == kTzUpper ||
         key == kTzLower;
}

bool IsEraKey(DchKey key) {
  using enum DchKey;
  return key == kAd || key == kBc || key == kAdPeriods || key == kBcPeriods ||
         key == kAdLower || key == kBcLower || key == kAdPeriodsLower ||
         key == kBcPeriodsLower;
}

struct WritePlan {
  std::vector<civil::Segment> segments;
  std::vector<std::vector<civil::Name>> tables;
  std::array<civil::Word, 4> digit_words{};
  uint8_t digit_word_count = 0;
  civil::WordSet words = 0;
  uint32_t size = 0;
  int64_t first = civil::kFirstMicros;
  int64_t last = civil::kLastMicros;
};

civil::Segment& OpenSegment(WritePlan& plan) {
  if (plan.segments.empty() || plan.segments.back().names ||
      plan.segments.back().size == civil::kSegmentBytes) {
    plan.segments.emplace_back();
  }
  return plan.segments.back();
}

void AddText(WritePlan& plan, std::string_view text) {
  for (const char c : text) {
    auto& segment = OpenSegment(plan);
    segment.text[segment.size++] = static_cast<uint8_t>(c);
    ++plan.size;
  }
}

bool AddDigits(WritePlan& plan, const DigitRun& run) {
  const auto words = std::span{plan.digit_words}.first(plan.digit_word_count);
  const auto index =
    static_cast<size_t>(absl::c_find(words, run.word) - words.begin());
  if (index == words.size()) {
    if (index == plan.digit_words.size()) {
      return false;
    }
    plan.digit_words[plan.digit_word_count++] = run.word;
    plan.words |= civil::Only(run.word);
  }
  for (uint8_t i = 0; i < run.count; ++i) {
    auto& segment = OpenSegment(plan);
    segment.digits[index / 2][segment.size] =
      static_cast<uint8_t>(index % 2 * civil::kDigitsPerWord + run.first + i);
    segment.text[segment.size++] = '0';
    ++plan.size;
  }
  return true;
}

void AddNames(WritePlan& plan, const DchNode& node, bool is_interval,
              const PartValues& values) {
  auto& table = plan.tables.emplace_back(values.last + 1);
  size_t longest = 0;
  for (int32_t value = values.first; value <= values.last; ++value) {
    auto& name = table[value];
    auto* const text = name.text.data();
    const auto size = static_cast<size_t>(
      DchToChar({&node, 1}, is_interval, TmWith(values, value), text) - text);
    SDB_ASSERT(size <= name.text.size());
    name.size = static_cast<uint8_t>(size);
    longest = std::max(longest, size);
  }
  plan.segments.push_back({
    .names = table.data(),
    .word = values.word,
    .part = values.part,
  });
  plan.words |= civil::Only(values.word);
  plan.size += static_cast<uint32_t>(longest);
}

bool AddNode(WritePlan& plan, const DchNode& node, bool is_interval,
             const TmToChar& constants) {
  if (node.type == NodeType::kAction) {
    using enum DchKey;
    const auto key = node.key->id;
    const bool ordinal = HasOrdinal(node.suffix);
    const bool fill_mode = (node.suffix & kSuffixFillMode) != 0;
    if (const auto run = DigitsOf(key); run && !ordinal) {
      if (!fill_mode || run->count == 1 ||
          run->word == civil::Word::kFraction) {
        return AddDigits(plan, *run);
      }
      if (key == kYyyy) {
        plan.first = duckdb::Timestamp::FromDatetime(
                       duckdb::Date::FromDate(1000, 1, 1), duckdb::dtime_t{0})
                       .value;
        return AddDigits(plan, *run);
      }
    }
    if (key == kYCommaYyy && !ordinal && !fill_mode) {
      if (!AddDigits(plan, {civil::Word::kDate, 0, 1})) {
        return false;
      }
      AddText(plan, ",");
      return AddDigits(plan, {civil::Word::kDate, 1, 3});
    }
    if (const auto values = ValuesOf(key)) {
      if (is_interval && !(civil::Only(values->word) & civil::kTimeOfDay)) {
        return false;
      }
      AddNames(plan, node, is_interval, *values);
      return true;
    }
    if (key != kFx && (is_interval || (!IsZoneKey(key) && !IsEraKey(key)))) {
      return false;
    }
  }
  std::array<char, kDchMaxItemSize> text;
  const auto* const end =
    DchToChar({&node, 1}, is_interval, constants, text.data());
  AddText(plan, {text.data(), static_cast<size_t>(end - text.data())});
  return true;
}

void MakeInlined(civil::Segment& segment, uint32_t size) {
  const auto prepend = [](irs::simd::U8x16& bytes, uint32_t header) {
    bytes = std::bit_cast<irs::simd::U8x16>(
      std::bit_cast<unsigned __int128>(bytes) << 32 | header);
  };
  prepend(segment.text, size);
  for (auto& digits : segment.digits) {
    prepend(digits, 0x0101'0101U * civil::kNoDigit);
  }
}

std::optional<WritePlan> PlanWrite(std::span<const DchNode> nodes,
                                   bool is_interval,
                                   const TmToChar& constants) {
  WritePlan plan;
  for (const auto& node : nodes) {
    if (!AddNode(plan, node, is_interval, constants)) {
      return std::nullopt;
    }
  }
  if (plan.segments.empty() ||
      (is_interval && (plan.words & ~civil::kTimeOfDay) != 0)) {
    return std::nullopt;
  }
  if (is_interval) {
    plan.first = 0;
    plan.last = kUsecsPerDay - 1;
  }
  if (plan.words == 0) {
    plan.words = civil::Only(civil::Word::kClock);
  }
  if (plan.digit_word_count == 0) {
    plan.digit_words[plan.digit_word_count++] =
      static_cast<civil::Word>(std::countr_zero(plan.words));
  }
  absl::c_fill(std::span{plan.digit_words}.subspan(plan.digit_word_count),
               plan.digit_words.front());
  if (plan.tables.empty() && plan.size <= duckdb::string_t::INLINE_LENGTH) {
    MakeInlined(plan.segments.front(), plan.size);
  }
  return plan;
}

enum class Clock : uint8_t {
  k24Hour,
  k12Hour,
};

struct TmFromChar {
  int32_t hh = 0;
  int32_t pm = 0;
  int32_t mi = 0;
  int32_t ss = 0;
  int32_t ssss = 0;
  int32_t d = 0;
  int32_t dd = 0;
  int32_t ddd = 0;
  int32_t mm = 0;
  int32_t ms = 0;
  int32_t year = 0;
  int32_t bc = 0;
  int32_t ww = 0;
  int32_t w = 0;
  int32_t cc = 0;
  int32_t j = 0;
  int32_t us = 0;
  int32_t yysz = 0;
  Clock clock = Clock::k24Hour;
  const duckdb::TimeZoneAbbreviation* zone = nullptr;
  DateMode mode = DateMode::kNone;
  int32_t tzsign = 0;
  int32_t tzh = 0;
  int32_t tzm = 0;
  int32_t ff = 0;
};

int32_t AdjustPartialYearTo2020(int32_t year) {
  if (year < 70) {
    return year + 2000;
  }
  if (year < 100) {
    return year + 1900;
  }
  if (year < 520) {
    return year + 2000;
  }
  SDB_ASSERT(year < 1000);
  return year + 1000;
}

[[noreturn]] IRS_NO_INLINE void ThrowMixedDateModes() {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_DATETIME_FORMAT),
                  ERR_MSG("invalid combination of date conventions"),
                  ERR_HINT("Do not mix Gregorian and ISO week date "
                           "conventions in a formatting template."));
}

void FromCharSetMode(TmFromChar& tmfc, DateMode mode) {
  if (mode == DateMode::kNone) {
    return;
  }
  if (tmfc.mode == DateMode::kNone) {
    tmfc.mode = mode;
  } else if (tmfc.mode != mode) {
    ThrowMixedDateModes();
  }
}

[[noreturn]] IRS_NO_INLINE void ThrowConflictingValues(const DchNode& node) {
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_INVALID_DATETIME_FORMAT),
    ERR_MSG("conflicting values for \"", node.key->name,
            "\" field in formatting string"),
    ERR_DETAIL(
      "This value contradicts a previous setting for the same field type."));
}

void FromCharSetInt(int32_t& dest, int32_t value, const DchNode& node) {
  if (dest != 0 && dest != value) {
    ThrowConflictingValues(node);
  }
  dest = value;
}

IRS_NO_INLINE void CheckShortInteger(const char* init, const char* field,
                                     int32_t length, int32_t used,
                                     const DchNode& node) {
  const auto remaining = static_cast<int32_t>(std::strlen(field));
  const std::string_view value{
    field, static_cast<size_t>(std::min(length, remaining))};
  if (!node.any_width && remaining < length) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_DATETIME_FORMAT),
      ERR_MSG("source string too short for \"", node.key->name,
              "\" formatting field"),
      ERR_DETAIL("Field requires ", length, " characters, but only ", remaining,
                 " remain."),
      ERR_HINT("If your source string is not fixed-width, try using the "
               "\"FM\" modifier."));
  }
  if (used != 0) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_DATETIME_FORMAT),
      ERR_MSG("invalid value \"", value, "\" for \"", node.key->name, "\""),
      ERR_DETAIL("Field requires ", length, " characters, but only ", used,
                 " could be parsed."),
      ERR_HINT("If your source string is not fixed-width, try using the "
               "\"FM\" modifier."));
  }
  if (node.any_width || field == init) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_DATETIME_FORMAT),
      ERR_MSG("invalid value \"", value, "\" for \"", node.key->name, "\""),
      ERR_DETAIL("Value must be an integer."));
  }
}

[[noreturn]] IRS_NO_INLINE void ThrowIntegerOutOfRange(const DchNode& node) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATETIME_VALUE_OUT_OF_RANGE),
                  ERR_MSG("value for \"", node.key->name,
                          "\" in source string is out of range"),
                  ERR_DETAIL("Value must be in the range ",
                             std::numeric_limits<int32_t>::min(), " to ",
                             std::numeric_limits<int32_t>::max(), "."));
}

int32_t FromCharParseIntLength(int32_t* dest, const char*& src, int32_t length,
                               const DchNode& node) {
  const char* const init = src;
  while (absl::ascii_isspace(*src)) {
    ++src;
  }
  const bool negative = *src == '-';
  const char* const digits = src + (negative || *src == '+' ? 1 : 0);
  const char* end = digits;
  int64_t result = 0;
  while (absl::ascii_isdigit(*end) && (node.any_width || end - src < length)) {
    if (result < kBeyondInt32) {
      result = result * 10 + (*end - '0');
    }
    ++end;
  }
  const auto used = end == digits ? 0 : static_cast<int32_t>(end - src);
  if (used == 0 || (!node.any_width && used < length)) {
    CheckShortInteger(init, src, length, used, node);
  }
  result = negative ? -result : result;
  if (!std::in_range<int32_t>(result)) {
    ThrowIntegerOutOfRange(node);
  }
  src += used;
  if (dest) {
    FromCharSetInt(*dest, static_cast<int32_t>(result), node);
  }
  return static_cast<int32_t>(src - init);
}

int32_t FromCharParseInt(int32_t* dest, const char*& src, const DchNode& node) {
  return FromCharParseIntLength(
    dest, src, static_cast<int32_t>(node.key->name.size()), node);
}

int32_t FromCharSeqSearch(const char*& src,
                          std::span<const std::string_view> array,
                          const DchNode& node) {
  for (size_t i = 0; *src != '\0' && i < array.size(); ++i) {
    const auto entry = array[i];
    size_t k = 0;
    while (k < entry.size() && src[k] != '\0' &&
           absl::ascii_tolower(entry[k]) == absl::ascii_tolower(src[k])) {
      ++k;
    }
    if (k == entry.size()) {
      src += k;
      return static_cast<int32_t>(i);
    }
  }
  const std::string_view rest{src};
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_INVALID_DATETIME_FORMAT),
    ERR_MSG("invalid value \"",
            rest.substr(0, rest.find_first_of(" \t\n\r\f\v")), "\" for \"",
            node.key->name, "\""),
    ERR_DETAIL("The given value did not match any of the allowed values "
               "for this field."));
}

void SkipOrdinal(const char*& src, uint8_t suffix) {
  if (!HasOrdinal(suffix)) {
    return;
  }
  for (int32_t i = 0; i < 2; ++i) {
    if (*src != '\0') {
      src += CharLength(src);
    }
  }
}

const duckdb::TimeZoneAbbreviation* ReadZoneAbbreviation(const char*& src) {
  size_t length = 0;
  while (length < kZoneTokenMaxLength && absl::ascii_isalpha(src[length])) {
    ++length;
  }
  for (; length > 0; --length) {
    const auto* zone = duckdb::TimeZoneNames::FindAbbreviation({src, length});
    if (zone) {
      src += length;
      return zone;
    }
  }
  return nullptr;
}

void ParseZoneSign(const char*& src, TmFromChar& out, int32_t extra_skip) {
  if (*src == '+' || *src == '-' || *src == ' ') {
    out.tzsign = *src == '-' ? -1 : 1;
    ++src;
  } else if (extra_skip > 0 && *(src - 1) == '-') {
    out.tzsign = -1;
  } else {
    out.tzsign = 1;
  }
}

void ParseZoneOffset(const char*& src, TmFromChar& out, int32_t extra_skip,
                     const DchNode& node) {
  ParseZoneSign(src, out, extra_skip);
  FromCharParseIntLength(&out.tzh, src, 2, node);
  if (*src == ':') {
    ++src;
    FromCharParseIntLength(&out.tzm, src, 2, node);
  }
}

bool ParseZoneAbbreviation(const char*& src, TmFromChar& out,
                           const DchNode& node) {
  if (const auto* zone = ReadZoneAbbreviation(src)) {
    out.zone = zone;
    out.tzsign = 0;
    return true;
  }
  if (absl::ascii_isalpha(*src)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_DATETIME_FORMAT),
      ERR_MSG("invalid value \"", src, "\" for \"", node.key->name, "\""),
      ERR_DETAIL("Time zone abbreviation is not recognized."));
  }
  return false;
}

const char* ScanInteger(const char* src, const char* end, size_t width,
                        int64_t& value) {
  while (src != end && absl::ascii_isspace(*src)) {
    ++src;
  }
  const auto parsed = fast_float::from_chars_advanced(
    src, src + std::min<size_t>(end - src, width), value, kSignedInteger);
  if (parsed.ec == std::errc::result_out_of_range) {
    value = *src == '-' ? std::numeric_limits<int64_t>::min()
                        : std::numeric_limits<int64_t>::max();
  }
  return parsed.ec == std::errc::invalid_argument ? nullptr : parsed.ptr;
}

void ParseCommaYear(const char*& src, TmFromChar& out, const DchNode& node) {
  const char* const end = src + std::strlen(src);
  int64_t millennia = 0;
  int64_t years = 0;
  const char* next =
    ScanInteger(src, end, std::numeric_limits<size_t>::max(), millennia);
  next = next && *next == ','
           ? ScanInteger(next + 1, end, kCommaYearDigits, years)
           : nullptr;
  if (!next) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_DATETIME_FORMAT),
                    ERR_MSG("invalid value \"", src, "\" for \"Y,YYY\""));
  }
  int32_t year = 0;
  if (__builtin_mul_overflow(static_cast<int32_t>(millennia), 1000, &year) ||
      __builtin_add_overflow(static_cast<int32_t>(years), year, &year)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_DATETIME_FIELD_OVERFLOW),
      ERR_MSG("value for \"Y,YYY\" in source string is out of range"));
  }
  FromCharSetInt(out.year, year, node);
  out.yysz = 4;
  src = next;
}

void ParseShortYear(const char*& src, TmFromChar& out, const DchNode& node,
                    int32_t size) {
  const auto length = FromCharParseInt(&out.year, src, node);
  if (length < 4) {
    out.year = AdjustPartialYearTo2020(out.year);
  }
  out.yysz = size;
}

void DchFromChar(std::span<const DchNode> nodes, const char* in,
                 TmFromChar& out) {
  bool fx_mode = false;
  int32_t extra_skip = 0;
  const char* s = in;
  for (size_t i = 0; i < nodes.size() && *s != '\0'; ++i) {
    const auto& node = nodes[i];
    if (!fx_mode &&
        (node.type == NodeType::kAction ? node.key->id != DchKey::kFx
                                        : i == 0)) {
      while (*s != '\0' && absl::ascii_isspace(*s)) {
        ++s;
        ++extra_skip;
      }
    }
    if (node.type == NodeType::kSpace || node.type == NodeType::kSeparator) {
      if (!fx_mode) {
        --extra_skip;
        if (absl::ascii_isspace(*s) || IsSeparatorChar(*s)) {
          ++s;
          ++extra_skip;
        }
      } else {
        s += CharLength(s);
      }
      continue;
    }
    if (node.type != NodeType::kAction) {
      if (fx_mode || extra_skip <= 0) {
        s += CharLength(s);
      } else {
        --extra_skip;
      }
      continue;
    }
    FromCharSetMode(out, node.key->date_mode);
    switch (node.key->id) {
      case DchKey::kFx:
        fx_mode = true;
        break;
      case DchKey::kAmPeriods:
      case DchKey::kPmPeriods:
      case DchKey::kAmPeriodsLower:
      case DchKey::kPmPeriodsLower:
        FromCharSetInt(out.pm, FromCharSeqSearch(s, kMeridiemLong, node) % 2,
                       node);
        out.clock = Clock::k12Hour;
        break;
      case DchKey::kAm:
      case DchKey::kPm:
      case DchKey::kAmLower:
      case DchKey::kPmLower:
        FromCharSetInt(out.pm, FromCharSeqSearch(s, kMeridiemShort, node) % 2,
                       node);
        out.clock = Clock::k12Hour;
        break;
      case DchKey::kHh:
      case DchKey::kHh12:
        FromCharParseIntLength(&out.hh, s, 2, node);
        out.clock = Clock::k12Hour;
        SkipOrdinal(s, node.suffix);
        break;
      case DchKey::kHh24:
        FromCharParseIntLength(&out.hh, s, 2, node);
        SkipOrdinal(s, node.suffix);
        break;
      case DchKey::kMi:
        FromCharParseInt(&out.mi, s, node);
        SkipOrdinal(s, node.suffix);
        break;
      case DchKey::kSs:
        FromCharParseInt(&out.ss, s, node);
        SkipOrdinal(s, node.suffix);
        break;
      case DchKey::kMs: {
        const auto length = FromCharParseIntLength(&out.ms, s, 3, node);
        out.ms *= length == 1 ? 100 : length == 2 ? 10 : 1;
        SkipOrdinal(s, node.suffix);
        break;
      }
      case DchKey::kFf1:
      case DchKey::kFf2:
      case DchKey::kFf3:
      case DchKey::kFf4:
      case DchKey::kFf5:
      case DchKey::kFf6:
      case DchKey::kUs: {
        if (node.key->id != DchKey::kUs) {
          out.ff = static_cast<int32_t>(node.key->id) -
                   static_cast<int32_t>(DchKey::kFf1) + 1;
        }
        const auto length = FromCharParseIntLength(
          &out.us, s, node.key->id == DchKey::kUs ? 6 : out.ff, node);
        out.us *= length == 1   ? 100000
                  : length == 2 ? 10000
                  : length == 3 ? 1000
                  : length == 4 ? 100
                  : length == 5 ? 10
                                : 1;
        SkipOrdinal(s, node.suffix);
        break;
      }
      case DchKey::kSsss:
        FromCharParseInt(&out.ssss, s, node);
        SkipOrdinal(s, node.suffix);
        break;
      case DchKey::kTzLower:
      case DchKey::kTzUpper:
        if (!ParseZoneAbbreviation(s, out, node)) {
          ParseZoneOffset(s, out, extra_skip, node);
        }
        break;
      case DchKey::kOf:
        ParseZoneOffset(s, out, extra_skip, node);
        break;
      case DchKey::kTzh:
        ParseZoneSign(s, out, extra_skip);
        FromCharParseIntLength(&out.tzh, s, 2, node);
        break;
      case DchKey::kTzm:
        if (!out.tzsign) {
          out.tzsign = 1;
        }
        FromCharParseIntLength(&out.tzm, s, 2, node);
        break;
      case DchKey::kAdPeriods:
      case DchKey::kBcPeriods:
      case DchKey::kAdPeriodsLower:
      case DchKey::kBcPeriodsLower:
        FromCharSetInt(out.bc, FromCharSeqSearch(s, kEraLong, node) % 2, node);
        break;
      case DchKey::kAd:
      case DchKey::kBc:
      case DchKey::kAdLower:
      case DchKey::kBcLower:
        FromCharSetInt(out.bc, FromCharSeqSearch(s, kEraShort, node) % 2, node);
        break;
      case DchKey::kMonthUpper:
      case DchKey::kMonthCapitalized:
      case DchKey::kMonthLower:
        FromCharSetInt(out.mm, FromCharSeqSearch(s, kMonthsFull, node) + 1,
                       node);
        break;
      case DchKey::kMonUpper:
      case DchKey::kMonCapitalized:
      case DchKey::kMonLower:
        FromCharSetInt(out.mm, FromCharSeqSearch(s, kMonthsShort, node) + 1,
                       node);
        break;
      case DchKey::kMm:
        FromCharParseInt(&out.mm, s, node);
        SkipOrdinal(s, node.suffix);
        break;
      case DchKey::kDayUpper:
      case DchKey::kDayCapitalized:
      case DchKey::kDayLower:
        FromCharSetInt(out.d, FromCharSeqSearch(s, kDaysFull, node), node);
        ++out.d;
        break;
      case DchKey::kDyUpper:
      case DchKey::kDyCapitalized:
      case DchKey::kDyLower:
        FromCharSetInt(out.d, FromCharSeqSearch(s, kDaysShort, node), node);
        ++out.d;
        break;
      case DchKey::kDdd:
        FromCharParseInt(&out.ddd, s, node);
        SkipOrdinal(s, node.suffix);
        break;
      case DchKey::kIddd:
        FromCharParseIntLength(&out.ddd, s, 3, node);
        SkipOrdinal(s, node.suffix);
        break;
      case DchKey::kDd:
        FromCharParseInt(&out.dd, s, node);
        SkipOrdinal(s, node.suffix);
        break;
      case DchKey::kD:
        FromCharParseInt(&out.d, s, node);
        SkipOrdinal(s, node.suffix);
        break;
      case DchKey::kId:
        FromCharParseIntLength(&out.d, s, 1, node);
        if (++out.d > 7) {
          out.d = 1;
        }
        SkipOrdinal(s, node.suffix);
        break;
      case DchKey::kWw:
      case DchKey::kIw:
        FromCharParseInt(&out.ww, s, node);
        SkipOrdinal(s, node.suffix);
        break;
      case DchKey::kQ:
        FromCharParseInt(nullptr, s, node);
        SkipOrdinal(s, node.suffix);
        break;
      case DchKey::kCc:
        FromCharParseInt(&out.cc, s, node);
        SkipOrdinal(s, node.suffix);
        break;
      case DchKey::kYCommaYyy:
        ParseCommaYear(s, out, node);
        SkipOrdinal(s, node.suffix);
        break;
      case DchKey::kYyyy:
      case DchKey::kIyyy:
        FromCharParseInt(&out.year, s, node);
        out.yysz = 4;
        SkipOrdinal(s, node.suffix);
        break;
      case DchKey::kYyy:
      case DchKey::kIyy:
        ParseShortYear(s, out, node, 3);
        SkipOrdinal(s, node.suffix);
        break;
      case DchKey::kYy:
      case DchKey::kIy:
        ParseShortYear(s, out, node, 2);
        SkipOrdinal(s, node.suffix);
        break;
      case DchKey::kY:
      case DchKey::kI:
        ParseShortYear(s, out, node, 1);
        SkipOrdinal(s, node.suffix);
        break;
      case DchKey::kRmUpper:
      case DchKey::kRmLower:
        FromCharSetInt(
          out.mm,
          kMonthsPerYear - FromCharSeqSearch(s, kRomanMonthsLower, node), node);
        break;
      case DchKey::kW:
        FromCharParseInt(&out.w, s, node);
        SkipOrdinal(s, node.suffix);
        break;
      case DchKey::kJ:
        FromCharParseInt(&out.j, s, node);
        SkipOrdinal(s, node.suffix);
        break;
    }
    if (!fx_mode) {
      extra_skip = 0;
      while (*s != '\0' && absl::ascii_isspace(*s)) {
        ++s;
        ++extra_skip;
      }
    }
  }
}

struct PgTm {
  int32_t tm_sec = 0;
  int32_t tm_min = 0;
  int32_t tm_hour = 0;
  int32_t tm_mday = 1;
  int32_t tm_mon = 1;
  int32_t tm_year = 0;
};

struct ParsedDateTime {
  PgTm tm;
  int32_t fsec = 0;
  bool has_tz = false;
  int32_t gmtoffset = 0;
  std::string_view zone;
  int32_t fprec = 0;
};

constexpr int32_t kFieldYear = 1 << 0;
constexpr int32_t kFieldMonth = 1 << 1;
constexpr int32_t kFieldDay = 1 << 2;
constexpr int32_t kFieldDate = kFieldYear | kFieldMonth | kFieldDay;

[[noreturn]] void ThrowFieldOverflow(const char* text) {
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_DATETIME_FIELD_OVERFLOW),
    ERR_MSG("date/time field value out of range: \"", text, "\""));
}

bool IsValidDate(int32_t mask, const PgTm& tm) {
  if ((mask & kFieldMonth) && (tm.tm_mon < 1 || tm.tm_mon > kMonthsPerYear)) {
    return false;
  }
  if ((mask & kFieldDay) && (tm.tm_mday < 1 || tm.tm_mday > 31)) {
    return false;
  }
  return (mask & kFieldDate) != kFieldDate ||
         tm.tm_mday <= (duckdb::Date::IsLeapYear(tm.tm_year)
                          ? duckdb::Date::LEAP_DAYS
                          : duckdb::Date::NORMAL_DAYS)[tm.tm_mon];
}

void ApplyCentury(TmFromChar& tmfc, PgTm& tm, const char* text) {
  if (tmfc.bc) {
    tmfc.cc = WrappingNegate(tmfc.cc);
  }
  tm.tm_year = tmfc.year % 100;
  if (!tm.tm_year) {
    tm.tm_year = static_cast<int32_t>(static_cast<uint32_t>(tmfc.cc) * 100U +
                                      (tmfc.cc >= 0 ? 0U : 1U));
    return;
  }
  int32_t base = 0;
  if (tmfc.cc >= 0) {
    if (__builtin_mul_overflow(tmfc.cc - 1, 100, &base) ||
        __builtin_add_overflow(tm.tm_year, base, &tm.tm_year)) {
      ThrowFieldOverflow(text);
    }
    return;
  }
  if (__builtin_mul_overflow(tmfc.cc + 1, 100, &base) ||
      __builtin_sub_overflow(base, tm.tm_year, &base)) {
    ThrowFieldOverflow(text);
  }
  tm.tm_year = base + 1;
}

void ApplyDayOfYear(const TmFromChar& tmfc, PgTm& tm, int32_t& mask) {
  if (!tm.tm_year && !tmfc.bc) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_DATETIME_FORMAT),
      ERR_MSG("cannot calculate day of year without year information"));
  }
  if (tmfc.mode == DateMode::kIsoWeek) {
    const int64_t julian_day =
      int64_t{IsoWeekToJulian(tm.tm_year, 1)} - 1 + tmfc.ddd;
    JulianToDate(static_cast<int32_t>(julian_day), tm.tm_year, tm.tm_mon,
                 tm.tm_mday);
    mask |= kFieldDate;
    return;
  }
  const auto* days = duckdb::Date::IsLeapYear(tm.tm_year)
                       ? duckdb::Date::CUMULATIVE_LEAP_DAYS
                       : duckdb::Date::CUMULATIVE_DAYS;
  int32_t month = 1;
  while (month <= kMonthsPerYear && tmfc.ddd > days[month]) {
    ++month;
  }
  if (tm.tm_mon <= 1) {
    tm.tm_mon = month;
  }
  if (tm.tm_mday <= 1) {
    tm.tm_mday = tmfc.ddd - days[month - 1];
  }
  mask |= kFieldMonth | kFieldDay;
}

ParsedDateTime DoToTimestamp(std::span<const DchNode> nodes, const char* text) {
  TmFromChar tmfc;
  DchFromChar(nodes, text, tmfc);
  ParsedDateTime result;
  auto& tm = result.tm;
  int32_t mask = 0;
  if (tmfc.ssss) {
    int32_t seconds = tmfc.ssss;
    tm.tm_hour = seconds / kSecsPerHour;
    seconds %= kSecsPerHour;
    tm.tm_min = seconds / kSecsPerMinute;
    tm.tm_sec = seconds % kSecsPerMinute;
  }
  if (tmfc.ss) {
    tm.tm_sec = tmfc.ss;
  }
  if (tmfc.mi) {
    tm.tm_min = tmfc.mi;
  }
  if (tmfc.hh) {
    tm.tm_hour = tmfc.hh;
  }
  if (tmfc.clock == Clock::k12Hour) {
    if (tm.tm_hour < 1 || tm.tm_hour > kHoursPerDay / 2) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_DATETIME_FORMAT),
        ERR_MSG("hour \"", tm.tm_hour, "\" is invalid for the 12-hour clock"),
        ERR_HINT("Use the 24-hour clock, or give an hour between 1 and 12."));
    }
    if (tmfc.pm && tm.tm_hour < kHoursPerDay / 2) {
      tm.tm_hour += kHoursPerDay / 2;
    } else if (!tmfc.pm && tm.tm_hour == kHoursPerDay / 2) {
      tm.tm_hour = 0;
    }
  }
  if (tmfc.year) {
    if (tmfc.cc && tmfc.yysz <= 2) {
      ApplyCentury(tmfc, tm, text);
    } else {
      tm.tm_year = tmfc.bc ? WrappingNegate(tmfc.year) : tmfc.year;
      if (tm.tm_year < 0) {
        ++tm.tm_year;
      }
    }
    mask |= kFieldYear;
  } else if (tmfc.cc) {
    if (tmfc.bc) {
      tmfc.cc = WrappingNegate(tmfc.cc);
    }
    if (__builtin_mul_overflow(tmfc.cc >= 0 ? tmfc.cc - 1 : tmfc.cc, 100,
                               &tm.tm_year)) {
      ThrowFieldOverflow(text);
    }
    ++tm.tm_year;
    mask |= kFieldYear;
  }
  if (tmfc.j) {
    JulianToDate(tmfc.j, tm.tm_year, tm.tm_mon, tm.tm_mday);
    mask |= kFieldDate;
  }
  if (tmfc.ww) {
    if (tmfc.mode == DateMode::kIsoWeek) {
      if (tmfc.d) {
        IsoWeekDateToDate(tmfc.ww, tmfc.d, tm.tm_year, tm.tm_mon, tm.tm_mday);
      } else {
        JulianToDate(IsoWeekToJulian(tm.tm_year, tmfc.ww), tm.tm_year,
                     tm.tm_mon, tm.tm_mday);
      }
      mask |= kFieldDate;
    } else {
      if (__builtin_sub_overflow(tmfc.ww, 1, &tmfc.ddd) ||
          __builtin_mul_overflow(tmfc.ddd, 7, &tmfc.ddd)) {
        ThrowFieldOverflow(text);
      }
      ++tmfc.ddd;
    }
  }
  if (tmfc.w) {
    if (__builtin_sub_overflow(tmfc.w, 1, &tmfc.dd) ||
        __builtin_mul_overflow(tmfc.dd, 7, &tmfc.dd)) {
      ThrowFieldOverflow(text);
    }
    ++tmfc.dd;
  }
  if (tmfc.dd) {
    tm.tm_mday = tmfc.dd;
    mask |= kFieldDay;
  }
  if (tmfc.mm) {
    tm.tm_mon = tmfc.mm;
    mask |= kFieldMonth;
  }
  if (tmfc.ddd && (tm.tm_mon <= 1 || tm.tm_mday <= 1)) {
    ApplyDayOfYear(tmfc, tm, mask);
  }
  if (__builtin_mul_overflow(tmfc.ms, 1000, &result.fsec)) {
    ThrowFieldOverflow(text);
  }
  if (__builtin_add_overflow(result.fsec, tmfc.us, &result.fsec)) {
    ThrowFieldOverflow(text);
  }
  result.fprec = tmfc.ff;
  if (mask != 0 && !IsValidDate(mask, tm)) {
    ThrowFieldOverflow(text);
  }
  if (tm.tm_hour < 0 || tm.tm_hour >= kHoursPerDay || tm.tm_min < 0 ||
      tm.tm_min >= kMinsPerHour || tm.tm_sec < 0 ||
      tm.tm_sec >= kSecsPerMinute || result.fsec < 0 ||
      result.fsec >= kUsecsPerSec) {
    ThrowFieldOverflow(text);
  }
  if (tmfc.tzsign) {
    if (tmfc.tzh < 0 || tmfc.tzh > kMaxTzDispHour || tmfc.tzm < 0 ||
        tmfc.tzm >= kMinsPerHour) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_TIME_ZONE_DISPLACEMENT_VALUE),
        ERR_MSG("time zone displacement out of range: \"", text, "\""));
    }
    result.has_tz = true;
    result.gmtoffset = (tmfc.tzh * kMinsPerHour + tmfc.tzm) * kSecsPerMinute;
    if (tmfc.tzsign > 0) {
      result.gmtoffset = -result.gmtoffset;
    }
  } else if (tmfc.zone) {
    result.has_tz = tmfc.zone->zone.empty();
    result.gmtoffset = -tmfc.zone->utc_offset;
    result.zone = tmfc.zone->zone;
  }
  return result;
}

constexpr size_t kReadBytes = 2 * civil::kSegmentBytes;
constexpr std::array<char, kReadBytes> kNoText{};

struct TextPlace {
  uint8_t fold = 0xFF;
  uint8_t text = 0;
  uint8_t limit = 0;
  uint8_t slot = civil::kNoDigit;
};

struct ReadPlan {
  civil::ReadLayout layout;
  bool has_clock = false;
  bool has_fraction = false;
  bool half_day = false;
  bool ends_in_digit = false;
};

class ReadPlanner {
 public:
  bool Add(const DchNode& node) {
    if (node.type != NodeType::kAction) {
      const auto text = node.Character();
      return text.size() == 1 && absl::ascii_isascii(text.front()) &&
             Add({.text = static_cast<uint8_t>(text.front())});
    }
    if (HasOrdinal(node.suffix) || (node.suffix & kSuffixFillMode) != 0) {
      return false;
    }
    using enum DchKey;
    switch (node.key->id) {
      case kAm:
      case kPm:
      case kAmLower:
      case kPmLower:
        return AddMeridiem(false);
      case kAmPeriods:
      case kPmPeriods:
      case kAmPeriodsLower:
      case kPmPeriodsLower:
        return AddMeridiem(true);
      case kHh:
      case kHh12:
        _plan.half_day = true;
        return AddDigits(*DigitsOf(kHh24));
      default:
        break;
    }
    const auto run = DigitsOf(node.key->id);
    return run && run->word <= civil::Word::kFraction && AddDigits(*run);
  }

  std::optional<ReadPlan> Finish() {
    constexpr uint32_t kYearSlots = 0xF;
    constexpr uint32_t kHourSlots = 0x3 << civil::kDigitsPerWord;
    if ((_slots & kYearSlots) != kYearSlots ||
        (_plan.half_day && (_slots & kHourSlots) == 0)) {
      return std::nullopt;
    }
    const bool inlined = _size <= duckdb::string_t::INLINE_LENGTH;
    _plan.has_clock = (_slots >> civil::kDigitsPerWord & 0xFF) != 0;
    _plan.has_fraction = (_slots >> civil::kSegmentBytes) != 0;
    if (inlined && _plan.has_fraction) {
      return std::nullopt;
    }
    auto& layout = _plan.layout;
    layout.size = static_cast<uint32_t>(_size);
    for (size_t lane = 0; lane < kReadBytes; ++lane) {
      const auto at = inlined ? civil::PlaceInInlinedText(lane, _size)
                              : civil::PlaceInText(lane, _size);
      const auto place = at ? _places[*at] : TextPlace{};
      layout.fold[lane] = place.fold;
      layout.text[lane] = place.text;
      layout.limit[lane] = place.limit;
      if (place.slot != civil::kNoDigit) {
        const size_t half = lane / civil::kSegmentBytes * civil::kSegmentBytes;
        const size_t slot = place.slot % civil::kSegmentBytes;
        auto& digits = layout.digits[place.slot / civil::kSegmentBytes];
        digits[half + slot] = static_cast<uint8_t>(lane % civil::kSegmentBytes);
      }
    }
    if (inlined) {
      layout.text[0] = layout.text[civil::kSegmentBytes] =
        static_cast<uint8_t>(_size);
    }
    for (const uint32_t slot : {5U, 7U}) {
      layout.defaults[slot] = (_slots >> slot & 1) == 0;
    }
    return _plan;
  }

 private:
  bool Add(const TextPlace& place) {
    if (_size == _places.size()) {
      return false;
    }
    if (place.slot != civil::kNoDigit) {
      if ((_slots >> place.slot & 1) != 0) {
        return false;
      }
      _slots |= 1U << place.slot;
    }
    _plan.ends_in_digit = place.limit == 9;
    _places[_size++] = place;
    return true;
  }

  bool AddDigits(const DigitRun& run) {
    const size_t first =
      static_cast<size_t>(run.word) * civil::kDigitsPerWord + run.first;
    for (size_t i = 0; i < run.count; ++i) {
      if (!Add({
            .text = '0',
            .limit = 9,
            .slot = static_cast<uint8_t>(first + i),
          })) {
        return false;
      }
    }
    return true;
  }

  bool AddMeridiem(bool periods) {
    constexpr uint8_t kIgnoreCase = 0xDF;
    constexpr uint8_t kHalfSlot = 15;
    _plan.half_day = true;
    return Add({
             .fold = kIgnoreCase,
             .text = 'A',
             .limit = 'P' ^ 'A',
             .slot = kHalfSlot,
           }) &&
           (!periods || Add({.text = '.'})) &&
           Add({.fold = kIgnoreCase, .text = 'M'}) &&
           (!periods || Add({.text = '.'}));
  }

  ReadPlan _plan{
    .layout =
      {
        .digits =
          {
            irs::simd::Join(civil::kNoDigits, civil::kNoDigits),
            irs::simd::Join(civil::kNoDigits, civil::kNoDigits),
          },
      },
  };
  std::array<TextPlace, kReadBytes> _places;
  size_t _size = 0;
  uint32_t _slots = 0;
};

std::optional<ReadPlan> PlanRead(std::span<const DchNode> nodes) {
  ReadPlanner planner;
  return absl::c_all_of(nodes,
                        [&](const DchNode& node) { return planner.Add(node); })
           ? planner.Finish()
           : std::nullopt;
}

struct DecimalNumber {
  bool negative = false;
  int32_t scale = 0;
  std::string digits;
};

void StripLeadingZeros(DecimalNumber& number) {
  const auto first = number.digits.find_first_not_of('0');
  number.digits.erase(
    0, first == std::string::npos ? number.digits.size() : first);
  if (number.digits.empty()) {
    number.negative = false;
  }
}

DecimalNumber DecimalFromText(std::string_view text) {
  DecimalNumber number;
  if (text.starts_with('-')) {
    number.negative = true;
    text.remove_prefix(1);
  }
  const auto point = text.find('.');
  number.digits.assign(text.substr(0, point));
  if (point != std::string_view::npos) {
    const auto fraction = text.substr(point + 1);
    number.digits.append(fraction);
    number.scale = static_cast<int32_t>(fraction.size());
  }
  StripLeadingZeros(number);
  return number;
}

void ShiftDecimal(DecimalNumber& number, int32_t places) {
  number.scale -= places;
  if (number.scale < 0) {
    if (!number.digits.empty()) {
      number.digits.append(-number.scale, '0');
    }
    number.scale = 0;
  }
}

void RoundDecimal(DecimalNumber& number, int32_t scale) {
  if (scale >= number.scale) {
    if (!number.digits.empty()) {
      number.digits.append(scale - number.scale, '0');
    }
    number.scale = scale;
    return;
  }
  const auto keep =
    static_cast<int32_t>(number.digits.size()) - (number.scale - scale);
  const bool round_up = keep >= 0 && number.digits[keep] >= '5';
  number.digits.resize(std::max(keep, 0));
  number.scale = scale;
  if (round_up) {
    auto position = number.digits.size();
    while (position > 0 && number.digits[position - 1] == '9') {
      number.digits[--position] = '0';
    }
    if (position == 0) {
      number.digits.insert(number.digits.begin(), '1');
    } else {
      ++number.digits[position - 1];
    }
  }
  StripLeadingZeros(number);
}

void AppendUnsignedDecimal(std::string& out, const DecimalNumber& number) {
  const auto size = static_cast<int32_t>(number.digits.size());
  const int32_t integer_digits = size - number.scale;
  if (integer_digits > 0) {
    out.append(number.digits, 0, integer_digits);
  } else {
    out.push_back('0');
  }
  if (number.scale > 0) {
    out.push_back('.');
    if (integer_digits < 0) {
      out.append(-integer_digits, '0');
    }
    out.append(number.digits, std::max(integer_digits, 0));
  }
}

std::string ScientificDecimal(DecimalNumber number, int32_t scale) {
  int32_t exponent = 0;
  if (!number.digits.empty()) {
    const auto last = static_cast<int32_t>(number.digits.size()) - 1;
    exponent = last - number.scale;
    number.scale = last;
  }
  RoundDecimal(number, std::max(scale, 0));
  std::string out = number.negative ? "-" : "";
  AppendUnsignedDecimal(out, number);
  out.push_back('e');
  out.push_back(exponent < 0 ? '-' : '+');
  if (std::abs(exponent) < 10) {
    out.push_back('0');
  }
  absl::StrAppend(&out, std::abs(exponent));
  return out;
}

int32_t RoundToInt32(DecimalNumber number) {
  RoundDecimal(number, 0);
  if (number.digits.size() > 10) {
    return std::numeric_limits<int32_t>::max();
  }
  int64_t magnitude = 0;
  for (const char digit : number.digits) {
    magnitude = magnitude * 10 + (digit - '0');
  }
  const int64_t value = number.negative ? -magnitude : magnitude;
  if (value < std::numeric_limits<int32_t>::min() ||
      value > std::numeric_limits<int32_t>::max()) {
    return std::numeric_limits<int32_t>::max();
  }
  return static_cast<int32_t>(value);
}

[[noreturn]] void ThrowNumericOverflow(int32_t precision, int32_t scale) {
  const int32_t max_digits = precision - scale;
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
    ERR_MSG("numeric field overflow"),
    ERR_DETAIL("A field with precision ", precision, ", scale ", scale,
               " must round to an absolute value less than ",
               max_digits ? "10^" : "", max_digits ? max_digits : 1, "."));
}

DecimalNumber NumericInput(std::string_view text) {
  if (!absl::c_any_of(text, absl::ascii_isdigit)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION),
      ERR_MSG("invalid input syntax for type numeric: \"", text, "\""));
  }
  return DecimalFromText(text.front() == '-' ? text : text.substr(1));
}

duckdb::hugeint_t DecimalToStorage(DecimalNumber number, uint8_t width,
                                   uint8_t scale) {
  RoundDecimal(number, scale);
  if (number.digits.size() > width) {
    ThrowNumericOverflow(width, scale);
  }
  duckdb::hugeint_t value = 0;
  for (const char digit : number.digits) {
    value = value * int64_t{10} + int64_t{digit - '0'};
  }
  return number.negative ? -value : value;
}

std::string IntToRoman(int32_t number) {
  if (number > 3999 || number < 1) {
    return std::string(kMaxRomanLength, '#');
  }
  std::string result;
  const auto digits = absl::StrCat(number);
  auto position = digits.size();
  for (const char digit : digits) {
    const int32_t index = digit - '1';
    if (index >= 0) {
      if (position == 4) {
        result.append(index + 1, 'M');
      } else if (position == 3) {
        result.append(kRomanHundreds[index]);
      } else if (position == 2) {
        result.append(kRomanTens[index]);
      } else {
        result.append(kRomanOnes[index]);
      }
    }
    --position;
  }
  return result;
}

int32_t RomanValue(char c) {
  if (c == 'I') {
    return 1;
  }
  if (c == 'V') {
    return 5;
  }
  if (c == 'X') {
    return 10;
  }
  if (c == 'L') {
    return 50;
  }
  if (c == 'C') {
    return 100;
  }
  if (c == 'D') {
    return 500;
  }
  if (c == 'M') {
    return 1000;
  }
  return 0;
}

bool IsValidRomanSubtraction(int32_t current, int32_t next) {
  return (current == 1 || current == 10 || current == 100) &&
         next <= current * 10;
}

struct RomanCounts {
  int32_t v = 0;
  int32_t l = 0;
  int32_t d = 0;

  bool Rejects(int32_t value) const {
    return (v && value >= 5) || (l && value >= 50) || (d && value >= 500);
  }

  void Count(char c) {
    if (c == 'V') {
      ++v;
    } else if (c == 'L') {
      ++l;
    } else if (c == 'D') {
      ++d;
    }
  }
};

const char* LastRelevantDecimalDigit(const char* number) {
  const char* p = std::strchr(number, '.');
  if (!p) {
    return nullptr;
  }
  const char* result = p;
  while (*++p != '\0') {
    if (*p != '0') {
      result = p;
    }
  }
  return result;
}

class NumProcessor {
 public:
  NumProcessor(NumDesc& num, bool is_to_char, char* number, char* inout,
               int32_t input_length)
    : _num{num},
      _is_to_char{is_to_char},
      _number{number},
      _number_p{number},
      _inout{inout},
      _inout_p{inout},
      _input_length{input_length} {}

  std::string_view Run(std::span<const NumNode> nodes, int32_t out_pre_spaces,
                       int32_t sign) {
    if (_num.zero_start) {
      --_num.zero_start;
    }
    if (_num.Has(kNumEeee)) {
      if (!_is_to_char) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                        ERR_MSG("\"EEEE\" not supported for input"));
      }
      return _number;
    }
    if (_is_to_char) {
      _sign = sign;
      if (_num.Has(kNumPlus) || _num.Has(kNumMinus)) {
        _sign_wrote = !(_num.Has(kNumPlus) && !_num.Has(kNumMinus));
      } else {
        if (_sign != '-' && _num.Has(kNumFillMode)) {
          _num.flag &= ~kNumBracket;
        }
        _sign_wrote =
          _sign == '+' && _num.Has(kNumFillMode) && !_num.Has(kNumLocaleSign);
        if (_num.lsign == LocaleSign::kPre && _num.pre == _num.pre_lsign_num) {
          _num.lsign = LocaleSign::kPost;
        }
      }
    }
    _num_count = _num.post + _num.pre - 1;
    if (_is_to_char) {
      _out_pre_spaces = out_pre_spaces;
      if (_num.Has(kNumFillMode) && _num.Has(kNumDecimal)) {
        _last_relevant = LastRelevantDecimalDigit(_number);
        if (_last_relevant && _num.zero_end > _out_pre_spaces) {
          const auto last_zero_position =
            std::min(static_cast<int32_t>(std::strlen(_number)) - 1,
                     _num.zero_end - _out_pre_spaces);
          const char* last_zero = _number + last_zero_position;
          if (_last_relevant < last_zero) {
            _last_relevant = last_zero;
          }
        }
      }
      if (!_sign_wrote && _out_pre_spaces == 0) {
        ++_num_count;
      }
    } else {
      _number[0] = ' ';
      _number[1] = '\0';
      _number_p = _number + 1;
    }
    for (const auto& node : nodes) {
      if (!_is_to_char && AtEnd()) {
        break;
      }
      if (node.type != NodeType::kAction) {
        if (_is_to_char) {
          const auto character = node.Character();
          std::memcpy(_inout_p, character.data(), character.size());
          _inout_p += character.size();
        } else {
          _inout_p += CharLength(std::string_view{
            _inout_p, static_cast<size_t>(_inout + _input_length - _inout_p)});
        }
        continue;
      }
      if (Apply(node.key->id)) {
        ++_inout_p;
      }
    }
    if (_is_to_char) {
      return {_inout, _text_end ? _text_end : _inout_p};
    }
    if (*(_number_p - 1) == '.') {
      --_number_p;
    }
    _num.post = _read_post;
    return {_number, _number_p};
  }

 private:
  bool AtEnd() const { return _inout_p >= _inout + _input_length; }

  bool IsPredecimalSpace() const {
    return !_num.Has(kNumZero) && _number == _number_p && *_number == '0' &&
           _num.post != 0;
  }

  bool Apply(NumKey id) {
    switch (id) {
      case NumKey::kNine:
      case NumKey::kZero:
      case NumKey::kDecimalPoint:
      case NumKey::kLocaleDecimal:
        if (_is_to_char) {
          WriteNumberPart(id);
          return false;
        }
        ReadNumberPart(id);
        return true;
      case NumKey::kComma:
      case NumKey::kGroupSeparator:
        if (_is_to_char) {
          if (!_num_in) {
            if (_num.Has(kNumFillMode)) {
              return false;
            }
            *_inout_p = ' ';
          } else {
            *_inout_p = ',';
          }
          return true;
        }
        if (_num.Has(kNumFillMode)) {
          return false;
        }
        return *_inout_p == ',';
      case NumKey::kCurrency:
        if (_is_to_char) {
          *_inout_p = ' ';
          return true;
        }
        EatNonDataChars(1);
        return false;
      case NumKey::kRomanUpper:
      case NumKey::kRomanLower:
        if (_is_to_char) {
          WriteRoman(id == NumKey::kRomanLower);
          return false;
        }
        ReadRoman();
        return false;
      case NumKey::kOrdinalUpper:
      case NumKey::kOrdinalLower:
        if (_num.Has(kNumRoman) || *_number == '#' || _sign == '-' ||
            _num.Has(kNumDecimal)) {
          return false;
        }
        if (_is_to_char) {
          const auto suffix =
            OrdinalSuffix(_number, id == NumKey::kOrdinalUpper);
          std::memcpy(_inout_p, suffix.data(), suffix.size());
          _inout_p += suffix.size();
          return false;
        }
        EatNonDataChars(2);
        return false;
      case NumKey::kMinus:
        return ApplySign('-');
      case NumKey::kPlus:
        return ApplySign('+');
      case NumKey::kPlusMinus:
        if (_is_to_char) {
          if (_sign == 0) {
            EndText(_inout_p);
          }
          *_inout_p = static_cast<char>(_sign);
          return true;
        }
        if (*_inout_p == '-' || *_inout_p == '+') {
          *_number = *_inout_p;
          return true;
        }
        EatNonDataChars(1);
        return false;
      case NumKey::kBlank:
      case NumKey::kIsoCurrency:
      case NumKey::kFillMode:
      case NumKey::kAngleBrackets:
      case NumKey::kSpell:
      case NumKey::kLocaleSign:
      case NumKey::kMultiplier:
        return false;
      case NumKey::kEeee:
        SDB_UNREACHABLE();
    }
  }

  bool ApplySign(char symbol) {
    if (_is_to_char) {
      if (_sign == symbol) {
        *_inout_p = symbol;
      } else if (_num.Has(kNumFillMode)) {
        return false;
      } else {
        *_inout_p = ' ';
      }
      return true;
    }
    if (*_inout_p == symbol) {
      *_number = symbol;
      return true;
    }
    EatNonDataChars(1);
    return false;
  }

  void WriteRoman(bool lower) {
    const std::string_view roman{_number_p};
    if (!_num.Has(kNumFillMode) &&
        roman.size() < static_cast<size_t>(kMaxRomanLength)) {
      const auto padding = kMaxRomanLength - roman.size();
      std::memset(_inout_p, ' ', padding);
      _inout_p += padding;
    }
    for (const char c : roman) {
      *_inout_p++ = lower ? absl::ascii_tolower(c) : c;
    }
  }

  void ReadRoman() {
    const auto value = RomanToInt();
    if (value < 0) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION),
                      ERR_MSG("invalid Roman numeral"));
    }
    const auto digits = absl::StrCat(value);
    std::memcpy(_number_p, digits.data(), digits.size());
    _number_p += digits.size();
    _num.pre = static_cast<int32_t>(digits.size());
    _num.post = 0;
  }

  void EndText(const char* end) {
    if (!_text_end) {
      _text_end = end;
    }
  }

  void AppendSign() { *_inout_p++ = _sign == '-' ? '-' : '+'; }

  void WriteNumberPart(NumKey id) {
    if (_num.Has(kNumRoman)) {
      return;
    }
    _num_in = false;
    if (!_sign_wrote &&
        (_num_curr >= _out_pre_spaces ||
         (_num.Has(kNumZero) && _num.zero_start == _num_curr)) &&
        (!IsPredecimalSpace() || (_last_relevant && *_last_relevant == '.'))) {
      if (_num.Has(kNumLocaleSign)) {
        if (_num.lsign == LocaleSign::kPre) {
          AppendSign();
          _sign_wrote = true;
        }
      } else if (_num.Has(kNumBracket)) {
        *_inout_p++ = _sign == '+' ? ' ' : '<';
        _sign_wrote = true;
      } else if (_sign == '+') {
        if (!_num.Has(kNumFillMode)) {
          *_inout_p++ = ' ';
        }
        _sign_wrote = true;
      } else {
        *_inout_p++ = '-';
        _sign_wrote = true;
      }
    }
    if (_num_curr < _out_pre_spaces &&
        (_num.zero_start > _num_curr || !_num.Has(kNumZero))) {
      if (!_num.Has(kNumFillMode)) {
        *_inout_p++ = ' ';
      }
    } else if (_num.Has(kNumZero) && _num_curr < _out_pre_spaces) {
      *_inout_p++ = '0';
      _num_in = true;
    } else {
      const char digit = *_number_p;
      if (digit == '.') {
        *_inout_p++ = '.';
      } else if (!_last_relevant || _number_p <= _last_relevant ||
                 id == NumKey::kZero) {
        if (IsPredecimalSpace()) {
          if (!_num.Has(kNumFillMode)) {
            *_inout_p++ = ' ';
          } else if (*_last_relevant == '.') {
            *_inout_p++ = '0';
          }
        } else {
          *_inout_p++ = digit;
          _num_in = true;
        }
      }
      if (digit != '\0') {
        ++_number_p;
      } else if (_num_in) {
        EndText(_inout_p - 1);
      }
    }
    int32_t end =
      _num_count + (_out_pre_spaces ? 1 : 0) + (_num.Has(kNumDecimal) ? 1 : 0);
    if (_last_relevant && _last_relevant == _number_p) {
      end = _num_curr;
    }
    if (_num_curr + 1 == end) {
      if (_sign_wrote && _num.Has(kNumBracket)) {
        *_inout_p++ = _sign == '+' ? ' ' : '>';
      } else if (_num.Has(kNumLocaleSign) && _num.lsign == LocaleSign::kPost) {
        AppendSign();
      }
    }
    ++_num_curr;
  }

  void ReadNumberPart(NumKey id) {
    bool is_read = false;
    if (*_inout_p == ' ') {
      ++_inout_p;
    }
    if (AtEnd()) {
      return;
    }
    if (*_number == ' ' && (id == NumKey::kZero || id == NumKey::kNine) &&
        _read_pre + _read_post == 0) {
      if (_num.Has(kNumLocaleSign) && _num.lsign == LocaleSign::kPre) {
        if (*_inout_p == '-' || *_inout_p == '+') {
          *_number = *_inout_p++;
        }
      } else if (*_inout_p == '-' ||
                 (_num.Has(kNumBracket) && *_inout_p == '<')) {
        *_number = '-';
        ++_inout_p;
      } else if (*_inout_p == '+') {
        *_number = '+';
        ++_inout_p;
      }
    }
    if (AtEnd()) {
      return;
    }
    if (absl::ascii_isdigit(*_inout_p)) {
      if (_read_dec && _read_post == _num.post) {
        return;
      }
      *_number_p++ = *_inout_p;
      if (_read_dec) {
        ++_read_post;
      } else {
        ++_read_pre;
      }
      is_read = true;
    } else if (_num.Has(kNumDecimal) && !_read_dec && *_inout_p == '.') {
      *_number_p++ = '.';
      _read_dec = true;
      is_read = true;
    }
    if (*_number != ' ' || _read_pre + _read_post == 0) {
      return;
    }
    if (_num.Has(kNumLocaleSign) && is_read &&
        _inout_p + 1 < _inout + _input_length &&
        !absl::ascii_isdigit(*(_inout_p + 1))) {
      char* position = _inout_p++;
      if (*_inout_p == '-' || *_inout_p == '+') {
        *_number = *_inout_p;
      } else {
        _inout_p = position;
      }
    } else if (!is_read && !_num.Has(kNumLocaleSign) &&
               (_num.Has(kNumPlus) || _num.Has(kNumMinus)) &&
               (*_inout_p == '-' || *_inout_p == '+')) {
      *_number = *_inout_p;
    }
  }

  void EatNonDataChars(int32_t count) {
    const std::string_view data_chars{"0123456789.,+-"};
    for (; count > 0 && !AtEnd(); --count) {
      if (data_chars.find(*_inout_p) != std::string_view::npos) {
        break;
      }
      _inout_p += CharLength(std::string_view{
        _inout_p, static_cast<size_t>(_inout + _input_length - _inout_p)});
    }
  }

  int32_t RomanToInt() {
    std::array<char, kMaxRomanLength> chars;
    std::array<int32_t, kMaxRomanLength> values;
    while (!AtEnd() && absl::ascii_isspace(*_inout_p)) {
      ++_inout_p;
    }
    int32_t length = 0;
    for (; length < kMaxRomanLength && !AtEnd(); ++length) {
      const char c = absl::ascii_toupper(*_inout_p);
      const auto value = RomanValue(c);
      if (value == 0) {
        break;
      }
      chars[length] = c;
      values[length] = value;
      ++_inout_p;
    }
    if (length == 0) {
      return -1;
    }
    int32_t result = 0;
    int32_t repeat_count = 1;
    RomanCounts counts;
    bool subtraction = false;
    int32_t last_subtracted = 0;
    for (int32_t i = 0; i < length; ++i) {
      const char current = chars[i];
      const int32_t current_value = values[i];
      if ((subtraction && current_value >= last_subtracted) ||
          counts.Rejects(current_value)) {
        return -1;
      }
      counts.Count(current);
      if (i == length - 1) {
        result += current_value;
        continue;
      }
      const char next = chars[i + 1];
      const int32_t next_value = values[i + 1];
      if (current_value < next_value) {
        if (!IsValidRomanSubtraction(current_value, next_value) ||
            repeat_count > 1 || counts.Rejects(next_value)) {
          return -1;
        }
        counts.Count(next);
        ++i;
        repeat_count = 1;
        subtraction = true;
        last_subtracted = current_value;
        result += next_value - current_value;
      } else {
        if (current == next) {
          if (++repeat_count > 3) {
            return -1;
          }
        } else {
          repeat_count = 1;
        }
        result += current_value;
      }
    }
    return result;
  }

  NumDesc& _num;
  int32_t _sign = 0;
  bool _is_to_char;
  bool _sign_wrote = false;
  bool _num_in = false;
  bool _read_dec = false;
  int32_t _num_curr = 0;
  int32_t _out_pre_spaces = 0;
  int32_t _read_post = 0;
  int32_t _read_pre = 0;
  char* _number;
  char* _number_p;
  char* _inout;
  char* _inout_p;
  const char* _text_end = nullptr;
  const char* _last_relevant = nullptr;
  int32_t _input_length;
  int32_t _num_count = 0;
};

struct NumberText {
  std::string number;
  int32_t out_pre_spaces = 0;
  int32_t sign = 0;
};

void FitDigits(NumberText& text, const NumDesc& num, size_t pre_length) {
  const auto length = static_cast<int32_t>(pre_length);
  if (length < num.pre) {
    text.out_pre_spaces = num.pre - length;
  } else if (length > num.pre) {
    text.number.assign(num.pre + num.post + 1, '#');
    text.number[num.pre] = '.';
  }
}

void SetSignedDigits(NumberText& text, std::string digits) {
  text.sign = '+';
  if (digits.starts_with('-')) {
    text.sign = '-';
    digits.erase(0, 1);
  }
  text.number = std::move(digits);
}

void SetInteger(NumberText& text, int64_t value, int32_t zeros = 0) {
  using Text = duckdb::NumberText;
  const auto magnitude = Text::Magnitude(value);
  const auto digits = Text::Digits(magnitude);
  text.sign = value < 0 ? '-' : '+';
  text.number.resize(digits + zeros, '0');
  Text::Portable::WriteUnsignedExact(magnitude, digits, text.number.data());
}

enum class FloatStyle : uint8_t {
  kFixed,
  kExponent,
};

std::string FormatFloat(double value, int32_t precision, FloatStyle style) {
  if (std::isnan(value)) {
    return "NaN";
  }
  std::string out;
  if (std::signbit(value)) {
    out.push_back('-');
    value = -value;
  } else if (style == FloatStyle::kExponent) {
    out.push_back(' ');
  }
  if (std::isinf(value)) {
    out.append("Infinity");
    return out;
  }
  constexpr int32_t kMaxPrecision = 350;
  const auto digits = std::min(std::max(precision, 0), kMaxPrecision);
  switch (style) {
    case FloatStyle::kFixed: {
      absl::StrAppendFormat(&out, "%.*f", digits, value);
      break;
    }
    case FloatStyle::kExponent: {
      absl::StrAppendFormat(&out, "%.*e", digits, value);
      if (precision > digits) {
        out.insert(out.rfind('e'), precision - digits, '0');
      }
      break;
    }
  }
  return out;
}

std::string SignedScientific(const DecimalNumber& number, int32_t scale) {
  auto text = ScientificDecimal(number, scale);
  if (!text.starts_with('-')) {
    text.insert(text.begin(), ' ');
  }
  return text;
}

void AppendZeroFraction(NumberText& text, const NumDesc& num) {
  const auto pre_length = text.number.size();
  if (num.post) {
    text.number.push_back('.');
    text.number.append(num.post, '0');
  }
  FitDigits(text, num, pre_length);
}

NumberText PrepareDecimal(DecimalNumber number, NumDesc& num) {
  NumberText text;
  if (num.Has(kNumRoman)) {
    text.number = IntToRoman(RoundToInt32(std::move(number)));
    return text;
  }
  if (num.Has(kNumEeee)) {
    text.number = SignedScientific(number, num.post);
    return text;
  }
  if (num.Has(kNumMulti)) {
    ShiftDecimal(number, num.multi);
    num.pre += num.multi;
  }
  RoundDecimal(number, num.post);
  text.sign = number.negative ? '-' : '+';
  AppendUnsignedDecimal(text.number, number);
  FitDigits(text, num, std::min(text.number.find('.'), text.number.size()));
  return text;
}

NumberText PrepareInt32(int32_t value, NumDesc& num) {
  NumberText text;
  if (num.Has(kNumRoman)) {
    text.number = IntToRoman(value);
    return text;
  }
  if (num.Has(kNumEeee)) {
    text.number =
      FormatFloat(static_cast<double>(value), num.post, FloatStyle::kExponent);
    return text;
  }
  int64_t shifted = value;
  int32_t zeros = 0;
  if (num.Has(kNumMulti)) {
    constexpr std::array<int64_t, 10> kPowers = {
      1, 10, 100, 1000, 10000, 100000, 1000000, 10000000, 100000000, 1000000000,
    };
    const auto step = std::min<int32_t>(num.multi, kPowers.size() - 1);
    shifted *= kPowers[step];
    zeros = value == 0 ? 0 : num.multi - step;
    num.pre += num.multi;
  }
  SetInteger(text, shifted, zeros);
  AppendZeroFraction(text, num);
  return text;
}

[[noreturn]] void ThrowBigintOutOfRange() {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
                  ERR_MSG("bigint out of range"));
}

NumberText PrepareInt64(int64_t value, NumDesc& num) {
  NumberText text;
  if (num.Has(kNumRoman)) {
    const bool fits = value >= std::numeric_limits<int32_t>::min() &&
                      value <= std::numeric_limits<int32_t>::max();
    text.number = IntToRoman(fits ? static_cast<int32_t>(value)
                                  : std::numeric_limits<int32_t>::max());
    return text;
  }
  if (num.Has(kNumEeee)) {
    text.number =
      SignedScientific(DecimalFromText(absl::StrCat(value)), num.post);
    return text;
  }
  if (num.Has(kNumMulti)) {
    const double multiplier = std::rint(std::pow(10.0, num.multi));
    const auto limit =
      -static_cast<double>(std::numeric_limits<int64_t>::min());
    if (multiplier >= limit ||
        __builtin_mul_overflow(value, static_cast<int64_t>(multiplier),
                               &value)) {
      ThrowBigintOutOfRange();
    }
    num.pre += num.multi;
  }
  SetInteger(text, value);
  AppendZeroFraction(text, num);
  return text;
}

template<typename T>
NumberText PrepareFloat(T value, NumDesc& num) {
  constexpr int32_t max_digits = std::numeric_limits<T>::digits10;
  NumberText text;
  if (num.Has(kNumRoman)) {
    const T rounded = static_cast<T>(std::rint(value));
    const auto lower = static_cast<T>(std::numeric_limits<int32_t>::min());
    const bool fits =
      !std::isnan(rounded) && rounded >= lower && rounded < -lower;
    text.number = IntToRoman(fits ? static_cast<int32_t>(rounded)
                                  : std::numeric_limits<int32_t>::max());
    return text;
  }
  if (num.Has(kNumEeee)) {
    if (std::isnan(value) || std::isinf(value)) {
      text.number.assign(num.pre + num.post + 6, '#');
      text.number[0] = ' ';
      text.number[num.pre + 1] = '.';
    } else {
      text.number = FormatFloat(value, num.post, FloatStyle::kExponent);
    }
    return text;
  }
  T scaled = value;
  if (num.Has(kNumMulti)) {
    scaled = value * static_cast<T>(std::pow(10.0, num.multi));
    num.pre += num.multi;
  }
  const auto pre_digits = static_cast<int32_t>(
    FormatFloat(std::fabs(scaled), 0, FloatStyle::kFixed).size());
  if (pre_digits >= max_digits) {
    num.post = 0;
  } else if (pre_digits + num.post > max_digits) {
    num.post = max_digits - pre_digits;
  }
  SetSignedDigits(text, FormatFloat(scaled, num.post, FloatStyle::kFixed));
  FitDigits(text, num, std::min(text.number.find('.'), text.number.size()));
  return text;
}

struct WriteTemplate {
  struct OffsetPlan {
    int64_t offset;
    std::optional<WritePlan> plan;
  };

  explicit WriteTemplate(std::string_view text)
    : nodes{ParsedFormat<DchKeyword>{text}.nodes},
      has_zone{absl::c_any_of(nodes, [](const DchNode& node) {
        return node.type == NodeType::kAction && IsZoneKey(node.key->id);
      })} {}

  const WritePlan* PlanFor(bool is_interval, const TmToChar& constants) {
    const int64_t offset = has_zone ? constants.tm_gmtoff : 0;
    auto it = absl::c_find_if(
      plans, [&](const OffsetPlan& known) { return known.offset == offset; });
    if (it == plans.end()) {
      it = plans.insert(it, {offset, PlanWrite(nodes, is_interval, constants)});
    }
    return it->plan ? &*it->plan : nullptr;
  }

  std::vector<DchNode> nodes;
  std::vector<OffsetPlan> plans;
  bool has_zone;
};

struct ReadTemplate {
  explicit ReadTemplate(std::string_view text)
    : nodes{ParsedFormat<DchKeyword>{text}.nodes}, plan{PlanRead(nodes)} {}

  std::vector<DchNode> nodes;
  std::optional<ReadPlan> plan;
};

template<typename Format>
class FormatCache {
 public:
  Format& Get(std::string_view text) {
    if (!_format || text != _text) {
      _format.emplace(text);
      _text.assign(text);
    }
    return *_format;
  }

 private:
  std::string _text;
  std::optional<Format> _format;
};

[[noreturn]] void ThrowTimestampOutOfRange() {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATETIME_VALUE_OUT_OF_RANGE),
                  ERR_MSG("timestamp out of range"));
}

enum class ZoneAbbreviation : uint8_t {
  kUtc,
  kGmt,
  kOffset,
};

ZoneAbbreviation ClassifyZone(std::string_view id) {
  if (absl::c_linear_search(kUtcZoneIds, id)) {
    return ZoneAbbreviation::kUtc;
  }
  if (absl::c_linear_search(kGmtZoneIds, id)) {
    return ZoneAbbreviation::kGmt;
  }
  return ZoneAbbreviation::kOffset;
}

int64_t ToWall(int64_t instant, int64_t offset) {
  int64_t wall = 0;
  if (__builtin_add_overflow(instant, offset, &wall) ||
      !duckdb::timestamp_t{wall}.IsFinite()) {
    ThrowTimestampOutOfRange();
  }
  return wall;
}

class SessionZone {
 public:
  explicit SessionZone(const duckdb::ICUDateFunc::BindData& info)
    : _calendar{info.calendar->Copy()},
      _lut{info.lut},
      _abbreviation{ClassifyZone(info.calendar->GetTimeZone().GetId())} {}

  int64_t Offset(int64_t instant) const {
    int64_t offset = 0;
    if (_lut && _lut->TryOffset(instant, offset)) {
      return offset;
    }
    int32_t raw = 0;
    int32_t dst = 0;
    _calendar->GetTimeZone().GetOffset(
      duckdb::DateTrunc::FloorDiv<int64_t>(instant, 1000), raw, dst);
    return int64_t{(raw + dst) / 1000} * kUsecsPerSec;
  }

  int64_t Resolve(int64_t wall) {
    int64_t instant = 0;
    if (_lut && _lut->TryResolve(wall, instant)) {
      return instant;
    }
    return duckdb::ICUDateFunc::FromNaive(_calendar.get(),
                                          duckdb::timestamp_t{wall})
      .value;
  }

  bool ToWalls(std::span<int64_t> instants, int64_t* offsets) const {
    if (const auto offset = CommonOffset(instants)) {
      for (auto& instant : instants) {
        instant += *offset;
      }
      std::fill_n(offsets, instants.size(), *offset);
      return true;
    }
    for (size_t i = 0; i < instants.size(); ++i) {
      offsets[i] = 0;
      if (!duckdb::timestamp_t{instants[i]}.IsFinite()) {
        continue;
      }
      offsets[i] = Offset(instants[i]);
      instants[i] = ToWall(instants[i], offsets[i]);
    }
    return false;
  }

  void ToInstants(std::span<int64_t> walls) {
    if (const auto offset = CommonOffset(walls)) {
      for (auto& wall : walls) {
        wall -= *offset;
      }
      return;
    }
    for (auto& wall : walls) {
      wall = Resolve(wall);
    }
  }

  std::string_view Abbreviation(int64_t offset) {
    switch (_abbreviation) {
      case ZoneAbbreviation::kUtc:
        return "UTC";
      case ZoneAbbreviation::kGmt:
        return "GMT";
      case ZoneAbbreviation::kOffset:
        break;
    }
    const auto magnitude = std::abs(offset);
    char* out = _offset_text.data();
    *out++ = offset >= 0 ? '+' : '-';
    out = WriteNumber(out, magnitude / kSecsPerHour, 2);
    if (magnitude % kSecsPerHour != 0) {
      out = WriteNumber(out, magnitude % kSecsPerHour / kSecsPerMinute, 2);
    }
    if (magnitude % kSecsPerMinute != 0) {
      out = WriteNumber(out, magnitude % kSecsPerMinute, 2);
    }
    return {_offset_text.data(), out};
  }

 private:
  std::optional<int64_t> CommonOffset(std::span<const int64_t> values) const {
    int64_t first = values.front();
    int64_t last = values.front();
    for (const auto value : values) {
      first = std::min(first, value);
      last = std::max(last, value);
    }
    int64_t offset = 0;
    if (!_lut || first < civil::kFirstMicros + kUsecsPerDay ||
        last > civil::kLastMicros - kUsecsPerDay ||
        !_lut->TryCommonOffset(first - kUsecsPerDay, last + kUsecsPerDay,
                               offset)) {
      return std::nullopt;
    }
    return offset;
  }

  std::unique_ptr<duckdb::Calendar> _calendar;
  std::shared_ptr<const duckdb::ZoneLUT> _lut;
  ZoneAbbreviation _abbreviation;
  std::array<char, kDchMaxItemSize> _offset_text;
};

struct FormattingState final : duckdb::FunctionLocalState {
  FormatCache<WriteTemplate> write_templates;
  FormatCache<ReadTemplate> read_templates;
  FormatCache<ParsedFormat<NumKeyword>> number_formats;
  std::string output;
  std::string input;
  std::string number;
  std::optional<SessionZone> zone;
  const duckdb::ICUDateFunc::BindData* bind_data = nullptr;
  std::optional<duckdb::ICUDateFunc::CalendarCacheState> named_zones;

  int64_t ResolveIn(std::string_view name, int64_t wall) {
    if (!named_zones) {
      named_zones.emplace(*bind_data);
    }
    return duckdb::ICUDateFunc::FromNaive(named_zones->GetCalendar(name),
                                          duckdb::timestamp_t{wall})
      .value;
  }
};

FormattingState& GetFormattingState(duckdb::ExpressionState& state) {
  return irs::utils::downCast<FormattingState>(
    *duckdb::ExecuteFunctionState::GetFunctionState(state));
}

std::unique_ptr<duckdb::FunctionLocalState> InitFormattingState(
  duckdb::ExpressionState&, const duckdb::BoundFunctionExpression&,
  duckdb::FunctionData*) {
  return std::make_unique<FormattingState>();
}

std::unique_ptr<duckdb::FunctionLocalState> InitZonedFormattingState(
  duckdb::ExpressionState&, const duckdb::BoundFunctionExpression&,
  duckdb::FunctionData* bind_data) {
  auto state = std::make_unique<FormattingState>();
  state->bind_data =
    &irs::utils::downCast<duckdb::ICUDateFunc::BindData>(*bind_data);
  state->zone.emplace(*state->bind_data);
  return state;
}

TmToChar TimestampToTm(int64_t wall) {
  TmToChar tm;
  duckdb::dtime_t time;
  duckdb::Timestamp::Convert(duckdb::timestamp_t{wall}, tm.date, time);
  duckdb::Date::Convert(tm.date, tm.tm_year, tm.tm_mon, tm.tm_mday);
  int32_t hour = 0;
  duckdb::Time::Convert(time, hour, tm.tm_min, tm.tm_sec, tm.fsec);
  tm.tm_hour = hour;
  return tm;
}

TmToChar IntervalToTm(duckdb::interval_t span) {
  TmToChar tm;
  tm.tm_year = span.months / kMonthsPerYear;
  tm.tm_mon = span.months % kMonthsPerYear;
  tm.tm_mday = span.days;
  int64_t time = span.micros;
  tm.tm_hour = time / kUsecsPerHour;
  time -= tm.tm_hour * kUsecsPerHour;
  tm.tm_min = static_cast<int32_t>(time / kUsecsPerMinute);
  time -= tm.tm_min * kUsecsPerMinute;
  tm.tm_sec = static_cast<int32_t>(time / kUsecsPerSec);
  tm.fsec = static_cast<int32_t>(time - tm.tm_sec * kUsecsPerSec);
  return tm;
}

duckdb::string_t FormatRow(duckdb::ArenaAllocator& heap,
                           std::span<const DchNode> nodes, bool is_interval,
                           const TmToChar& tm) {
  const auto max_size = nodes.size() * kDchMaxItemSize;
  return duckdb::StringVector::WriteToHeap(heap, max_size, [&](char* out) {
    const auto size =
      static_cast<size_t>(DchToChar(nodes, is_interval, tm, out) - out);
    SDB_ASSERT(size <= max_size);
    return size;
  });
}

void FormatRows(const WritePlan& plan, civil::RowWords& words, int64_t* micros,
                size_t rows, duckdb::ArenaAllocator& heap,
                duckdb::string_t* out) {
  const auto rounded = duckdb::AlignValue<size_t, civil::kRowStep>(rows);
  std::fill(micros + rows, micros + rounded, micros[0]);
  words.Fill(micros, rounded, plan.words);
  civil::WordColumns digits;
  absl::c_transform(plan.digit_words, digits.begin(),
                    [&](civil::Word word) { return words[word]; });
  const bool wide = plan.digit_word_count > 2;
  const bool inlined = plan.size <= duckdb::string_t::INLINE_LENGTH;
  if (plan.tables.empty()) {
    const size_t bytes =
      inlined ? 0 : rounded * plan.size + civil::kSegmentBytes;
    civil::WriteFixedRows(digits, wide, rounded, plan.segments, plan.size,
                          reinterpret_cast<char*>(heap.Allocate(bytes)), out);
    heap.ShrinkHead(inlined ? 0 : bytes - rows * plan.size);
    return;
  }
  std::array<char, civil::kMaxRows * duckdb::string_t::INLINE_LENGTH +
                     civil::kSegmentBytes>
    inlined_text;
  const size_t bytes = rows * plan.size + civil::kSegmentBytes;
  char* const text = inlined ? inlined_text.data()
                             : reinterpret_cast<char*>(heap.Allocate(bytes));
  std::array<uint32_t, civil::kMaxRows> sizes;
  const char* const end = civil::WriteRows(digits, wide, words, rows,
                                           plan.segments, text, sizes.data());
  if (!inlined) {
    heap.ShrinkHead(static_cast<size_t>(text + bytes - end));
  }
  const char* begin = text;
  for (size_t i = 0; i < rows; ++i) {
    out[i] = duckdb::string_t{begin, sizes[i]};
    begin += sizes[i];
  }
}

using RowList = std::array<uint16_t, civil::kMaxRows>;

constexpr RowList kAllRows = [] {
  RowList rows;
  std::iota(rows.begin(), rows.end(), uint16_t{0});
  return rows;
}();

size_t TakeIrregular(std::span<int64_t> micros, const WritePlan& plan,
                     RowList& irregular) {
  const auto first = plan.first;
  const auto last = plan.last;
  bool regular = true;
  for (const auto value : micros) {
    regular &= civil::IsWithin(value, first, last);
  }
  if (regular) {
    return 0;
  }
  size_t count = 0;
  for (size_t i = 0; i < micros.size(); ++i) {
    const bool taken = !civil::IsWithin(micros[i], first, last);
    irregular[count] = static_cast<uint16_t>(i);
    count += taken;
    micros[i] = taken ? first : micros[i];
  }
  return count;
}

template<typename Same, typename Write>
void ForEachGroup(std::span<uint16_t> rows, Same&& same, Write&& write) {
  RowList group;
  while (!rows.empty()) {
    const auto first = rows.front();
    size_t size = 0;
    size_t rest = 0;
    for (const auto row : rows) {
      if (same(first, row)) {
        group[size++] = row;
      } else {
        rows[rest++] = row;
      }
    }
    write(std::span<const uint16_t>{group.data(), size});
    rows = rows.first(rest);
  }
}

template<typename T>
constexpr bool kIsInterval =
  std::is_same_v<T, duckdb::interval_t> || std::is_same_v<T, duckdb::dtime_t>;

template<typename T>
int64_t MicrosOf(const T& value) {
  if constexpr (std::is_same_v<T, duckdb::interval_t>) {
    return value.micros;
  } else {
    return value.value;
  }
}

template<typename T>
TmToChar ToTm(const T& value, const TmToChar& zone) {
  if constexpr (std::is_same_v<T, duckdb::interval_t>) {
    return IntervalToTm(value);
  } else if constexpr (std::is_same_v<T, duckdb::dtime_t>) {
    return IntervalToTm({.months = 0, .days = 0, .micros = value.value});
  } else {
    auto tm = TimestampToTm(value.value + zone.tm_gmtoff * kUsecsPerSec);
    tm.tm_gmtoff = zone.tm_gmtoff;
    tm.tzn = zone.tzn;
    return tm;
  }
}

template<typename T>
void ToCharFunction(duckdb::DataChunk& args, duckdb::ExpressionState& state,
                    duckdb::Vector& result) {
  auto& local = GetFormattingState(state);
  auto& templates = local.write_templates;
  auto& heap = duckdb::StringVector::GetStringAllocator(result);
  auto* const texts =
    duckdb::FlatVector::GetDataMutable<duckdb::string_t>(result);
  auto& validity = duckdb::FlatVector::ValidityMutable(result);
  std::array<duckdb::UnifiedVectorFormat, 2> inputs;
  args.data[0].ToUnifiedFormat(inputs[0]);
  args.data[1].ToUnifiedFormat(inputs[1]);
  const auto* const values = duckdb::UnifiedVectorFormat::GetData<T>(inputs[0]);
  const auto* const formats =
    duckdb::UnifiedVectorFormat::GetData<duckdb::string_t>(inputs[1]);
  const bool one_format =
    args.data[1].GetVectorType() == duckdb::VectorType::CONSTANT_VECTOR &&
    !formats->Empty();
  civil::RowWords words;
  civil::Column<int64_t> micros;
  civil::Column<int64_t> group_micros;
  std::array<int64_t, civil::kMaxRows> offsets{};
  std::array<duckdb::string_t, civil::kMaxRows> group_texts;
  for (size_t begin = 0; begin < args.size(); begin += civil::kMaxRows) {
    const auto count = std::min<size_t>(civil::kMaxRows, args.size() - begin);
    const auto value_of = [&](size_t row) -> const T& {
      return values[inputs[0].sel->get_index(begin + row)];
    };
    const auto format_of = [&](size_t row) {
      return formats[inputs[1].sel->get_index(begin + row)].AsView();
    };
    for (size_t row = 0; row < count; ++row) {
      micros[row] = MicrosOf(value_of(row));
    }
    auto rows = kAllRows;
    size_t used = count;
    if (!one_format || !inputs[0].validity.CannotHaveNull()) {
      used = 0;
      for (size_t row = 0; row < count; ++row) {
        const auto format_row = inputs[1].sel->get_index(begin + row);
        if (inputs[0].validity.RowIsValid(
              inputs[0].sel->get_index(begin + row)) &&
            inputs[1].validity.RowIsValid(format_row) &&
            !formats[format_row].Empty()) {
          rows[used++] = static_cast<uint16_t>(row);
        } else {
          validity.SetInvalid(begin + row);
        }
      }
      if (used == 0) {
        continue;
      }
      const auto filler = micros[rows.front()];
      for (size_t row = 0; used != count && row < count; ++row) {
        micros[row] = validity.RowIsValid(begin + row) ? micros[row] : filler;
      }
    }
    bool one_offset = true;
    if constexpr (std::is_same_v<T, duckdb::timestamp_tz_t>) {
      one_offset = local.zone->ToWalls({micros.data(), count}, offsets.data());
    }
    const auto write = [&](std::span<const uint16_t> group) {
      auto* walls = micros.data();
      auto* out = texts + begin;
      if (group.size() != count) {
        for (size_t i = 0; i < group.size(); ++i) {
          group_micros[i] = micros[group[i]];
        }
        walls = group_micros.data();
      }
      if (group.size() != count || count % civil::kRowStep != 0) {
        out = group_texts.data();
      }
      auto& format = templates.Get(format_of(group.front()));
      TmToChar zone;
      zone.tm_year = 2000;
      zone.tm_gmtoff = offsets[group.front()] / kUsecsPerSec;
      if (local.zone) {
        zone.tzn = local.zone->Abbreviation(zone.tm_gmtoff);
      }
      auto irregular = kAllRows;
      size_t irregular_count = group.size();
      if (const auto* const plan = format.PlanFor(kIsInterval<T>, zone)) {
        irregular_count =
          TakeIrregular({walls, group.size()}, *plan, irregular);
        FormatRows(*plan, words, walls, group.size(), heap, out);
      }
      for (const auto index : std::span{irregular}.first(irregular_count)) {
        const size_t row = group[index];
        if (!validity.RowIsValid(begin + row)) {
          continue;
        }
        if (!duckdb::Value::IsFinite(value_of(row))) {
          validity.SetInvalid(begin + row);
          continue;
        }
        zone.tm_gmtoff = offsets[row] / kUsecsPerSec;
        out[index] = FormatRow(heap, format.nodes, kIsInterval<T>,
                               ToTm(value_of(row), zone));
      }
      for (size_t i = 0; out != texts + begin && i < group.size(); ++i) {
        texts[begin + group[i]] = out[i];
      }
    };
    if (one_format &&
        (one_offset || !templates.Get(formats->AsView()).has_zone)) {
      write(std::span{kAllRows}.first(count));
      continue;
    }
    ForEachGroup(
      std::span{rows}.first(used),
      [&](size_t a, size_t b) {
        return offsets[a] == offsets[b] &&
               (one_format || format_of(a) == format_of(b));
      },
      write);
  }
}

template<typename T, typename Prepare>
void NumberToChar(duckdb::DataChunk& args, duckdb::ExpressionState& state,
                  duckdb::Vector& result, Prepare prepare) {
  auto& local = GetFormattingState(state);
  const auto convert = [&](T value, std::string_view format,
                           const ParsedFormat<NumKeyword>& parsed) {
    if (format.empty()) {
      return duckdb::string_t{""};
    }
    auto num = parsed.num;
    auto text = prepare(value, num);
    local.output.assign(
      format.size() * kNumMaxItemSize + text.number.size() + 2, '\0');
    NumProcessor processor{num, true, text.number.data(), local.output.data(),
                           0};
    return duckdb::StringVector::AddString(
      result, processor.Run(parsed.nodes, text.out_pre_spaces, text.sign));
  };
  auto& formats = args.data[1];
  if (formats.GetVectorType() == duckdb::VectorType::CONSTANT_VECTOR &&
      !duckdb::ConstantVector::IsNull(formats)) {
    const auto format =
      duckdb::ConstantVector::GetData<duckdb::string_t>(formats)->AsView();
    const auto& parsed = local.number_formats.Get(format);
    duckdb::UnaryExecutor::Execute<T, duckdb::string_t>(
      args.data[0], result, args.size(),
      [&](T value) { return convert(value, format, parsed); });
    return;
  }
  duckdb::BinaryExecutor::Execute<T, duckdb::string_t, duckdb::string_t>(
    args.data[0], formats, result, args.size(),
    [&](T value, duckdb::string_t format) {
      const auto text = format.AsView();
      return convert(value, text, local.number_formats.Get(text));
    });
}

template<typename T, auto Prepare>
void NumberToCharFunction(duckdb::DataChunk& args,
                          duckdb::ExpressionState& state,
                          duckdb::Vector& result) {
  NumberToChar<T>(args, state, result, Prepare);
}

template<typename T>
void DecimalToCharFunction(duckdb::DataChunk& args,
                           duckdb::ExpressionState& state,
                           duckdb::Vector& result) {
  const auto& type = args.data[0].GetType();
  const auto width = duckdb::DecimalType::GetWidth(type);
  const auto scale = duckdb::DecimalType::GetScale(type);
  NumberToChar<T>(args, state, result, [&](T value, NumDesc& num) {
    return PrepareDecimal(
      DecimalFromText(duckdb::Decimal::ToString(value, width, scale)), num);
  });
}

std::unique_ptr<duckdb::FunctionData> BindDecimalToChar(
  duckdb::BindScalarFunctionInput& input) {
  uint8_t width = 0;
  uint8_t scale = 0;
  input.GetArguments()[0]->GetReturnType().GetDecimalProperties(width, scale);
  const auto type = duckdb::LogicalType::DECIMAL(width, scale);
  auto& function = input.GetBoundFunction();
  function.GetArguments()[0] = type;
  const auto physical = type.InternalType();
  if (physical == duckdb::PhysicalType::INT16) {
    function.SetFunctionCallback(DecimalToCharFunction<int16_t>);
  } else if (physical == duckdb::PhysicalType::INT32) {
    function.SetFunctionCallback(DecimalToCharFunction<int32_t>);
  } else if (physical == duckdb::PhysicalType::INT64) {
    function.SetFunctionCallback(DecimalToCharFunction<int64_t>);
  } else {
    function.SetFunctionCallback(DecimalToCharFunction<duckdb::hugeint_t>);
  }
  return nullptr;
}

DecimalNumber ReadNumber(FormattingState& local,
                         const ParsedFormat<NumKeyword>& parsed, NumDesc& num,
                         std::string_view value, size_t format_length) {
  local.input.assign(value);
  local.number.assign(format_length * kNumMaxItemSize + 2, '\0');
  NumProcessor processor{num, false, local.number.data(), local.input.data(),
                         static_cast<int32_t>(value.size())};
  const auto digits = processor.Run(parsed.nodes, 0, 0);
  const int32_t scale = num.post;
  const int32_t precision = num.pre + num.multi + scale;
  auto number = NumericInput(digits);
  RoundDecimal(number, scale);
  if (static_cast<int32_t>(number.digits.size()) - scale > precision - scale) {
    ThrowNumericOverflow(precision, scale);
  }
  if (num.Has(kNumMulti)) {
    number.scale += num.multi;
  }
  return number;
}

void ToNumberFunction(duckdb::DataChunk& args, duckdb::ExpressionState& state,
                      duckdb::Vector& result) {
  auto& local = GetFormattingState(state);
  const auto width = duckdb::DecimalType::GetWidth(result.GetType());
  const auto scale = duckdb::DecimalType::GetScale(result.GetType());
  duckdb::BinaryExecutor::Execute<duckdb::string_t, duckdb::string_t,
                                  duckdb::hugeint_t>(
    args.data[0], args.data[1], result, args.size(),
    [&](duckdb::string_t value,
        duckdb::string_t format) -> std::optional<duckdb::hugeint_t> {
      if (format.GetSize() == 0) {
        return std::nullopt;
      }
      const auto& parsed = local.number_formats.Get(format.AsView());
      auto num = parsed.num;
      return DecimalToStorage(
        ReadNumber(local, parsed, num, value.AsView(), format.GetSize()), width,
        scale);
    });
}

std::optional<duckdb::Value> BindTimeConstant(
  duckdb::BindScalarFunctionInput& input, duckdb::idx_t index) {
  const auto& argument = *input.GetArguments()[index];
  if (!argument.IsFoldable() && !argument.HasParameter()) {
    return std::nullopt;
  }
  return input.GetConstant(index);
}

uint8_t ToNumberScale(duckdb::BindScalarFunctionInput& input) {
  const auto format = BindTimeConstant(input, 1);
  if (!format) {
    return kNumericDefaultScale;
  }
  const auto format_text = format->ToString();
  const ParsedFormat<NumKeyword> parsed{format_text};
  auto num = parsed.num;
  const auto value = BindTimeConstant(input, 0);
  if (value && !num.Has(kNumEeee) && !num.Has(kNumRoman)) {
    auto input_text = value->ToString();
    std::string number(format_text.size() * kNumMaxItemSize + 2, '\0');
    NumProcessor processor{num, false, number.data(), input_text.data(),
                           static_cast<int32_t>(input_text.size())};
    processor.Run(parsed.nodes, 0, 0);
  }
  const auto scale = num.Has(kNumMulti)
                       ? num.post + kNumericMinSignificantDigits + num.multi
                       : num.post;
  return static_cast<uint8_t>(std::clamp<int32_t>(scale, 0, kNumericWidth));
}

std::unique_ptr<duckdb::FunctionData> BindToNumber(
  duckdb::BindScalarFunctionInput& input) {
  input.GetBoundFunction().SetReturnType(
    duckdb::LogicalType::DECIMAL(kNumericWidth, ToNumberScale(input)));
  return nullptr;
}

ParsedDateTime ParseDateTime(FormattingState& local,
                             const duckdb::string_t& text,
                             std::span<const DchNode> nodes) {
  local.input.assign(text.GetData(), text.GetSize());
  return DoToTimestamp(nodes, local.input.c_str());
}

struct ReadColumns {
  civil::PairWords pairs;
  civil::PairWords fraction_pairs;
  civil::Words dates;
  civil::Words clocks;
  civil::Words seconds;
  civil::Words irregular;
  civil::Column<int32_t> days;
  std::array<duckdb::string_t, civil::kMaxRows> texts;
};

bool AllOfSize(std::span<const duckdb::string_t> texts, uint32_t size) {
  bool all = true;
  for (const auto& text : texts) {
    all &= text.GetSize() == size;
  }
  return all;
}

const duckdb::string_t* GatherTexts(const ReadPlan& plan,
                                    const duckdb::UnifiedVectorFormat& input,
                                    size_t begin, size_t count,
                                    ReadColumns& columns) {
  const auto* const texts =
    duckdb::UnifiedVectorFormat::GetData<duckdb::string_t>(input);
  const uint32_t size = plan.layout.size;
  if (!input.sel->IsSet() && count % 2 == 0 &&
      input.validity.CheckAllValid(begin + count, begin) &&
      AllOfSize({texts + begin, count}, size)) {
    return texts + begin;
  }
  const duckdb::string_t no_text{kNoText.data(), size};
  for (size_t i = 0; i < count; ++i) {
    const auto row = input.sel->get_index(begin + i);
    const auto& text = input.validity.RowIsValid(row) ? texts[row] : no_text;
    if (text.GetSize() == size) {
      columns.texts[i] = text;
      continue;
    }
    const bool readable =
      text.GetSize() > size &&
      !(plan.ends_in_digit && absl::ascii_isdigit(text.GetData()[size]));
    columns.texts[i] =
      readable ? duckdb::string_t{text.GetData(), size} : no_text;
  }
  if (count % 2 != 0) {
    columns.texts[count] = no_text;
  }
  return columns.texts.data();
}

void ReadTexts(const ReadPlan& plan, const duckdb::string_t* texts,
               size_t count, ReadColumns& columns) {
  if (plan.layout.size <= duckdb::string_t::INLINE_LENGTH) {
    civil::ReadInlinedRows(texts, count + count % 2, plan.layout,
                           columns.pairs.data(), columns.irregular.data());
  } else {
    civil::ReadRows(texts, count, plan.layout, columns.pairs.data(),
                    columns.fraction_pairs.data(), columns.irregular.data());
  }
  civil::SplitPairs(columns.pairs.data(), count, columns.dates.data(),
                    columns.clocks.data());
  civil::DaysFromWords(columns.dates.data(), count, columns.days.data(),
                       columns.irregular.data());
  if (plan.has_clock) {
    irs::Resolve(plan.half_day, [&]<bool kHalfDay> {
      civil::SecondsFromWords<kHalfDay>(columns.clocks.data(), count,
                                        columns.seconds.data(),
                                        columns.irregular.data());
    });
  }
}

template<typename T, typename ReadRow, typename Finish>
void ReadDateTimes(duckdb::DataChunk& args, duckdb::ExpressionState& state,
                   duckdb::Vector& result, ReadRow&& read_row,
                   Finish&& finish) {
  auto& formats = GetFormattingState(state).read_templates;
  if (args.data[1].GetVectorType() != duckdb::VectorType::CONSTANT_VECTOR) {
    duckdb::BinaryExecutor::Execute<duckdb::string_t, duckdb::string_t, T>(
      args.data[0], args.data[1], result, args.size(),
      [&](const duckdb::string_t& text, const duckdb::string_t& format) {
        return read_row(text, formats.Get(format.AsView()).nodes);
      });
    return;
  }
  const auto& format = formats.Get(
    duckdb::ConstantVector::GetData<duckdb::string_t>(args.data[1])->AsView());
  if (!format.plan) {
    duckdb::UnaryExecutor::Execute<duckdb::string_t, T>(
      args.data[0], result, args.size(), [&](const duckdb::string_t& text) {
        return read_row(text, format.nodes);
      });
    return;
  }
  duckdb::UnifiedVectorFormat input;
  args.data[0].ToUnifiedFormat(input);
  const auto* const texts =
    duckdb::UnifiedVectorFormat::GetData<duckdb::string_t>(input);
  auto* const out = duckdb::FlatVector::GetDataMutable<T>(result);
  auto& validity = duckdb::FlatVector::ValidityMutable(result);
  ReadColumns columns;
  for (size_t begin = 0; begin < args.size(); begin += civil::kMaxRows) {
    const auto count = std::min<size_t>(civil::kMaxRows, args.size() - begin);
    ReadTexts(*format.plan,
              GatherTexts(*format.plan, input, begin, count, columns), count,
              columns);
    finish(*format.plan, columns, count, out + begin);
    const auto irregular = std::span{columns.irregular}.first(count);
    uint32_t any = 0;
    for (const auto flag : irregular) {
      any |= flag;
    }
    for (size_t i = 0; any != 0 && i < count; ++i) {
      if (irregular[i] == 0) {
        continue;
      }
      const auto row = input.sel->get_index(begin + i);
      if (input.validity.RowIsValid(row)) {
        out[begin + i] = read_row(texts[row], format.nodes);
      } else {
        validity.SetInvalid(begin + i);
      }
    }
  }
}

void ToDateFunction(duckdb::DataChunk& args, duckdb::ExpressionState& state,
                    duckdb::Vector& result) {
  auto& local = GetFormattingState(state);
  ReadDateTimes<duckdb::date_t>(
    args, state, result,
    [&](const duckdb::string_t& text, std::span<const DchNode> nodes) {
      const auto tm = ParseDateTime(local, text, nodes).tm;
      const auto julian_day =
        IsValidJulian(tm.tm_year, tm.tm_mon)
          ? DateToJulian(tm.tm_year, tm.tm_mon, tm.tm_mday)
          : -1;
      if (julian_day < 0 || julian_day >= kDateEndJulianDay) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_DATETIME_VALUE_OUT_OF_RANGE),
          ERR_MSG("date out of range: \"", local.input.c_str(), "\""));
      }
      return duckdb::date_t{julian_day - kUnixEpochJulianDay};
    },
    [](const ReadPlan&, const ReadColumns& columns, size_t count,
       duckdb::date_t* IRS_RESTRICT out) {
      for (size_t i = 0; i < count; ++i) {
        out[i] = duckdb::date_t{columns.days[i]};
      }
    });
}

int64_t AdjustTimestampPrecision(int64_t instant, int32_t precision) {
  if (precision == kMaxTimestampPrecision) {
    return instant;
  }
  const auto scale = kTimestampScales[precision];
  const auto offset = kTimestampOffsets[precision];
  static_assert(kPostgresEpochUsecs % kUsecsPerSec == 0);
  auto rest = instant % scale;
  if (rest < 0) {
    rest += scale;
  }
  const bool up =
    instant >= kPostgresEpochUsecs ? rest >= offset : rest > offset;
  int64_t rounded = 0;
  if (__builtin_add_overflow(instant - rest, up ? scale : 0, &rounded)) {
    ThrowTimestampOutOfRange();
  }
  return rounded;
}

void ToTimestampFunction(duckdb::DataChunk& args,
                         duckdb::ExpressionState& state,
                         duckdb::Vector& result) {
  auto& local = GetFormattingState(state);
  ReadDateTimes<duckdb::timestamp_tz_t>(
    args, state, result,
    [&](const duckdb::string_t& text, std::span<const DchNode> nodes) {
      const auto parsed = ParseDateTime(local, text, nodes);
      const auto& tm = parsed.tm;
      if (!IsValidJulian(tm.tm_year, tm.tm_mon)) {
        ThrowTimestampOutOfRange();
      }
      const int64_t days =
        DateToJulian(tm.tm_year, tm.tm_mon, tm.tm_mday) - kUnixEpochJulianDay;
      const int64_t time =
        ((int64_t{tm.tm_hour} * kMinsPerHour + tm.tm_min) * kSecsPerMinute +
         tm.tm_sec) *
          kUsecsPerSec +
        parsed.fsec;
      int64_t wall = 0;
      if (__builtin_mul_overflow(days, kUsecsPerDay, &wall) ||
          __builtin_add_overflow(wall, time, &wall)) {
        ThrowTimestampOutOfRange();
      }
      int64_t instant = 0;
      if (parsed.has_tz) {
        if (__builtin_add_overflow(
              wall, int64_t{parsed.gmtoffset} * kUsecsPerSec, &instant)) {
          ThrowTimestampOutOfRange();
        }
      } else if (!parsed.zone.empty()) {
        instant = local.ResolveIn(parsed.zone, wall);
      } else {
        instant = local.zone->Resolve(wall);
      }
      if (instant < kMinTimestampUsecs ||
          !duckdb::timestamp_t{instant}.IsFinite()) {
        ThrowTimestampOutOfRange();
      }
      if (parsed.fprec) {
        instant = AdjustTimestampPrecision(instant, parsed.fprec);
      }
      return duckdb::timestamp_tz_t{instant};
    },
    [&](const ReadPlan& plan, ReadColumns& columns, size_t count,
        duckdb::timestamp_tz_t* IRS_RESTRICT out) {
      civil::Column<int64_t> micros;
      if (!plan.has_clock) {
        std::fill_n(columns.seconds.data(), count, 0U);
      }
      civil::MicrosFromParts(columns.days.data(), columns.seconds.data(), count,
                             micros.data());
      if (plan.has_fraction) {
        civil::AddFractions(columns.fraction_pairs.data(), count,
                            micros.data());
      }
      const auto irregular = std::span{columns.irregular}.first(count);
      const auto regular = absl::c_find(irregular, 0U) - irregular.begin();
      const int64_t filler =
        regular == std::ssize(irregular) ? 0 : micros[regular];
      for (size_t i = 0; i < count; ++i) {
        micros[i] = irregular[i] == 0 ? micros[i] : filler;
      }
      local.zone->ToInstants({micros.data(), count});
      for (size_t i = 0; i < count; ++i) {
        out[i] = duckdb::timestamp_tz_t{micros[i]};
      }
    });
}

template<typename T>
void TimestampPrecisionFunction(duckdb::DataChunk& args,
                                duckdb::ExpressionState&,
                                duckdb::Vector& result) {
  duckdb::BinaryExecutor::Execute<T, int32_t, T>(
    args.data[0], args.data[1], result, args.size(),
    [](T value, int32_t precision) {
      if (!value.IsFinite() || precision == -1 ||
          precision == kMaxTimestampPrecision) {
        return value;
      }
      if (precision < 0 || precision > kMaxTimestampPrecision) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
          ERR_MSG("timestamp(", precision, ") precision must be between 0 and ",
                  kMaxTimestampPrecision));
      }
      return T{AdjustTimestampPrecision(value.value, precision)};
    });
}

std::unique_ptr<duckdb::Expression> BindCastToResult(
  duckdb::FunctionBindExpressionInput& input) {
  return duckdb::BoundCastExpression::AddCastToType(
    input.context, std::move(input.children[0]),
    input.bound_function.GetReturnType());
}

std::unique_ptr<duckdb::Expression> BindSumToResult(
  duckdb::FunctionBindExpressionInput& input) {
  return duckdb::BoundCastExpression::AddCastToType(
    input.context,
    duckdb::FunctionBinder{input.context}.BindScalarFunction(
      "+", std::move(input.children), true),
    input.bound_function.GetReturnType());
}

enum class DateUnit : uint8_t {
  kMicrosecond,
  kMillisecond,
  kSecond,
  kMinute,
  kHour,
  kDay,
  kWeek,
  kMonth,
  kQuarter,
  kYear,
  kDecade,
  kCentury,
  kMillennium,
  kJulian,
  kIsoYear,
  kDow,
  kIsoDow,
  kDoy,
  kTimezone,
  kTimezoneHour,
  kTimezoneMinute,
  kEpoch,
  kReserved,
  kUnrecognized,
};

struct DateUnitToken {
  std::string_view token;
  DateUnit unit;
};

constexpr size_t kUnitTokenLength = 10;
constexpr size_t kUnitNameMaxBytes = irs::pg::kNameDataLen - 1;

constexpr DateUnitToken kDeltaUnits[] = {
  {"c", DateUnit::kCentury},
  {"cent", DateUnit::kCentury},
  {"centuries", DateUnit::kCentury},
  {"century", DateUnit::kCentury},
  {"d", DateUnit::kDay},
  {"day", DateUnit::kDay},
  {"days", DateUnit::kDay},
  {"dec", DateUnit::kDecade},
  {"decade", DateUnit::kDecade},
  {"decades", DateUnit::kDecade},
  {"decs", DateUnit::kDecade},
  {"h", DateUnit::kHour},
  {"hour", DateUnit::kHour},
  {"hours", DateUnit::kHour},
  {"hr", DateUnit::kHour},
  {"hrs", DateUnit::kHour},
  {"m", DateUnit::kMinute},
  {"microsecon", DateUnit::kMicrosecond},
  {"mil", DateUnit::kMillennium},
  {"millennia", DateUnit::kMillennium},
  {"millennium", DateUnit::kMillennium},
  {"millisecon", DateUnit::kMillisecond},
  {"mils", DateUnit::kMillennium},
  {"min", DateUnit::kMinute},
  {"mins", DateUnit::kMinute},
  {"minute", DateUnit::kMinute},
  {"minutes", DateUnit::kMinute},
  {"mon", DateUnit::kMonth},
  {"mons", DateUnit::kMonth},
  {"month", DateUnit::kMonth},
  {"months", DateUnit::kMonth},
  {"ms", DateUnit::kMillisecond},
  {"msec", DateUnit::kMillisecond},
  {"msecond", DateUnit::kMillisecond},
  {"mseconds", DateUnit::kMillisecond},
  {"msecs", DateUnit::kMillisecond},
  {"qtr", DateUnit::kQuarter},
  {"quarter", DateUnit::kQuarter},
  {"s", DateUnit::kSecond},
  {"sec", DateUnit::kSecond},
  {"second", DateUnit::kSecond},
  {"seconds", DateUnit::kSecond},
  {"secs", DateUnit::kSecond},
  {"timezone", DateUnit::kTimezone},
  {"timezone_h", DateUnit::kTimezoneHour},
  {"timezone_m", DateUnit::kTimezoneMinute},
  {"us", DateUnit::kMicrosecond},
  {"usec", DateUnit::kMicrosecond},
  {"usecond", DateUnit::kMicrosecond},
  {"useconds", DateUnit::kMicrosecond},
  {"usecs", DateUnit::kMicrosecond},
  {"w", DateUnit::kWeek},
  {"week", DateUnit::kWeek},
  {"weeks", DateUnit::kWeek},
  {"y", DateUnit::kYear},
  {"year", DateUnit::kYear},
  {"years", DateUnit::kYear},
  {"yr", DateUnit::kYear},
  {"yrs", DateUnit::kYear},
};

constexpr DateUnitToken kSpecialUnits[] = {
  {"+infinity", DateUnit::kReserved},
  {"-infinity", DateUnit::kReserved},
  {"allballs", DateUnit::kReserved},
  {"dow", DateUnit::kDow},
  {"doy", DateUnit::kDoy},
  {"epoch", DateUnit::kEpoch},
  {"infinity", DateUnit::kReserved},
  {"isodow", DateUnit::kIsoDow},
  {"isoyear", DateUnit::kIsoYear},
  {"j", DateUnit::kJulian},
  {"jd", DateUnit::kJulian},
  {"julian", DateUnit::kJulian},
  {"mm", DateUnit::kMinute},
  {"now", DateUnit::kReserved},
  {"today", DateUnit::kReserved},
  {"tomorrow", DateUnit::kReserved},
  {"yesterday", DateUnit::kReserved},
};

DateUnit DecodeDateUnit(std::string_view text) {
  std::array<char, kUnitTokenLength> lowered{};
  const auto size = std::min(text.size(), kUnitTokenLength);
  for (size_t i = 0; i < size; ++i) {
    lowered[i] = absl::ascii_tolower(text[i]);
  }
  const std::string_view key{lowered.data(), size};
  for (const std::span<const DateUnitToken> tokens :
       {std::span<const DateUnitToken>{kDeltaUnits},
        std::span<const DateUnitToken>{kSpecialUnits}}) {
    const auto it = absl::c_find_if(
      tokens, [&](const DateUnitToken& unit) { return unit.token == key; });
    if (it != tokens.end()) {
      return it->unit;
    }
  }
  return DateUnit::kUnrecognized;
}

std::string UnitName(std::string_view text) {
  auto name = absl::AsciiStrToLower(text);
  if (name.size() > kUnitNameMaxBytes) {
    auto size = kUnitNameMaxBytes;
    while (size > 0 && irs::utf8_utils::IsContinuation(name[size])) {
      --size;
    }
    name.resize(size);
  }
  return name;
}

enum class ExtractSource : uint8_t {
  kDate,
  kTime,
  kTimeTz,
  kTimestamp,
  kTimestampTz,
  kInterval,
};

constexpr std::string_view SourceTypeName(ExtractSource source) {
  switch (source) {
    case ExtractSource::kDate:
      return "date";
    case ExtractSource::kTime:
      return "time without time zone";
    case ExtractSource::kTimeTz:
      return "time with time zone";
    case ExtractSource::kTimestamp:
      return "timestamp without time zone";
    case ExtractSource::kTimestampTz:
      return "timestamp with time zone";
    case ExtractSource::kInterval:
      return "interval";
  }
  SDB_UNREACHABLE();
}

[[noreturn]] void ThrowUnitNotRecognized(std::string_view text,
                                         ExtractSource source) {
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
    ERR_MSG("unit \"", UnitName(text), "\" not recognized for type ",
            SourceTypeName(source)));
}

[[noreturn]] void ThrowUnitNotSupported(std::string_view text,
                                        ExtractSource source) {
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
    ERR_MSG("unit \"", UnitName(text), "\" not supported for type ",
            SourceTypeName(source)));
}

constexpr uint8_t kMillisecondScale = 3;
constexpr uint8_t kSecondScale = 6;
constexpr uint8_t kJulianScale = 20;

struct Extracted {
  duckdb::hugeint_t digits;
  uint8_t scale;
};

Extracted Whole(int64_t value) {
  return {.digits = duckdb::hugeint_t{value}, .scale = 0};
}

Extracted SubSecond(int64_t micros, uint8_t scale) {
  return {.digits = duckdb::hugeint_t{micros}, .scale = scale};
}

std::optional<Extracted> CalendarField(DateUnit unit, int32_t year,
                                       int32_t month, int32_t day) {
  switch (unit) {
    case DateUnit::kDay:
      return Whole(day);
    case DateUnit::kMonth:
      return Whole(month);
    case DateUnit::kQuarter:
      return Whole((month - 1) / 3 + 1);
    case DateUnit::kWeek:
      return Whole(DateToIsoWeek(year, month, day).week);
    case DateUnit::kYear:
      return Whole(year > 0 ? year : year - 1);
    case DateUnit::kDecade:
      return Whole(year >= 0 ? year / 10 : -((8 - (year - 1)) / 10));
    case DateUnit::kCentury:
      return Whole(year > 0 ? (year + 99) / 100 : -((99 - (year - 1)) / 100));
    case DateUnit::kMillennium:
      return Whole(year > 0 ? (year + 999) / 1000
                            : -((999 - (year - 1)) / 1000));
    case DateUnit::kIsoYear: {
      const auto iso_year = DateToIsoWeek(year, month, day).year;
      return Whole(iso_year <= 0 ? iso_year - 1 : iso_year);
    }
    case DateUnit::kDow:
      return Whole(JulianToWeekday(DateToJulian(year, month, day)));
    case DateUnit::kIsoDow: {
      const auto weekday = JulianToWeekday(DateToJulian(year, month, day));
      return Whole(weekday == 0 ? 7 : weekday);
    }
    case DateUnit::kDoy:
      return Whole(DateToJulian(year, month, day) - DateToJulian(year, 1, 1) +
                   1);
    default:
      return std::nullopt;
  }
}

std::optional<Extracted> ClockField(DateUnit unit, int64_t hour, int32_t minute,
                                    int32_t second, int32_t fsec) {
  const auto micros = int64_t{second} * kUsecsPerSec + fsec;
  if (unit == DateUnit::kMicrosecond) {
    return Whole(micros);
  }
  if (unit == DateUnit::kMillisecond) {
    return SubSecond(micros, kMillisecondScale);
  }
  if (unit == DateUnit::kSecond) {
    return SubSecond(micros, kSecondScale);
  }
  if (unit == DateUnit::kMinute) {
    return Whole(minute);
  }
  if (unit == DateUnit::kHour) {
    return Whole(hour);
  }
  return std::nullopt;
}

std::optional<Extracted> ZoneField(DateUnit unit, int32_t offset) {
  if (unit == DateUnit::kTimezone) {
    return Whole(offset);
  }
  if (unit == DateUnit::kTimezoneHour) {
    return Whole(offset / kSecsPerHour);
  }
  if (unit == DateUnit::kTimezoneMinute) {
    return Whole(offset / kSecsPerMinute % kMinsPerHour);
  }
  return std::nullopt;
}

std::optional<Extracted> DateField(DateUnit unit, duckdb::date_t value) {
  if (unit == DateUnit::kEpoch) {
    return Whole(int64_t{value.days} * kSecsPerHour * kHoursPerDay);
  }
  int32_t year = 0;
  int32_t month = 0;
  int32_t day = 0;
  duckdb::Date::Convert(value, year, month, day);
  if (unit == DateUnit::kJulian) {
    return Whole(DateToJulian(year, month, day));
  }
  return CalendarField(unit, year, month, day);
}

std::optional<Extracted> ExtractFromDate(FormattingState&,
                                         std::string_view text, DateUnit unit,
                                         duckdb::date_t value) {
  if (unit == DateUnit::kUnrecognized) {
    ThrowUnitNotRecognized(text, ExtractSource::kDate);
  }
  const auto finite = value.IsFinite();
  auto field = DateField(unit, finite ? value : duckdb::date_t{0});
  if (!field) {
    ThrowUnitNotSupported(text, ExtractSource::kDate);
  }
  if (!finite) {
    return std::nullopt;
  }
  return field;
}

std::optional<Extracted> ExtractFromTime(FormattingState&,
                                         std::string_view text, DateUnit unit,
                                         duckdb::dtime_t value) {
  if (unit == DateUnit::kEpoch) {
    return SubSecond(value.value, kSecondScale);
  }
  if (unit == DateUnit::kReserved || unit == DateUnit::kUnrecognized) {
    ThrowUnitNotRecognized(text, ExtractSource::kTime);
  }
  const auto tm = IntervalToTm({.months = 0, .days = 0, .micros = value.value});
  if (auto field =
        ClockField(unit, tm.tm_hour, tm.tm_min, tm.tm_sec, tm.fsec)) {
    return field;
  }
  ThrowUnitNotSupported(text, ExtractSource::kTime);
}

std::optional<Extracted> ExtractFromTimeTz(FormattingState&,
                                           std::string_view text, DateUnit unit,
                                           duckdb::dtime_tz_t value) {
  if (unit == DateUnit::kEpoch) {
    return SubSecond(value.utc_micros(), kSecondScale);
  }
  if (unit == DateUnit::kReserved || unit == DateUnit::kUnrecognized) {
    ThrowUnitNotRecognized(text, ExtractSource::kTimeTz);
  }
  if (auto field = ZoneField(unit, value.offset())) {
    return field;
  }
  const auto tm =
    IntervalToTm({.months = 0, .days = 0, .micros = value.time().value});
  if (auto field =
        ClockField(unit, tm.tm_hour, tm.tm_min, tm.tm_sec, tm.fsec)) {
    return field;
  }
  ThrowUnitNotSupported(text, ExtractSource::kTimeTz);
}

std::optional<Extracted> TimestampField(DateUnit unit, const TmToChar& tm) {
  if (auto field =
        ClockField(unit, tm.tm_hour, tm.tm_min, tm.tm_sec, tm.fsec)) {
    return field;
  }
  if (unit == DateUnit::kJulian) {
    const auto& powers = duckdb::Hugeint::POWERS_OF_TEN;
    const int64_t time =
      ((tm.tm_hour * kMinsPerHour + tm.tm_min) * kSecsPerMinute + tm.tm_sec) *
        kUsecsPerSec +
      tm.fsec;
    const auto day_fraction = (duckdb::hugeint_t{time} * powers[kJulianScale] +
                               duckdb::hugeint_t{kUsecsPerDay / 2}) /
                              duckdb::hugeint_t{kUsecsPerDay};
    return Extracted{
      .digits =
        duckdb::hugeint_t{DateToJulian(tm.tm_year, tm.tm_mon, tm.tm_mday)} *
          powers[kJulianScale] +
        day_fraction,
      .scale = kJulianScale,
    };
  }
  return CalendarField(unit, tm.tm_year, tm.tm_mon, tm.tm_mday);
}

std::optional<Extracted> ExtractFromInfiniteTimestamp(std::string_view text,
                                                      DateUnit unit,
                                                      ExtractSource source) {
  if (unit == DateUnit::kUnrecognized) {
    ThrowUnitNotRecognized(text, source);
  }
  if (unit == DateUnit::kReserved) {
    ThrowUnitNotSupported(text, source);
  }
  return std::nullopt;
}

std::optional<Extracted> ExtractFromTimestamp(FormattingState&,
                                              std::string_view text,
                                              DateUnit unit,
                                              duckdb::timestamp_t value) {
  if (!value.IsFinite()) {
    return ExtractFromInfiniteTimestamp(text, unit, ExtractSource::kTimestamp);
  }
  if (unit == DateUnit::kUnrecognized) {
    ThrowUnitNotRecognized(text, ExtractSource::kTimestamp);
  }
  if (unit == DateUnit::kEpoch) {
    return SubSecond(value.value, kSecondScale);
  }
  if (auto field = TimestampField(unit, TimestampToTm(value.value))) {
    return field;
  }
  ThrowUnitNotSupported(text, ExtractSource::kTimestamp);
}

std::optional<Extracted> ExtractFromTimestampTz(FormattingState& local,
                                                std::string_view text,
                                                DateUnit unit,
                                                duckdb::timestamp_tz_t value) {
  if (!value.IsFinite()) {
    return ExtractFromInfiniteTimestamp(text, unit,
                                        ExtractSource::kTimestampTz);
  }
  if (unit == DateUnit::kUnrecognized) {
    ThrowUnitNotRecognized(text, ExtractSource::kTimestampTz);
  }
  if (unit == DateUnit::kEpoch) {
    return SubSecond(value.value, kSecondScale);
  }
  const auto offset = local.zone->Offset(value.value);
  if (auto field = ZoneField(unit, offset / kUsecsPerSec)) {
    return field;
  }
  const auto wall = ToWall(value.value, offset);
  if (auto field = TimestampField(unit, TimestampToTm(wall))) {
    return field;
  }
  ThrowUnitNotSupported(text, ExtractSource::kTimestampTz);
}

std::optional<Extracted> ExtractFromInterval(FormattingState&,
                                             std::string_view text,
                                             DateUnit unit,
                                             duckdb::interval_t value) {
  const int64_t years = value.months / kMonthsPerYear;
  const int64_t months = value.months % kMonthsPerYear;
  const auto tm = IntervalToTm(value);
  switch (unit) {
    case DateUnit::kMicrosecond:
    case DateUnit::kMillisecond:
    case DateUnit::kSecond:
    case DateUnit::kMinute:
    case DateUnit::kHour:
      return ClockField(unit, tm.tm_hour, tm.tm_min, tm.tm_sec, tm.fsec);
    case DateUnit::kDay:
      return Whole(value.days);
    case DateUnit::kWeek:
      return Whole(value.days / 7);
    case DateUnit::kMonth:
      return Whole(months);
    case DateUnit::kQuarter:
      return Whole(value.months >= 0
                     ? months / 3 + 1
                     : -((-int64_t{value.months} % kMonthsPerYear) / 3 + 1));
    case DateUnit::kYear:
      return Whole(years);
    case DateUnit::kDecade:
      return Whole(years / 10);
    case DateUnit::kCentury:
      return Whole(years / 100);
    case DateUnit::kMillennium:
      return Whole(years / 1000);
    case DateUnit::kEpoch: {
      constexpr int64_t kQuarterDaysPerYear = 1461;
      constexpr int64_t kQuarterDaysPerMonth = 4 * kDaysPerMonth;
      const auto seconds =
        (kQuarterDaysPerYear * years + kQuarterDaysPerMonth * months +
         4 * int64_t{value.days}) *
        (kSecsPerHour * kHoursPerDay / 4);
      return Extracted{
        .digits = duckdb::hugeint_t{seconds} * duckdb::hugeint_t{kUsecsPerSec} +
                  duckdb::hugeint_t{value.micros},
        .scale = kSecondScale,
      };
    }
    case DateUnit::kReserved:
    case DateUnit::kUnrecognized:
      ThrowUnitNotRecognized(text, ExtractSource::kInterval);
    case DateUnit::kJulian:
    case DateUnit::kIsoYear:
    case DateUnit::kDow:
    case DateUnit::kIsoDow:
    case DateUnit::kDoy:
    case DateUnit::kTimezone:
    case DateUnit::kTimezoneHour:
    case DateUnit::kTimezoneMinute:
      ThrowUnitNotSupported(text, ExtractSource::kInterval);
  }
  SDB_UNREACHABLE();
}

uint8_t ExtractScale(ExtractSource source, DateUnit unit) {
  if (unit == DateUnit::kMillisecond) {
    return kMillisecondScale;
  }
  if (unit == DateUnit::kSecond) {
    return kSecondScale;
  }
  if (unit == DateUnit::kEpoch) {
    return source == ExtractSource::kDate ? 0 : kSecondScale;
  }
  if (unit == DateUnit::kJulian && (source == ExtractSource::kTimestamp ||
                                    source == ExtractSource::kTimestampTz)) {
    return kJulianScale;
  }
  return 0;
}

template<ExtractSource kSource, typename T,
         std::optional<Extracted> (*kExtract)(FormattingState&,
                                              std::string_view, DateUnit, T)>
std::unique_ptr<duckdb::FunctionData> BindExtract(
  duckdb::BindScalarFunctionInput& input) {
  auto scale = kSecondScale;
  if (const auto unit = BindTimeConstant(input, 0)) {
    scale = ExtractScale(kSource, DecodeDateUnit(unit->ToString()));
  }
  input.GetBoundFunction().SetReturnType(
    duckdb::LogicalType::DECIMAL(kNumericWidth, scale));
  bool safe = false;
  if (const auto unit = input.TryGetConstant(0);
      unit && kSource != ExtractSource::kTimestampTz) {
    safe = unit->IsNull();
    if (!safe) {
      const auto text = unit->ToString();
      FormattingState probe;
      try {
        kExtract(probe, text, DecodeDateUnit(text), T{});
        safe = true;
      } catch (const irs::SqlException&) {
      }
    }
  }
  if (!safe) {
    input.GetBoundFunction().SetFallible();
  }
  if constexpr (kSource == ExtractSource::kTimestampTz) {
    return duckdb::ICUDateFunc::BindGregorian(input);
  } else {
    return nullptr;
  }
}

duckdb::hugeint_t ToScale(const Extracted& value, uint8_t scale) {
  const auto& powers = duckdb::Hugeint::POWERS_OF_TEN;
  if (value.scale <= scale) {
    return value.digits * powers[scale - value.scale];
  }
  const auto divisor = powers[value.scale - scale];
  const auto half = divisor / duckdb::hugeint_t{2};
  return value.digits >= duckdb::hugeint_t{0}
           ? (value.digits + half) / divisor
           : -((-value.digits + half) / divisor);
}

template<typename T, std::optional<Extracted> (*kExtract)(
                       FormattingState&, std::string_view, DateUnit, T)>
void ExtractFunction(duckdb::DataChunk& args, duckdb::ExpressionState& state,
                     duckdb::Vector& result) {
  auto& local = GetFormattingState(state);
  const auto scale = duckdb::DecimalType::GetScale(result.GetType());
  const auto extract = [&](std::string_view text, DateUnit unit,
                           T value) -> std::optional<duckdb::hugeint_t> {
    const auto extracted = kExtract(local, text, unit, value);
    if (!extracted) {
      return std::nullopt;
    }
    return ToScale(*extracted, scale);
  };
  auto& units = args.data[0];
  if (units.GetVectorType() == duckdb::VectorType::CONSTANT_VECTOR) {
    const auto text =
      duckdb::ConstantVector::GetData<duckdb::string_t>(units)->AsView();
    const auto unit = DecodeDateUnit(text);
    duckdb::UnaryExecutor::Execute<T, duckdb::hugeint_t>(
      args.data[1], result, args.size(),
      [&](T value) { return extract(text, unit, value); });
    return;
  }
  duckdb::BinaryExecutor::Execute<duckdb::string_t, T, duckdb::hugeint_t>(
    units, args.data[1], result, args.size(),
    [&](duckdb::string_t unit, T value) {
      const auto text = unit.AsView();
      return extract(text, DecodeDateUnit(text), value);
    });
}

}  // namespace

void RegisterPgFormattingFunctions(duckdb::BuiltinFunctions& loader) {
  using duckdb::LogicalType;
  struct Overload {
    LogicalType input;
    LogicalType result;
    duckdb::scalar_function_t function;
    duckdb::bind_scalar_function_t bind;
    duckdb::init_local_state_t init;
  };
  const auto add = [&](std::string_view name,
                       std::span<const Overload> overloads) {
    const duckdb::Identifier identifier{name};
    duckdb::ScalarFunctionSet set{identifier};
    for (const auto& overload : overloads) {
      duckdb::ScalarFunction function{
        identifier,      {overload.input, LogicalType::VARCHAR},
        overload.result, overload.function,
        overload.bind,   nullptr,
        overload.init};
      function.SetStability(duckdb::FunctionStability::CONSISTENT_WITHIN_QUERY);
      set.AddFunction(std::move(function));
    }
    set.SetFallible();
    loader.AddFunction(std::move(set));
  };
  add("to_char",
      {
        {LogicalType::TIMESTAMP, LogicalType::VARCHAR,
         ToCharFunction<duckdb::timestamp_t>, nullptr, InitFormattingState},
        {LogicalType::TIMESTAMP_TZ, LogicalType::VARCHAR,
         ToCharFunction<duckdb::timestamp_tz_t>,
         duckdb::ICUDateFunc::BindGregorian, InitZonedFormattingState},
        {LogicalType::INTERVAL, LogicalType::VARCHAR,
         ToCharFunction<duckdb::interval_t>, nullptr, InitFormattingState},
        {LogicalType::TIME, LogicalType::VARCHAR,
         ToCharFunction<duckdb::dtime_t>, nullptr, InitFormattingState},
        {LogicalType::INTEGER, LogicalType::VARCHAR,
         NumberToCharFunction<int32_t, PrepareInt32>, nullptr,
         InitFormattingState},
        {LogicalType::BIGINT, LogicalType::VARCHAR,
         NumberToCharFunction<int64_t, PrepareInt64>, nullptr,
         InitFormattingState},
        {LogicalType::FLOAT, LogicalType::VARCHAR,
         NumberToCharFunction<float, PrepareFloat<float>>, nullptr,
         InitFormattingState},
        {LogicalType::DOUBLE, LogicalType::VARCHAR,
         NumberToCharFunction<double, PrepareFloat<double>>, nullptr,
         InitFormattingState},
        {LogicalType{duckdb::LogicalTypeId::DECIMAL}, LogicalType::VARCHAR,
         nullptr, BindDecimalToChar, InitFormattingState},
      });
  add("to_number", {{LogicalType::VARCHAR,
                     LogicalType::DECIMAL(kNumericWidth, kNumericDefaultScale),
                     ToNumberFunction, BindToNumber, InitFormattingState}});
  add("to_date", {{LogicalType::VARCHAR, LogicalType::DATE, ToDateFunction,
                   nullptr, InitFormattingState}});
  add("to_timestamp",
      {{LogicalType::VARCHAR, LogicalType::TIMESTAMP_TZ, ToTimestampFunction,
        duckdb::ICUDateFunc::BindGregorian, InitZonedFormattingState}});

  using enum duckdb::FunctionStability;
  {
    struct ExtractOverload {
      LogicalType source;
      duckdb::scalar_function_t function;
      duckdb::bind_scalar_function_t bind;
      duckdb::init_local_state_t init;
      duckdb::FunctionStability stability;
    };
    duckdb::ScalarFunctionSet set{"extract"};
    for (const auto& overload : {
           ExtractOverload{
             LogicalType::DATE,
             ExtractFunction<duckdb::date_t, ExtractFromDate>,
             BindExtract<ExtractSource::kDate, duckdb::date_t, ExtractFromDate>,
             InitFormattingState, CONSISTENT},
           ExtractOverload{LogicalType::TIME,
                           ExtractFunction<duckdb::dtime_t, ExtractFromTime>,
                           BindExtract<ExtractSource::kTime, duckdb::dtime_t,
                                       ExtractFromTime>,
                           InitFormattingState, CONSISTENT},
           ExtractOverload{
             LogicalType::TIME_TZ,
             ExtractFunction<duckdb::dtime_tz_t, ExtractFromTimeTz>,
             BindExtract<ExtractSource::kTimeTz, duckdb::dtime_tz_t,
                         ExtractFromTimeTz>,
             InitFormattingState, CONSISTENT},
           ExtractOverload{
             LogicalType::TIMESTAMP,
             ExtractFunction<duckdb::timestamp_t, ExtractFromTimestamp>,
             BindExtract<ExtractSource::kTimestamp, duckdb::timestamp_t,
                         ExtractFromTimestamp>,
             InitFormattingState, CONSISTENT},
           ExtractOverload{
             LogicalType::TIMESTAMP_TZ,
             ExtractFunction<duckdb::timestamp_tz_t, ExtractFromTimestampTz>,
             BindExtract<ExtractSource::kTimestampTz, duckdb::timestamp_tz_t,
                         ExtractFromTimestampTz>,
             InitZonedFormattingState, CONSISTENT_WITHIN_QUERY},
           ExtractOverload{
             LogicalType::INTERVAL,
             ExtractFunction<duckdb::interval_t, ExtractFromInterval>,
             BindExtract<ExtractSource::kInterval, duckdb::interval_t,
                         ExtractFromInterval>,
             InitFormattingState, CONSISTENT},
         }) {
      duckdb::ScalarFunction function{
        "extract",
        {LogicalType::VARCHAR, overload.source},
        LogicalType::DECIMAL(kNumericWidth, kSecondScale),
        overload.function,
        overload.bind,
        nullptr,
        overload.init};
      function.SetStability(overload.stability);
      set.AddFunction(std::move(function));
    }
    loader.AddFunction(std::move(set));
  }

  struct DatetimeForm {
    std::vector<LogicalType> arguments;
    duckdb::scalar_function_t function;
    duckdb::function_bind_expression_t bind_expression;
    duckdb::FunctionStability stability;
  };
  const auto add_forms = [&](std::string_view name, const LogicalType& result,
                             std::span<const DatetimeForm> forms) {
    const duckdb::Identifier identifier{name};
    duckdb::ScalarFunctionSet set{identifier};
    for (const auto& form : forms) {
      duckdb::ScalarFunction function{identifier, form.arguments, result,
                                      form.function};
      if (form.bind_expression) {
        function.SetBindExpressionCallback(form.bind_expression);
      } else {
        function.SetFallible();
      }
      function.SetStability(form.stability);
      set.AddFunction(std::move(function));
    }
    loader.AddFunction(std::move(set));
  };
  add_forms("timestamp", LogicalType::TIMESTAMP,
            {
              {{LogicalType::DATE}, nullptr, BindCastToResult, CONSISTENT},
              {{LogicalType::DATE, LogicalType::TIME},
               nullptr,
               BindSumToResult,
               CONSISTENT},
              {{LogicalType::TIMESTAMP_TZ},
               nullptr,
               BindCastToResult,
               CONSISTENT_WITHIN_QUERY},
              {{LogicalType::TIMESTAMP, LogicalType::INTEGER},
               TimestampPrecisionFunction<duckdb::timestamp_t>,
               nullptr,
               CONSISTENT},
            });
  add_forms(
    "timestamptz", LogicalType::TIMESTAMP_TZ,
    {
      {{LogicalType::DATE}, nullptr, BindCastToResult, CONSISTENT_WITHIN_QUERY},
      {{LogicalType::DATE, LogicalType::TIME},
       nullptr,
       BindSumToResult,
       CONSISTENT_WITHIN_QUERY},
      {{LogicalType::DATE, LogicalType::TIME_TZ},
       nullptr,
       BindSumToResult,
       CONSISTENT},
      {{LogicalType::TIMESTAMP},
       nullptr,
       BindCastToResult,
       CONSISTENT_WITHIN_QUERY},
      {{LogicalType::TIMESTAMP_TZ, LogicalType::INTEGER},
       TimestampPrecisionFunction<duckdb::timestamp_tz_t>,
       nullptr,
       CONSISTENT},
    });
}

}  // namespace sdb::connector
