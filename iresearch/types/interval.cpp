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

#include "iresearch/types/interval.hpp"

#include <absl/strings/ascii.h>
#include <absl/strings/match.h>
#include <absl/strings/numbers.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/strip.h>

#include <algorithm>
#include <cmath>
#include <limits>
#include <optional>
#include <string_view>
#include <utility>

#include "iresearch/types/date.hpp"
#include "iresearch/types/date_part_specifier.hpp"
#include "iresearch/types/operator/add.hpp"
#include "iresearch/types/operator/cast.hpp"
#include "iresearch/types/operator/multiply.hpp"
#include "iresearch/types/operator/numeric_cast.hpp"
#include "iresearch/types/operator/subtract.hpp"
#include "iresearch/types/text/to_string.hpp"
#include "iresearch/types/time.hpp"
#include "iresearch/types/timestamp.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/string/util.hpp"

namespace duckdb {
namespace {

constexpr idx_t MICROSECOND_DIGITS = 6;

void AssignFieldOverflowErrorOrThrow(std::string_view input,
                                     std::string* error_message) {
  HandleCastError::AssignError(
    absl::StrCat("interval field value out of range: \"", input, "\""),
    error_message, ERRCODE_INTERVAL_FIELD_OVERFLOW);
}

}  // namespace

bool Interval::FromString(const std::string& str, interval_t& result) {
  std::string error_message;
  return Interval::FromCString(str.c_str(), str.size(), result, &error_message,
                               false);
}

template<typename T>
bool IntervalTryAddition(std::string_view input, T& target, int64_t value,
                         int64_t multiplier, std::string* error_message,
                         double fraction = 0) {
  int64_t addition;
  T addition_base;
  if (!TryMultiplyOperator::Operation<int64_t, int64_t, int64_t>(
        value, multiplier, addition) ||
      !NumericTryCast::Operation<int64_t, T>(addition, addition_base) ||
      !TryAddOperator::Operation<T, T, T>(target, addition_base, target)) {
    AssignFieldOverflowErrorOrThrow(input, error_message);
    return false;
  }
  if (fraction != 0) {
    const double scaled = fraction * static_cast<double>(multiplier);
    if constexpr (std::is_same_v<T, int64_t>) {
      addition = static_cast<int64_t>(scaled);
      const double rest = scaled - static_cast<double>(addition);
      addition += (rest > 0.5) - (rest < -0.5);
    } else {
      addition = std::llrint(scaled);
    }
    if (!TryAddOperator::Operation<T, T, T>(
          target, UnsafeNumericCast<T>(addition), target)) {
      AssignFieldOverflowErrorOrThrow(input, error_message);
      return false;
    }
  }
  return true;
}

[[gnu::always_inline]] static inline bool AddIntervalPart(
  std::string_view input, interval_t& result, DatePartSpecifier specifier,
  std::string_view specifier_str, int64_t number, double fraction,
  std::string* error_message) {
  switch (specifier) {
    case DatePartSpecifier::MILLENNIUM:
      if (!IntervalTryAddition<int32_t>(input, result.months, number,
                                        Interval::MONTHS_PER_MILLENIUM,
                                        error_message, fraction)) {
        return false;
      }
      break;
    case DatePartSpecifier::CENTURY:
      if (!IntervalTryAddition<int32_t>(input, result.months, number,
                                        Interval::MONTHS_PER_CENTURY,
                                        error_message, fraction)) {
        return false;
      }
      break;
    case DatePartSpecifier::DECADE:
      if (!IntervalTryAddition<int32_t>(input, result.months, number,
                                        Interval::MONTHS_PER_DECADE,
                                        error_message, fraction)) {
        return false;
      }
      break;
    case DatePartSpecifier::YEAR:
      if (!IntervalTryAddition<int32_t>(input, result.months, number,
                                        Interval::MONTHS_PER_YEAR,
                                        error_message, fraction)) {
        return false;
      }
      break;
    case DatePartSpecifier::QUARTER: {
      if (!IntervalTryAddition<int32_t>(input, result.months, number,
                                        Interval::MONTHS_PER_QUARTER,
                                        error_message)) {
        return false;
      }
      if (fraction == 0) {
        break;
      }
      // Reduce to fraction of a month
      int32_t month =
        static_cast<int32_t>(fraction * Interval::MONTHS_PER_QUARTER);
      if (!IntervalTryAddition<int32_t>(input, result.months, month, 1,
                                        error_message)) {
        return false;
      }
      fraction = fraction * Interval::MONTHS_PER_QUARTER - month;
      if (!IntervalTryAddition<int32_t>(input, result.days, 0,
                                        Interval::DAYS_PER_MONTH, error_message,
                                        fraction)) {
        return false;
      }
      break;
    }
    case DatePartSpecifier::MONTH: {
      if (!IntervalTryAddition<int32_t>(input, result.months, number, 1,
                                        error_message)) {
        return false;
      }
      if (fraction == 0) {
        break;
      }
      int32_t day = static_cast<int32_t>(fraction * Interval::DAYS_PER_MONTH);
      if (!IntervalTryAddition<int32_t>(input, result.days, day, 1,
                                        error_message)) {
        return false;
      }
      fraction = fraction * Interval::DAYS_PER_MONTH - day;
      if (!IntervalTryAddition<int64_t>(input, result.micros, 0,
                                        Interval::MICROS_PER_DAY, error_message,
                                        fraction)) {
        return false;
      }
      break;
    }
    case DatePartSpecifier::DAY:
      if (!IntervalTryAddition<int32_t>(input, result.days, number, 1,
                                        error_message) ||
          (fraction != 0 && !IntervalTryAddition<int64_t>(
                              input, result.micros, 0, Interval::MICROS_PER_DAY,
                              error_message, fraction))) {
        return false;
      }
      break;
    case DatePartSpecifier::WEEK: {
      if (!IntervalTryAddition<int32_t>(input, result.days, number,
                                        Interval::DAYS_PER_WEEK,
                                        error_message)) {
        return false;
      }
      if (fraction == 0) {
        break;
      }
      // Reduce to fraction of a day
      int32_t day = static_cast<int32_t>(fraction * Interval::DAYS_PER_WEEK);
      if (!IntervalTryAddition<int32_t>(input, result.days, day, 1,
                                        error_message)) {
        return false;
      }
      fraction = fraction * Interval::DAYS_PER_WEEK - day;
      if (!IntervalTryAddition<int64_t>(input, result.micros, 0,
                                        Interval::MICROS_PER_DAY, error_message,
                                        fraction)) {
        return false;
      }
      break;
    }
    case DatePartSpecifier::MICROSECONDS:
      if (!IntervalTryAddition<int64_t>(input, result.micros, number, 1,
                                        error_message, fraction)) {
        return false;
      }
      break;
    case DatePartSpecifier::MILLISECONDS:
      if (!IntervalTryAddition<int64_t>(input, result.micros, number,
                                        Interval::MICROS_PER_MSEC,
                                        error_message, fraction)) {
        return false;
      }
      break;
    case DatePartSpecifier::SECOND:
      if (!IntervalTryAddition<int64_t>(input, result.micros, number,
                                        Interval::MICROS_PER_SEC, error_message,
                                        fraction)) {
        return false;
      }
      break;
    case DatePartSpecifier::MINUTE:
      if (!IntervalTryAddition<int64_t>(input, result.micros, number,
                                        Interval::MICROS_PER_MINUTE,
                                        error_message, fraction)) {
        return false;
      }
      break;
    case DatePartSpecifier::HOUR:
      if (!IntervalTryAddition<int64_t>(input, result.micros, number,
                                        Interval::MICROS_PER_HOUR,
                                        error_message, fraction)) {
        return false;
      }
      break;
    default:
      HandleCastError::AssignError(
        absl::StrCat("extract specifier \"", specifier_str,
                     "\" not supported for interval"),
        error_message, ERRCODE_INVALID_DATETIME_FORMAT);
      return false;
  }
  return true;
}

namespace {

class IntervalReader {
 public:
  IntervalReader(std::string_view input_p, interval_t& result_p,
                 std::string* error_message_p)
    : input(input_p),
      at(input_p.data()),
      end(input_p.data() + input_p.size()),
      result(result_p),
      error_message(error_message_p) {}

  bool Read() {
    if (at != end && absl::ascii_isdigit(*at) &&
        TakeClock(false, result.micros) && at == end) {
      return true;
    }
    at = input.data();
    result.micros = 0;
    if (Next() != 'P') {
      return ReadWords();
    }
    at++;
    return at != end && ReadDesignators();
  }

 private:
  struct Number {
    int64_t whole = 0;
    double fraction = 0;
  };

  struct IsoNumber {
    int64_t whole = 0;
    idx_t whole_digits = 0;
    idx_t fraction_digits = 0;
    int64_t exact_fraction = 0;
    double fraction = 0;
  };

  enum class Field : uint8_t {
    NONE,
    NUMBER,
    VALUE,
    UNIT,
  };

  char Next() const { return at == end ? '\0' : absl::ascii_toupper(*at); }

  template<typename IS_PART>
  std::string_view TakeWhile(IS_PART&& is_part) {
    const char* const first = at;
    const char* next = at;
    while (next != end && is_part(*next)) {
      next++;
    }
    at = next;
    return {first, next};
  }

  bool TakeSign() {
    return at != end && (*at == '-' || *at == '+') && *at++ == '-';
  }

  bool TakeDigits(int64_t& value, idx_t& count) {
    constexpr idx_t always_fits = std::numeric_limits<int64_t>::digits10;
    const char* const first = at;
    const char* next = at;
    int64_t taken = 0;
    for (; next != end && absl::ascii_isdigit(*next); next++) {
      const int64_t digit = *next - '0';
      if (static_cast<idx_t>(next - first) >= always_fits &&
          taken > (std::numeric_limits<int64_t>::max() - digit) / 10) {
        AssignFieldOverflowErrorOrThrow(input, error_message);
        return false;
      }
      taken = taken * 10 + digit;
    }
    at = next;
    value = taken;
    count = static_cast<idx_t>(next - first);
    return true;
  }

  std::string_view TakeFraction() {
    const char* const point = at++;
    TakeWhile(absl::ascii_isdigit);
    return {point, at};
  }

  int64_t TakeAtMost(int64_t most) {
    int64_t value = 0;
    for (; at != end && absl::ascii_isdigit(*at); at++) {
      value = std::min(value * 10 + (*at - '0'), most + 1);
    }
    return value;
  }

  bool TakeClock(bool negative, int64_t& micros) {
    int64_t hours = TakeAtMost(MOST_HOURS);
    if (!At(':')) {
      return false;
    }
    at++;
    int64_t minutes = TakeAtMost(Interval::SECS_PER_MINUTE);
    int64_t seconds = 0;
    if (At(':')) {
      at++;
      seconds = TakeAtMost(Interval::SECS_PER_MINUTE);
    } else if (At('.')) {
      seconds = std::exchange(minutes, std::exchange(hours, 0));
    }
    const int64_t fraction = At('.') ? MicrosOf(TakeFraction()) : 0;
    if (hours > MOST_HOURS || minutes >= Interval::MINS_PER_HOUR ||
        seconds > Interval::SECS_PER_MINUTE || At(':') || At('.')) {
      return false;
    }
    const auto total =
      static_cast<uint64_t>(hours * Interval::MICROS_PER_HOUR) +
      static_cast<uint64_t>(minutes * Interval::MICROS_PER_MINUTE +
                            seconds * Interval::MICROS_PER_SEC + fraction);
    if (total >
        static_cast<uint64_t>(std::numeric_limits<int64_t>::max()) + negative) {
      return false;
    }
    micros = static_cast<int64_t>(negative ? -total : total);
    return true;
  }

  static int64_t MicrosOf(std::string_view point_and_digits) {
    const auto digits = point_and_digits.substr(1);
    if (digits.size() > MICROSECOND_DIGITS) {
      return std::llrint(FractionOf(point_and_digits) *
                         static_cast<double>(Interval::MICROS_PER_SEC));
    }
    int64_t value = 0;
    for (const char digit : digits) {
      value = value * 10 + (digit - '0');
    }
    return value *
           NumericHelper::POWERS_OF_TEN[MICROSECOND_DIGITS - digits.size()];
  }

  static double FractionOf(std::string_view point_and_digits) {
    return point_and_digits.size() > 1
             ? Cast::Operation<string_t, double>(point_and_digits)
             : 0;
  }

  static bool IsNumberPart(char c) {
    return absl::ascii_isdigit(c) || c == '.' || c == ':' || c == '-';
  }

  bool At(char c) const { return at != end && *at == c; }

  bool AtNumberPart() const { return at != end && IsNumberPart(*at); }

  bool AddPart(DatePartSpecifier part, int64_t whole, double fraction = 0,
               std::string_view name = {}) {
    return AddIntervalPart(input, result, part, name, whole, fraction,
                           error_message);
  }

  [[gnu::always_inline]] bool AddWhole(DatePartSpecifier part, int64_t whole) {
    return AddIntervalPart(input, result, part, {}, whole, 0, error_message);
  }

  bool ReadWords() {
    while (SkipSeparators()) {
      if (IsNumberPart(*at) || *at == '+') {
        if (!ReadNumber()) {
          return false;
        }
        continue;
      }
      const auto word = TakeWhile(absl::ascii_isalpha);
      if (word.empty()) {
        return false;
      }
      if (absl::EqualsIgnoreCase(word, "ago")) {
        return (last == Field::VALUE || last == Field::UNIT) &&
               !SkipSeparators() && Negate();
      }
      if (!ReadUnit(word)) {
        return false;
      }
    }
    if (last == Field::NUMBER) {
      return !has_time && !number_before &&
             AddPart(DatePartSpecifier::SECOND, number.whole, number.fraction);
    }
    return last != Field::NONE;
  }

  bool SkipSeparators() {
    TakeWhile([](char c) {
      return absl::ascii_isspace(c) ||
             (absl::ascii_ispunct(c) && c != '.' && c != '+' && c != '-');
    });
    return at != end;
  }

  bool ReadNumber() {
    const bool after_clock = at == clock_end;
    const char sign = *at;
    const bool negative = TakeSign();
    const bool has_sign = sign == '-' || sign == '+';
    if (has_sign) {
      TakeWhile(absl::ascii_isspace);
    }
    const char* const first = at;
    Number next;
    idx_t digits;
    if (!TakeDigits(next.whole, digits)) {
      return false;
    }
    const char after = at == end ? '\0' : *at;
    if (after == ':') {
      at = first;
      return !(negative && after_clock) && ReadTime(negative) &&
             !(has_sign && At('-'));
    }
    if (after == '-' && digits != 0) {
      return ReadMonths(next.whole, negative);
    }
    if (after == '.') {
      const auto fraction = TakeFraction();
      digits += fraction.size();
      next.fraction = FractionOf(fraction);
    }
    if (digits == 0 || AtNumberPart() || number_before) {
      return false;
    }
    if (negative) {
      next.whole = -next.whole;
      next.fraction = -next.fraction;
    }
    if (last == Field::NUMBER) {
      number_before = number;
    }
    number = next;
    last = Field::NUMBER;
    return true;
  }

  bool ReadTime(bool negative) {
    int64_t micros;
    if (!TakeClock(negative, micros) || !FinishNumber(DatePartSpecifier::DAY)) {
      return false;
    }
    clock_end = at;
    has_time = true;
    last = Field::VALUE;
    return IntervalTryAddition<int64_t>(input, result.micros, micros, 1,
                                        error_message);
  }

  bool ReadMonths(int64_t years, bool negative) {
    at++;
    int64_t months;
    idx_t digits;
    if (last == Field::NUMBER || !TakeDigits(months, digits) ||
        months >= Interval::MONTHS_PER_YEAR || AtNumberPart()) {
      return false;
    }
    last = Field::VALUE;
    return AddPart(DatePartSpecifier::YEAR, negative ? -years : years) &&
           AddPart(DatePartSpecifier::MONTH, negative ? -months : months);
  }

  bool ReadUnit(std::string_view word) {
    if (last == Field::NONE || last == Field::UNIT) {
      return false;
    }
    DatePartSpecifier unit;
    if (!TryGetDatePartSpecifier(word, unit)) {
      if (last == Field::NUMBER) {
        HandleCastError::AssignError(
          absl::StrCat("extract specifier \"", word, "\" not recognized"),
          error_message, ERRCODE_INVALID_DATETIME_FORMAT);
      }
      return false;
    }
    const bool added = FinishNumber(unit, word);
    last = Field::UNIT;
    return added;
  }

  bool FinishNumber(DatePartSpecifier unit, std::string_view name = {}) {
    if (last != Field::NUMBER) {
      return true;
    }
    if (number_before) {
      if (unit != DatePartSpecifier::HOUR ||
          !AddPart(DatePartSpecifier::DAY, number_before->whole,
                   number_before->fraction)) {
        return false;
      }
      number_before.reset();
    }
    const auto micros = result.micros;
    if (!AddPart(unit, number.whole, number.fraction, name)) {
      return false;
    }
    if (has_time && !IsTimeUnit(unit)) {
      result.micros = micros;
    }
    return true;
  }

  static bool IsTimeUnit(DatePartSpecifier unit) {
    switch (unit) {
      case DatePartSpecifier::HOUR:
      case DatePartSpecifier::MINUTE:
      case DatePartSpecifier::SECOND:
      case DatePartSpecifier::MILLISECONDS:
      case DatePartSpecifier::MICROSECONDS:
        return true;
      default:
        return false;
    }
  }

  bool Negate() {
    if (result.months == std::numeric_limits<int32_t>::min() ||
        result.days == std::numeric_limits<int32_t>::min() ||
        result.micros == std::numeric_limits<int64_t>::min()) {
      AssignFieldOverflowErrorOrThrow(input, error_message);
      return false;
    }
    result.months = -result.months;
    result.days = -result.days;
    result.micros = -result.micros;
    return true;
  }

  bool ReadDesignators() {
    bool in_time = false;
    bool found = false;
    while (at != end) {
      if (Next() == 'T') {
        at++;
        in_time = true;
        found = false;
        continue;
      }
      const char* const first = at;
      const bool negative = TakeSign();
      int64_t whole;
      idx_t digits;
      if (!TakeDigits(whole, digits)) {
        return false;
      }
      auto part = PartOf(Next(), in_time);
      if (part && digits != 0) {
        if (!AddWhole(*part, negative ? -whole : whole)) {
          return false;
        }
      } else {
        at = first;
        IsoNumber next;
        if (!TakeIsoNumber(next)) {
          return false;
        }
        part = PartOf(Next(), in_time);
        if (!part) {
          if (found || !(in_time ? AddIsoTime(next) : AddIsoDate(next))) {
            return false;
          }
          continue;
        }
        if (!AddIso(*part, next)) {
          return false;
        }
      }
      at++;
      found = true;
    }
    return true;
  }

  static std::optional<DatePartSpecifier> PartOf(char designator,
                                                 bool in_time) {
    switch (designator) {
      case 'Y':
        return in_time ? std::nullopt : std::optional(DatePartSpecifier::YEAR);
      case 'M':
        return in_time ? DatePartSpecifier::MINUTE : DatePartSpecifier::MONTH;
      case 'W':
        return in_time ? std::nullopt : std::optional(DatePartSpecifier::WEEK);
      case 'D':
        return in_time ? std::nullopt : std::optional(DatePartSpecifier::DAY);
      case 'H':
        return in_time ? std::optional(DatePartSpecifier::HOUR) : std::nullopt;
      case 'S':
        return in_time ? std::optional(DatePartSpecifier::SECOND)
                       : std::nullopt;
      default:
        return std::nullopt;
    }
  }

  static int64_t SecondsOf(DatePartSpecifier part) {
    switch (part) {
      case DatePartSpecifier::DAY:
        return Interval::SECS_PER_DAY;
      case DatePartSpecifier::HOUR:
        return Interval::SECS_PER_HOUR;
      case DatePartSpecifier::MINUTE:
        return Interval::SECS_PER_MINUTE;
      case DatePartSpecifier::SECOND:
        return 1;
      default:
        return 0;
    }
  }

  bool TakeIsoNumber(IsoNumber& next) {
    const char* const first = at;
    const bool negative = TakeSign();
    if (!TakeDigits(next.whole, next.whole_digits)) {
      return false;
    }
    if (Next() == '.') {
      const auto fraction = TakeFraction();
      next.fraction_digits = fraction.size() - 1;
      next.fraction = FractionOf(fraction);
      if (next.fraction_digits <= MICROSECOND_DIGITS) {
        next.exact_fraction = MicrosOf(fraction);
      }
    }
    if (next.whole_digits + next.fraction_digits == 0) {
      return false;
    }
    if (Next() == 'E') {
      at++;
      TakeSign();
      TakeWhile(absl::ascii_isdigit);
      return ReadScientific({first, at}, next);
    }
    if (negative) {
      next.whole = -next.whole;
      next.fraction = -next.fraction;
      next.exact_fraction = -next.exact_fraction;
    }
    return true;
  }

  bool ReadScientific(std::string_view text, IsoNumber& next) {
    double value;
    if (!absl::SimpleAtod(text, &value)) {
      return false;
    }
    if (!(std::fabs(value) <= MAX_SCIENTIFIC)) {
      AssignFieldOverflowErrorOrThrow(input, error_message);
      return false;
    }
    next.whole = static_cast<int64_t>(value);
    next.fraction = value - static_cast<double>(next.whole);
    next.fraction_digits = MICROSECOND_DIGITS + 1;
    return true;
  }

  bool AddIso(DatePartSpecifier part, const IsoNumber& next) {
    if (next.fraction_digits == 0) {
      return AddPart(part, next.whole);
    }
    const auto seconds =
      next.fraction_digits <= MICROSECOND_DIGITS ? SecondsOf(part) : 0;
    return AddPart(part, next.whole, seconds == 0 ? next.fraction : 0) &&
           IntervalTryAddition<int64_t>(
             input, result.micros, next.exact_fraction, seconds, error_message);
  }

  bool AddIsoParts(DatePartSpecifier first, DatePartSpecifier second,
                   DatePartSpecifier third, const IsoNumber& next,
                   char separator) {
    if (!AddIso(first, next)) {
      return false;
    }
    for (const auto part : {second, third}) {
      if (Next() != separator) {
        break;
      }
      at++;
      IsoNumber following;
      if (!TakeIsoNumber(following) || !AddIso(part, following)) {
        return false;
      }
    }
    return true;
  }

  bool AddIsoDate(IsoNumber next) {
    if (next.whole_digits == 8 && Next() != '-') {
      const auto date = std::exchange(next.whole, next.whole % 100);
      return AddPart(DatePartSpecifier::YEAR, date / 10000) &&
             AddPart(DatePartSpecifier::MONTH, date / 100 % 100) &&
             AddIso(DatePartSpecifier::DAY, next);
    }
    return AddIsoParts(DatePartSpecifier::YEAR, DatePartSpecifier::MONTH,
                       DatePartSpecifier::DAY, next, '-') &&
           (at == end || Next() == 'T');
  }

  bool AddIsoTime(IsoNumber next) {
    if (next.whole_digits == 6 && at == end) {
      const auto time = std::exchange(next.whole, next.whole % 100);
      return AddPart(DatePartSpecifier::HOUR, time / 10000) &&
             AddPart(DatePartSpecifier::MINUTE, time / 100 % 100) &&
             AddIso(DatePartSpecifier::SECOND, next);
    }
    return AddIsoParts(DatePartSpecifier::HOUR, DatePartSpecifier::MINUTE,
                       DatePartSpecifier::SECOND, next, ':') &&
           at == end;
  }

  static constexpr double MAX_SCIENTIFIC = 1e15;
  static constexpr int64_t MOST_HOURS =
    std::numeric_limits<int64_t>::max() / Interval::MICROS_PER_HOUR;

  const std::string_view input;
  const char* at;
  const char* const end;
  interval_t& result;
  std::string* error_message;
  Number number;
  std::optional<Number> number_before;
  Field last = Field::NONE;
  bool has_time = false;
  const char* clock_end = nullptr;
};

}  // namespace

bool Interval::FromCString(const char* str, idx_t len, interval_t& result,
                           std::string* error_message, bool strict) {
  const std::string_view input(str, len);
  result.days = 0;
  result.micros = 0;
  result.months = 0;
  return IntervalReader(input, result, error_message).Read();
}

std::string Interval::ToString(const interval_t& interval) {
  char buffer[IntervalToStringCast::MAX_LENGTH];
  idx_t length = IntervalToStringCast::Format(interval, buffer);
  return std::string(buffer, length);
}

int64_t Interval::GetMilli(const interval_t& val) {
  int64_t milli_month, milli_day, milli;
  if (!TryMultiplyOperator::Operation(
        (int64_t)val.months, Interval::MICROS_PER_MONTH / 1000, milli_month)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATETIME_VALUE_OUT_OF_RANGE),
                    ERR_MSG("Could not convert Interval to Milliseconds"));
  }
  if (!TryMultiplyOperator::Operation(
        (int64_t)val.days, Interval::MICROS_PER_DAY / 1000, milli_day)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATETIME_VALUE_OUT_OF_RANGE),
                    ERR_MSG("Could not convert Interval to Milliseconds"));
  }
  milli = val.micros / 1000;
  if (!TryAddOperator::Operation<int64_t, int64_t, int64_t>(milli, milli_month,
                                                            milli)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATETIME_VALUE_OUT_OF_RANGE),
                    ERR_MSG("Could not convert Interval to Milliseconds"));
  }
  if (!TryAddOperator::Operation<int64_t, int64_t, int64_t>(milli, milli_day,
                                                            milli)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATETIME_VALUE_OUT_OF_RANGE),
                    ERR_MSG("Could not convert Interval to Milliseconds"));
  }
  return milli;
}

bool Interval::TryGetMicro(const interval_t& val, int64_t& micro_total) {
  int64_t micro_month, micro_day;
  micro_total = val.micros;
  if (!TryMultiplyOperator::Operation(
        (int64_t)val.months, Interval::MICROS_PER_MONTH, micro_month)) {
    return false;
  }
  if (!TryMultiplyOperator::Operation((int64_t)val.days,
                                      Interval::MICROS_PER_DAY, micro_day)) {
    return false;
  }
  if (!TryAddOperator::Operation<int64_t, int64_t, int64_t>(
        micro_total, micro_month, micro_total)) {
    return false;
  }
  if (!TryAddOperator::Operation<int64_t, int64_t, int64_t>(
        micro_total, micro_day, micro_total)) {
    return false;
  }

  return true;
}

int64_t Interval::GetMicro(const interval_t& val) {
  int64_t micro_month, micro_day, micro_total;
  micro_total = val.micros;
  if (!TryMultiplyOperator::Operation((int64_t)val.months, MICROS_PER_MONTH,
                                      micro_month)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATETIME_VALUE_OUT_OF_RANGE),
                    ERR_MSG("Could not convert Month to Microseconds"));
  }
  if (!TryMultiplyOperator::Operation((int64_t)val.days, MICROS_PER_DAY,
                                      micro_day)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATETIME_VALUE_OUT_OF_RANGE),
                    ERR_MSG("Could not convert Day to Microseconds"));
  }
  if (!TryAddOperator::Operation<int64_t, int64_t, int64_t>(
        micro_total, micro_month, micro_total)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATETIME_VALUE_OUT_OF_RANGE),
                    ERR_MSG("Could not convert Interval to Microseconds"));
  }
  if (!TryAddOperator::Operation<int64_t, int64_t, int64_t>(
        micro_total, micro_day, micro_total)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATETIME_VALUE_OUT_OF_RANGE),
                    ERR_MSG("Could not convert Interval to Microseconds"));
  }

  return micro_total;
}

int64_t Interval::GetNanoseconds(const interval_t& val) {
  int64_t nano;
  const auto micro_total = GetMicro(val);
  if (!TryMultiplyOperator::Operation(micro_total, NANOS_PER_MICRO, nano)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATETIME_VALUE_OUT_OF_RANGE),
                    ERR_MSG("Could not convert Interval to Nanoseconds"));
  }

  return nano;
}

interval_t Interval::GetAge(TimestampComponents ts1, TimestampComponents ts2,
                            bool is_negative) {
  // perform the differences
  auto year_diff = ts1.year - ts2.year;
  auto month_diff = ts1.month - ts2.month;
  auto day_diff = ts1.day - ts2.day;

  auto hour_diff = ts1.hour - ts2.hour;
  auto min_diff = ts1.minute - ts2.minute;
  auto sec_diff = ts1.second - ts2.second;
  auto micros_diff = ts1.microsecond - ts2.microsecond;

  // flip sign if necessary
  bool sign_flipped = false;
  if (is_negative) {
    year_diff = -year_diff;
    month_diff = -month_diff;
    day_diff = -day_diff;
    hour_diff = -hour_diff;
    min_diff = -min_diff;
    sec_diff = -sec_diff;
    micros_diff = -micros_diff;
    sign_flipped = true;
  }
  // now propagate any negative field into the next higher field
  while (micros_diff < 0) {
    micros_diff += MICROS_PER_SEC;
    sec_diff--;
  }
  while (sec_diff < 0) {
    sec_diff += SECS_PER_MINUTE;
    min_diff--;
  }
  while (min_diff < 0) {
    min_diff += MINS_PER_HOUR;
    hour_diff--;
  }
  while (hour_diff < 0) {
    hour_diff += HOURS_PER_DAY;
    day_diff--;
  }
  while (day_diff < 0) {
    if (is_negative) {
      day_diff += Date::IsLeapYear(ts1.year) ? Date::LEAP_DAYS[ts1.month]
                                             : Date::NORMAL_DAYS[ts1.month];
      month_diff--;
    } else {
      day_diff += Date::IsLeapYear(ts2.year) ? Date::LEAP_DAYS[ts2.month]
                                             : Date::NORMAL_DAYS[ts2.month];
      month_diff--;
    }
  }
  while (month_diff < 0) {
    month_diff += MONTHS_PER_YEAR;
    year_diff--;
  }

  // recover sign if necessary
  if (sign_flipped) {
    year_diff = -year_diff;
    month_diff = -month_diff;
    day_diff = -day_diff;
    hour_diff = -hour_diff;
    min_diff = -min_diff;
    sec_diff = -sec_diff;
    micros_diff = -micros_diff;
  }
  interval_t interval;
  interval.months = year_diff * MONTHS_PER_YEAR + month_diff;
  interval.days = day_diff;
  interval.micros =
    Time::FromTime(hour_diff, min_diff, sec_diff, micros_diff).value;

  return interval;
}

interval_t Interval::GetAge(timestamp_t timestamp_1, timestamp_t timestamp_2) {
  D_ASSERT(timestamp_1.IsFinite() && timestamp_2.IsFinite());

  auto ts_component1 = Timestamp::GetComponents(timestamp_1);
  auto ts_component2 = Timestamp::GetComponents(timestamp_2);

  return Interval::GetAge(ts_component1, ts_component2,
                          timestamp_1 < timestamp_2);
}

[[noreturn, gnu::noinline]] void Interval::ThrowInfiniteDifference() {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATETIME_VALUE_OUT_OF_RANGE),
                  ERR_MSG("cannot subtract infinite timestamps"));
}

[[noreturn, gnu::noinline]] void Interval::ThrowOutOfRange() {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATETIME_VALUE_OUT_OF_RANGE),
                  ERR_MSG("interval out of range"));
}

[[noreturn, gnu::noinline]] void Interval::ThrowMonthDayMillisRange() {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATETIME_VALUE_OUT_OF_RANGE),
                  ERR_MSG("a duration is out of range"));
}

[[noreturn, gnu::noinline]] void Interval::ThrowInvertRange(
  interval_t interval) {
  if (interval.days == std::numeric_limits<int32_t>::min()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATETIME_VALUE_OUT_OF_RANGE),
                    ERR_MSG("Interval days value out of range"));
  }
  if (interval.micros == std::numeric_limits<int64_t>::min()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATETIME_VALUE_OUT_OF_RANGE),
                    ERR_MSG("Interval micros value out of range"));
  }
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATETIME_VALUE_OUT_OF_RANGE),
                  ERR_MSG("Interval months value out of range"));
}

date_t Interval::Add(date_t left, interval_t right) {
  if (!left.IsFinite()) {
    return left;
  }
  date_t result;
  if (right.months != 0) {
    int32_t year, month, day;
    Date::Convert(left, year, month, day);
    int32_t year_diff = right.months / Interval::MONTHS_PER_YEAR;
    year += year_diff;
    month += right.months - year_diff * Interval::MONTHS_PER_YEAR;
    if (month > Interval::MONTHS_PER_YEAR) {
      year++;
      month -= Interval::MONTHS_PER_YEAR;
    } else if (month <= 0) {
      year--;
      month += Interval::MONTHS_PER_YEAR;
    }
    day = std::min<int32_t>(day, Date::MonthDays(year, month));
    result = Date::FromDate(year, month, day);
  } else {
    result = left;
  }
  if (right.days != 0) {
    if (!TryAddOperator::Operation(result.days, right.days, result.days)) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATETIME_VALUE_OUT_OF_RANGE),
                      ERR_MSG("Date out of range"));
    }
  }
  if (right.micros != 0) {
    if (!TryAddOperator::Operation(
          result.days, int32_t(right.micros / Interval::MICROS_PER_DAY),
          result.days)) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATETIME_VALUE_OUT_OF_RANGE),
                      ERR_MSG("Date out of range"));
    }
  }
  if (!result.IsFinite()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATETIME_VALUE_OUT_OF_RANGE),
                    ERR_MSG("Date out of range"));
  }
  return result;
}

dtime_t Interval::Add(dtime_t left, interval_t right, date_t& date) {
  int64_t diff = right.micros - ((right.micros / Interval::MICROS_PER_DAY) *
                                 Interval::MICROS_PER_DAY);
  left += diff;
  if (left.value >= Interval::MICROS_PER_DAY) {
    left.value -= Interval::MICROS_PER_DAY;
    date.days++;
  } else if (left.value < 0) {
    left.value += Interval::MICROS_PER_DAY;
    date.days--;
  }
  return left;
}

dtime_tz_t Interval::Add(dtime_tz_t left, interval_t right, date_t& date) {
  return dtime_tz_t(Interval::Add(left.time(), right, date), left.offset());
}

timestamp_t Interval::AddCalendar(timestamp_t left, interval_t right) {
  date_t date;
  dtime_t time;
  Timestamp::Convert(left, date, time);
  auto new_date = Interval::Add(date, right);
  auto new_time = Interval::Add(time, right, new_date);
  return Timestamp::FromDatetime(new_date, new_time);
}

}  // namespace duckdb
