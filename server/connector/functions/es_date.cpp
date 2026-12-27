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

#include "connector/functions/es_date.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>
#include <absl/strings/match.h>
#include <absl/strings/numbers.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_format.h>
#include <absl/strings/str_split.h>
#include <absl/strings/strip.h>

#include <array>
#include <iresearch/common/types/date.hpp>
#include <iresearch/common/types/interval.hpp>
#include <iresearch/common/types/time.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <iresearch/utils/shared.hpp>

namespace sdb::connector {
namespace {

using duckdb::Interval;
using Option = EsDateFormat::Option;
using Piece = EsDateFormat::Piece;

constexpr std::array<std::string_view, 12> kMonths{"Jan", "Feb", "Mar", "Apr",
                                                   "May", "Jun", "Jul", "Aug",
                                                   "Sep", "Oct", "Nov", "Dec"};

struct Fields {
  int32_t year = 1970;
  int32_t month = 1;
  int32_t day = 1;
  int32_t hour = 0;
  int32_t minute = 0;
  int32_t second = 0;
  int32_t micros = 0;
  int32_t nanos = 0;   // after the micros
  int32_t offset = 0;  // in minutes
  // The length of time that the text names.
  int64_t step = Interval::MICROS_PER_DAY;
  // A date_nanos takes a fraction for a single nanosecond.
  bool exact = false;
  // The text says what its offset is.
  bool zoned = false;
};

IRS_FORCE_INLINE bool ReadDigits(std::string_view& text, size_t count,
                                 int32_t& out) {
  if (text.size() < count) {
    return false;
  }
  int32_t value = 0;
  for (size_t i = 0; i < count; ++i) {
    const auto digit = static_cast<unsigned char>(text[i] - '0');
    if (digit > 9) {
      return false;
    }
    value = value * 10 + digit;
  }
  text.remove_prefix(count);
  out = value;
  return true;
}

bool ReadDigits(std::string_view& text, size_t min, size_t max, int32_t& out) {
  size_t count = 0;
  while (count < max && count < text.size() &&
         absl::ascii_isdigit(static_cast<unsigned char>(text[count]))) {
    ++count;
  }
  return count >= min && ReadDigits(text, count, out);
}

bool ReadFraction(std::string_view& text, size_t min, size_t max, Fields& out) {
  constexpr size_t kMicros = 6;
  constexpr size_t kNanos = 9;
  size_t given = 0;
  int32_t micros = 0;
  int32_t nanos = 0;
  for (int32_t digit = 0; given < max && ReadDigits(text, 1, digit); ++given) {
    auto& part = given < kMicros ? micros : nanos;
    part = part * 10 + digit;
  }
  for (size_t i = given; i < kMicros; ++i) {
    micros *= 10;
  }
  for (size_t i = given; i > kMicros && i < kNanos; ++i) {
    nanos *= 10;
  }
  out.micros = micros;
  out.nanos = nanos;
  out.exact = true;
  return given >= min;
}

// 'Z': +hhmm, 'X': +hh and +hhmm, 'C': +hh:mm, 'O': any of them.
bool ReadZone(std::string_view& text, char kind, bool utc, int32_t& offset) {
  offset = 0;
  if (utc && absl::ConsumePrefix(&text, "Z")) {
    return true;
  }
  const bool west = text.starts_with('-');
  int32_t hours = 0;
  int32_t minutes = 0;
  if (!west && !text.starts_with('+')) {
    return false;
  }
  text.remove_prefix(1);
  if (!ReadDigits(text, 2, hours)) {
    return false;
  }
  const bool colon =
    (kind == 'C' || kind == 'O') && absl::ConsumePrefix(&text, ":");
  if (kind == 'C' && !colon) {
    return false;
  }
  if (!ReadDigits(text, 2, minutes) && (colon || kind == 'Z')) {
    return false;
  }
  offset = hours * 60 + minutes;
  if (minutes > 59 || offset > 18 * 60) {
    return false;
  }
  offset = west ? -offset : offset;
  return true;
}

bool ToInstant(const Fields& fields, duckdb::timestamp_t& out) {
  if (!duckdb::Date::IsValid(fields.year, fields.month, fields.day) ||
      fields.hour > 23 || fields.minute > 59 || fields.second > 59) {
    return false;
  }
  const auto local = duckdb::Timestamp::FromDatetime(
    duckdb::Date::FromDate(fields.year, fields.month, fields.day),
    duckdb::Time::FromTime(fields.hour, fields.minute, fields.second,
                           fields.micros));
  out = duckdb::timestamp_t{local.value -
                            fields.offset * Interval::MICROS_PER_MINUTE};
  return true;
}

// strict_date_optional_time
bool ReadIso(std::string_view text, Fields& out) {
  const bool negative = absl::ConsumePrefix(&text, "-");
  if (!ReadDigits(text, 4, out.year)) {
    return false;
  }
  out.year = negative ? -out.year : out.year;
  if (text.empty()) {
    return true;
  }
  if (!absl::ConsumePrefix(&text, "-") || !ReadDigits(text, 2, out.month)) {
    return false;
  }
  if (text.empty()) {
    return true;
  }
  if (!absl::ConsumePrefix(&text, "-") || !ReadDigits(text, 2, out.day)) {
    return false;
  }
  if (text.empty()) {
    return true;
  }
  if (!absl::ConsumePrefix(&text, "T")) {
    return false;
  }
  if (text.empty()) {
    return true;
  }
  if (!ReadDigits(text, 2, out.hour)) {
    return false;
  }
  out.step = Interval::MICROS_PER_HOUR;
  if (absl::ConsumePrefix(&text, ":")) {
    if (!ReadDigits(text, 2, out.minute)) {
      return false;
    }
    out.step = Interval::MICROS_PER_MINUTE;
    if (absl::ConsumePrefix(&text, ":")) {
      if (!ReadDigits(text, 2, out.second)) {
        return false;
      }
      out.step = Interval::MICROS_PER_SEC;
      if (text.starts_with('.') || text.starts_with(',')) {
        text.remove_prefix(1);
        if (!ReadFraction(text, 1, 9, out)) {
          return false;
        }
        out.step = Interval::MICROS_PER_MSEC;
      }
    }
  }
  if (text.empty()) {
    return true;
  }
  out.zoned = true;
  return ReadZone(text, 'O', true, out.offset) && text.empty();
}

// The pieces of a pattern: 'y', 'M', 'd', 'H', 'm' and 's' are numbers, 'Y' a
// year of this century, 'N' the name of a month, 'S' the digits of a fraction,
// 'F' a fraction with its point, 'Z', 'X', 'C' and 'O' an offset (max = 1: UTC
// is a "Z"), '[' and ']' an optional part, '=' the character in `min`.
bool ReadPieces(std::span<const Piece> pieces, std::string_view& text,
                Fields& out) {
  for (size_t i = 0; i < pieces.size(); ++i) {
    const auto [kind, min, max, _] = pieces[i];
    const auto number = [&](int32_t& field, int64_t step) {
      out.step = std::min(out.step, step);
      return ReadDigits(text, min, max, field);
    };
    bool ok = true;
    switch (kind) {
      case '=':
        ok = text.starts_with(static_cast<char>(min));
        text.remove_prefix(ok);
        break;
      case 'y':
        ok = number(out.year, Interval::MICROS_PER_DAY);
        break;
      case 'Y':
        ok = number(out.year, Interval::MICROS_PER_DAY);
        out.year += 2000;
        break;
      case 'M':
        ok = number(out.month, Interval::MICROS_PER_DAY);
        break;
      case 'N': {
        const auto month = absl::c_find(kMonths, text.substr(0, 3));
        ok = month != kMonths.end();
        if (ok) {
          out.month = static_cast<int32_t>(month - kMonths.begin()) + 1;
          text.remove_prefix(3);
        }
        break;
      }
      case 'd':
        ok = number(out.day, Interval::MICROS_PER_DAY);
        break;
      case 'H':
        ok = number(out.hour, Interval::MICROS_PER_HOUR);
        break;
      case 'm':
        ok = number(out.minute, Interval::MICROS_PER_MINUTE);
        break;
      case 's':
        ok = number(out.second, Interval::MICROS_PER_SEC);
        break;
      case 'F':
        ok = absl::ConsumePrefix(&text, ".");
        [[fallthrough]];
      case 'S':
        out.step = Interval::MICROS_PER_MSEC;
        ok = ok && ReadFraction(text, min, max, out);
        break;
      case '[': {
        size_t end = i + 1;
        for (size_t depth = 1; depth != 0; ++end) {
          depth += pieces[end].kind == '[' ? 1 : 0;
          depth -= pieces[end].kind == ']' ? 1 : 0;
        }
        auto rest = text;
        auto fields = out;
        if (ReadPieces(pieces.subspan(i + 1, end - i - 2), rest, fields)) {
          text = rest;
          out = fields;
        }
        i = end - 1;
        break;
      }
      default:
        out.zoned = true;
        ok = ReadZone(text, kind, max != 0, out.offset);
    }
    if (!ok) {
      return false;
    }
  }
  return true;
}

int64_t FloorMillis(int64_t micros) {
  const auto rest = micros % Interval::MICROS_PER_MSEC;
  return micros - (rest < 0 ? rest + Interval::MICROS_PER_MSEC : rest);
}

bool ReadEpoch(std::string_view text, int64_t unit, Fields& fields,
               duckdb::timestamp_t& out) {
  const auto point = std::min(text.find('.'), text.size());
  const auto whole = text.substr(0, point);
  const auto digits = absl::StripPrefix(whole, "-");
  const bool negative = digits.size() != whole.size();
  int64_t units = 0;
  if (digits.empty() ||
      !absl::ascii_isdigit(static_cast<unsigned char>(digits.front())) ||
      !absl::SimpleAtoi(whole, &units) ||
      !duckdb::Timestamp::TryFromEpochUnits(units, unit, out.value)) {
    return false;
  }
  fields.step = unit;
  fields.zoned = true;
  if (point != text.size()) {
    text.remove_prefix(point + 1);
    if (!ReadFraction(text, 1, 9, fields) || !text.empty()) {
      return false;
    }
    const auto billionths =
      int64_t{fields.micros} * Interval::NANOS_PER_MICRO + fields.nanos;
    const auto part = billionths / (Interval::MICROS_PER_SEC / unit);
    const auto nanos = negative ? -part : part;
    const auto after =
      (nanos % Interval::NANOS_PER_MICRO + Interval::NANOS_PER_MICRO) %
      Interval::NANOS_PER_MICRO;
    out.value += (nanos - after) / Interval::NANOS_PER_MICRO;
    fields.nanos = static_cast<int32_t>(after);
    fields.step = Interval::MICROS_PER_MSEC;
  }
  return true;
}

bool ReadOption(const Option& option, std::string_view text, Fields& fields,
                duckdb::timestamp_t& out) {
  switch (option.kind) {
    case Option::Kind::Iso:
      return ReadIso(text, fields) && ToInstant(fields, out);
    case Option::Kind::EpochMillis:
      return ReadEpoch(text, Interval::MICROS_PER_MSEC, fields, out);
    case Option::Kind::EpochSecond:
      return ReadEpoch(text, Interval::MICROS_PER_SEC, fields, out);
    case Option::Kind::Pattern:
      return !text.empty() && ReadPieces(option.pieces, text, fields) &&
             text.empty() && fields.year != 0 && ToInstant(fields, out);
  }
  return false;
}

[[noreturn]] IRS_NO_INLINE void Refuse(std::string_view format,
                                       std::string_view reason) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                  ERR_MSG("Invalid format: [", format, "]: ", reason));
}

struct Named {
  std::string_view name;
  std::string_view pattern;
};

// `strict_` in front of a name is dropped if the name isn't here itself.
// Without it, numbers may have fewer digits, except in the `basic_` ones.
constexpr auto kNamed = std::to_array<Named>({
  {"basic_date", "yyyyMMdd"},
  {"basic_date_time", "yyyyMMdd'T'HHmmss.SSSO"},
  {"basic_date_time_no_millis", "yyyyMMdd'T'HHmmssO"},
  {"date", "yyyy[-MM[-dd]]"},
  {"date_hour", "yyyy-MM-dd'T'HH"},
  {"date_hour_minute", "yyyy-MM-dd'T'HH:mm"},
  {"date_hour_minute_second", "yyyy-MM-dd'T'HH:mm:ss"},
  {"date_hour_minute_second_fraction", "yyyy-MM-dd'T'HH:mm:ssF"},
  {"date_hour_minute_second_millis", "yyyy-MM-dd'T'HH:mm:ss.SSS"},
  {"date_optional_time", "yyyy[-MM[-dd['T'HH[:mm[:ss[F]][O]]]]]"},
  {"date_time", "yyyy-MM-dd'T'HH:mm:ssFO"},
  {"date_time_no_millis", "yyyy-MM-dd'T'HH:mm:ssO"},
  {"hour", "HH"},
  {"hour_minute", "HH:mm"},
  {"hour_minute_second", "HH:mm:ss"},
  {"hour_minute_second_millis", "HH:mm:ss.SSS"},
  {"strict_date", "yyyy-MM-dd"},
  {"strict_date_optional_time_nanos", "yyyy[-MM[-dd['T'HH:mm:ss[f][O]]]]"},
  {"strict_date_time", "yyyy-MM-dd'T'HH:mm:ss[f]O"},
  {"year", "yyyy"},
  {"year_month", "yyyy-MM"},
  {"year_month_day", "yyyy-MM-dd"},
});

constexpr auto kOtherNames = std::to_array<std::string_view>({
  "basic_ordinal_date",
  "basic_ordinal_date_time",
  "basic_ordinal_date_time_no_millis",
  "basic_t_time",
  "basic_t_time_no_millis",
  "basic_time",
  "basic_time_no_millis",
  "basic_week_date",
  "basic_week_date_time",
  "basic_week_date_time_no_millis",
  "ordinal_date",
  "ordinal_date_time",
  "ordinal_date_time_no_millis",
  "t_time",
  "t_time_no_millis",
  "time",
  "time_no_millis",
  "week_date",
  "week_date_time",
  "week_date_time_no_millis",
  "weekyear",
  "weekyear_week",
  "weekyear_week_day",
});

bool IsNumber(char kind) { return absl::StrContains("yYMdHmsS", kind); }

// `named` patterns also have F, O and f, a fraction that is written in full.
std::vector<Piece> ParsePattern(std::string_view format,
                                std::string_view pattern, bool named) {
  constexpr std::string_view kUnsupported = "the pattern is not supported yet";
  std::vector<Piece> pieces;
  size_t depth = 0;
  const auto literal = [&](char c) {
    pieces.push_back({'=', static_cast<uint8_t>(c), 0});
  };
  for (size_t i = 0; i < pattern.size();) {
    const char c = pattern[i];
    size_t run = 1;
    while (i + run < pattern.size() && pattern[i + run] == c) {
      ++run;
    }
    if (c == '\'') {
      const auto rest = pattern.substr(++i);
      if (rest.starts_with(c)) {
        literal(c);
        ++i;
        continue;
      }
      size_t end = 0;
      while (end < rest.size() &&
             (rest[end] != c || rest.substr(end + 1).starts_with(c))) {
        literal(rest[end]);
        end += rest[end] == c ? 2 : 1;
      }
      if (end >= rest.size()) {
        Refuse(format, "Pattern ends with an incomplete string literal");
      }
      i += end + 1;
      continue;
    }
    if (!absl::ascii_isalpha(static_cast<unsigned char>(c))) {
      if (c == '#' || c == '{' || c == '}') {
        Refuse(format, absl::StrCat("Pattern includes reserved character: '",
                                    std::string_view{&c, 1}, "'"));
      }
      if (c == '[') {
        ++depth;
      } else if (c == ']' && depth-- == 0) {
        Refuse(format, "Pattern invalid as it contains ] without previous [");
      }
      if (c == '[' || c == ']') {
        pieces.push_back({c, 0, 0});
      } else {
        literal(c);
      }
      ++i;
      continue;
    }
    i += run;
    const auto width = static_cast<uint8_t>(std::min<size_t>(run, 9));
    const auto piece = [&] -> std::optional<Piece> {
      switch (c) {
        case 'y':
        case 'u':
          return run == 4   ? std::optional{Piece{'y', 4, 4}}
                 : run == 2 ? std::optional{Piece{'Y', 2, 2}}
                 : run == 1 ? std::optional{Piece{'y', 1, 4}}
                            : std::nullopt;
        case 'M':
          if (run == 3) {
            return Piece{'N', 3, 3};
          }
          [[fallthrough]];
        case 'd':
        case 'H':
        case 'm':
        case 's':
          return run <= 2 ? std::optional{Piece{c, width, 2}} : std::nullopt;
        case 'S':
          return run <= 9 ? std::optional{Piece{c, width, width}}
                          : std::nullopt;
        case 'X':
        case 'x':
          return run <= 3 ? std::optional{Piece{"XZC"[run - 1], 0,
                                                static_cast<uint8_t>(c == 'X')}}
                          : std::nullopt;
        case 'Z':
          return run <= 3   ? std::optional{Piece{'Z', 0, 0}}
                 : run == 5 ? std::optional{Piece{'C', 0, 1}}
                            : std::nullopt;
        case 'F':
          return named ? std::optional{Piece{'F', 1, 9}} : std::nullopt;
        case 'f':
          return named ? std::optional{Piece{'F', 1, 9, 9}} : std::nullopt;
        case 'O':
          return named ? std::optional{Piece{'O', 0, 1}} : std::nullopt;
        default:
          return std::nullopt;
      }
    }();
    if (!piece) {
      if (!absl::StrContains("ABDEFGKLNOQSVWXYZaBcdeghkmnpqsuvwxyzMH", c)) {
        Refuse(format, absl::StrCat("Unknown pattern letter: ",
                                    std::string_view{&c, 1}));
      }
      Refuse(format, kUnsupported);
    }
    if (IsNumber(piece->kind) && !pieces.empty() &&
        IsNumber(pieces.back().kind) &&
        pieces.back().min != pieces.back().max) {
      Refuse(format, kUnsupported);
    }
    pieces.push_back(*piece);
  }
  for (; depth != 0; --depth) {
    pieces.push_back({']', 0, 0});
  }
  return pieces;
}

Option ParseOption(std::string_view format) {
  if (format.empty()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("Cannot have empty element in multi date format pattern"));
  }
  if (format == "strict_date_optional_time" || format == "iso8601") {
    return {.kind = Option::Kind::Iso};
  }
  if (format == "epoch_millis") {
    return {.kind = Option::Kind::EpochMillis};
  }
  if (format == "epoch_second") {
    return {.kind = Option::Kind::EpochSecond};
  }
  const auto base = absl::StripPrefix(format, "strict_");
  const auto find = [](std::string_view name) {
    return absl::c_find_if(
      kNamed, [&](const Named& entry) { return entry.name == name; });
  };
  auto named = find(format);
  if (named == kNamed.end()) {
    named = find(base);
  }
  if (named == kNamed.end() || (base != format && base.starts_with("basic_"))) {
    if (absl::c_linear_search(kOtherNames, base)) {
      Refuse(format, "the format is not supported yet");
    }
    return {.kind = Option::Kind::Pattern,
            .pieces = ParsePattern(format, format, false)};
  }
  Option option{.kind = Option::Kind::Pattern,
                .pieces = ParsePattern(format, named->pattern, true)};
  if (base == format && !format.starts_with("basic_")) {
    for (auto& piece : option.pieces) {
      if (absl::StrContains("yMdHms", piece.kind)) {
        piece.width = piece.min;
        piece.min = 1;
      }
    }
  }
  return option;
}

bool IsEpoch(const Option& option) {
  return option.kind == Option::Kind::EpochMillis ||
         option.kind == Option::Kind::EpochSecond;
}

EsDate WholeStep(duckdb::timestamp_t value, int64_t step) {
  return {value, duckdb::timestamp_t{value.value + step - 1}};
}

// What to add to the time of a text to have it in UTC, in microseconds.
int64_t ToUtc(int64_t micros, const Fields& fields,
              const duckdb::datetime::TimeZone* zone) {
  if (!zone || fields.zoned) {
    return 0;
  }
  const auto local = FloorMillis(micros) / Interval::MICROS_PER_MSEC;
  return (EsInstant(local, *zone) - local) * Interval::MICROS_PER_MSEC;
}

// 'C' and 'O' = "+05:30", 'X' = "+0530" and "+05" for whole hours, 'Z' =
// "+0530".
std::string OffsetText(int64_t millis, char kind) {
  const auto minutes =
    std::abs(millis) / (Interval::SECS_PER_MINUTE * Interval::MSECS_PER_SEC);
  const auto hour = minutes / Interval::MINS_PER_HOUR;
  const auto minute = minutes % Interval::MINS_PER_HOUR;
  const auto sign = millis < 0 ? "-" : "+";
  const bool colon = kind == 'C' || kind == 'O';
  return kind == 'X' && minute == 0
           ? absl::StrFormat("%s%02d", sign, hour)
           : absl::StrFormat("%s%02d%s%02d", sign, hour, colon ? ":" : "",
                             minute);
}

}  // namespace

int64_t EsInstant(int64_t local, const duckdb::datetime::TimeZone& zone) {
  using duckdb::datetime::LocalOption;
  int32_t raw = 0;
  int32_t dst = 0;
  zone.GetOffsetFromLocal(local, LocalOption::FORMER, LocalOption::FORMER, raw,
                          dst);
  return local - raw - dst;
}

std::optional<EsDate> EsDateFromEpochMs(int64_t ms) {
  duckdb::timestamp_t value;
  if (!duckdb::Timestamp::TryFromEpochUnits(ms, Interval::MICROS_PER_MSEC,
                                            value.value)) {
    return std::nullopt;
  }
  return WholeStep(value, Interval::MICROS_PER_MSEC);
}

std::string_view EsNanosProblem(absl::int128 value) {
  return value < 0 ? "is before the epoch in 1970 and cannot be stored in "
                     "nanosecond resolution"
         // The largest number is infinity in the column.
         : value >= std::numeric_limits<int64_t>::max()
           ? "is after 2262-04-11T23:47:16.854775806 and cannot be stored in "
             "nanosecond resolution"
           : "";
}

EsDateFormat::EsDateFormat(std::string_view format) {
  for (const std::string_view option :
       absl::StrSplit(format.empty() ? kEsDateFormat : format, "||")) {
    _options.push_back(ParseOption(option));
  }
}

bool EsDateFormat::Read(std::string_view text, duckdb::timestamp_t& out) const {
  return absl::c_any_of(_options, [&](const Option& option) {
    Fields fields;
    if (!ReadOption(option, text, fields, out)) {
      return false;
    }
    // Rounds down to the millisecond, as Elasticsearch keeps dates.
    if (IsEpoch(option)) {
      out.value = FloorMillis(out.value);
    }
    return true;
  });
}

std::optional<EsNanos> EsDateFormat::ReadNanos(
  std::string_view text, const duckdb::datetime::TimeZone* zone) const {
  for (const auto& option : _options) {
    Fields fields;
    // The digits after the last nanosecond of a millisecond.
    if (option.kind == Option::Kind::EpochMillis &&
        text.size() - std::min(text.find('.'), text.size()) > 7) {
      continue;
    }
    if (duckdb::timestamp_t value; ReadOption(option, text, fields, value)) {
      const auto nanos = [&](int64_t micros, int32_t after) {
        return (absl::int128{micros} + ToUtc(micros, fields, zone)) *
                 Interval::NANOS_PER_MICRO +
               after;
      };
      const auto first = nanos(value.value, fields.nanos);
      return EsNanos{first, fields.exact
                              ? first
                              : nanos(value.value + fields.step - 1, 999)};
    }
  }
  return std::nullopt;
}

std::optional<EsDate> EsDateFormat::ReadQuery(
  std::string_view text, const duckdb::datetime::TimeZone* zone) const {
  for (const auto& option : _options) {
    Fields fields;
    if (duckdb::timestamp_t value; ReadOption(option, text, fields, value)) {
      auto date =
        WholeStep(duckdb::timestamp_t{FloorMillis(value.value)}, fields.step);
      date.first.value += ToUtc(date.first.value, fields, zone);
      date.last.value += ToUtc(date.last.value, fields, zone);
      return date;
    }
  }
  return std::nullopt;
}

std::string EsDateFormat::Write(duckdb::timestamp_t value,
                                int64_t offset) const {
  return Write(FloorMillis(value.value) / Interval::MICROS_PER_MSEC, 0, offset);
}

std::string EsDateFormat::WriteNanos(int64_t value) const {
  return Write(value / Interval::NANOS_PER_MSEC,
               value % Interval::NANOS_PER_MSEC, 0);
}

std::string EsDateFormat::Write(int64_t millis, int64_t nanos,
                                int64_t offset) const {
  const auto& option = _options.front();
  const auto trimmed = [](std::string text, size_t least) {
    while (text.size() > least && text.ends_with('0')) {
      text.pop_back();
    }
    return text;
  };
  if (option.kind == Option::Kind::EpochMillis) {
    return nanos == 0 ? absl::StrCat(millis)
                      : trimmed(absl::StrFormat("%d.%06d", millis, nanos), 0);
  }
  const auto micros = millis * Interval::MICROS_PER_MSEC;
  duckdb::date_t date;
  duckdb::dtime_t time;
  duckdb::Timestamp::Convert(
    duckdb::timestamp_t{micros + offset * Interval::MICROS_PER_MSEC}, date,
    time);
  int32_t year = 0;
  int32_t month = 0;
  int32_t day = 0;
  duckdb::Date::Convert(date, year, month, day);
  int32_t hour = 0;
  int32_t minute = 0;
  int32_t second = 0;
  int32_t fraction = 0;
  duckdb::Time::Convert(time, hour, minute, second, fraction);
  // Its nine digits.
  const auto digits =
    absl::StrFormat("%03d%06d", fraction / Interval::MICROS_PER_MSEC, nanos);
  if (option.kind == Option::Kind::EpochSecond) {
    const auto rest = trimmed(digits, 0);
    return absl::StrCat((micros - fraction) / Interval::MICROS_PER_SEC,
                        rest.empty() ? "" : ".", rest);
  }
  if (option.kind == Option::Kind::Iso) {
    return absl::StrFormat("%04d-%02d-%02dT%02d:%02d:%02d.%03d%s", year, month,
                           day, hour, minute, second,
                           fraction / Interval::MICROS_PER_MSEC,
                           offset == 0 ? "Z" : OffsetText(offset, 'C'));
  }
  std::string text;
  const auto number = [&](int32_t field, const Piece& piece) {
    absl::StrAppendFormat(
      &text, "%0*d", static_cast<int>(std::max(piece.min, piece.width)), field);
  };
  for (const auto& piece : option.pieces) {
    switch (piece.kind) {
      case '=':
        text.push_back(static_cast<char>(piece.min));
        break;
      case 'y':
        number(year, piece);
        break;
      case 'Y':
        number(year % 100, piece);
        break;
      case 'M':
        number(month, piece);
        break;
      case 'N':
        absl::StrAppend(&text, kMonths[month - 1]);
        break;
      case 'd':
        number(day, piece);
        break;
      case 'H':
        number(hour, piece);
        break;
      case 'm':
        number(minute, piece);
        break;
      case 's':
        number(second, piece);
        break;
      case 'F':
        absl::StrAppend(
          &text, ".",
          trimmed(digits.substr(0, std::max<size_t>(3, piece.width)), 3));
        break;
      case 'S':
        absl::StrAppend(&text, std::string_view{digits}.substr(0, piece.max));
        break;
      case '[':
      case ']':
        break;
      default:
        absl::StrAppend(&text, piece.max != 0 && offset == 0
                                 ? "Z"
                                 : OffsetText(offset, piece.kind));
    }
  }
  return text;
}

bool ReadEsDate(std::string_view text, duckdb::timestamp_t& out) {
  Fields fields;
  if (ReadIso(text, fields)) [[likely]] {
    return ToInstant(fields, out);
  }
  if (!ReadEpoch(text, Interval::MICROS_PER_MSEC, fields, out)) {
    return false;
  }
  out.value = FloorMillis(out.value);
  return true;
}

std::optional<std::string_view> DetectEsDate(std::string_view text) {
  constexpr std::string_view kYear = "0000";
  Fields fields;
  duckdb::timestamp_t value;
  if (text.size() <= kYear.size()) {
    return std::nullopt;
  }
  if (text[kYear.size()] == '/') {
    static const EsDateFormat kSlash{kEsSlashDateFormat};
    return kSlash.Read(text, value) ? std::optional{kEsSlashDateFormat}
                                    : std::nullopt;
  }
  return ReadIso(text, fields) && ToInstant(fields, value) &&
             absl::StrContains(text.substr(1), '-')
           ? std::optional{std::string_view{}}
           : std::nullopt;
}

}  // namespace sdb::connector
