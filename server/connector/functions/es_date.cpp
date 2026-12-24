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

#include "connector/functions/es_date.h"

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
  int32_t offset = 0;  // in minutes
  // The length of time that the text names.
  int64_t step = Interval::MICROS_PER_DAY;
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

bool ReadFraction(std::string_view& text, size_t min, size_t max,
                  int32_t& micros) {
  size_t given = 0;
  micros = 0;
  for (int32_t digit = 0; given < max && ReadDigits(text, 1, digit); ++given) {
    if (given < 6) {
      micros = micros * 10 + digit;
    }
  }
  for (size_t i = given; i < 6; ++i) {
    micros *= 10;
  }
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
        if (!ReadFraction(text, 1, 9, out.micros)) {
          return false;
        }
        out.step = Interval::MICROS_PER_MSEC;
      }
    }
  }
  return text.empty() ||
         (ReadZone(text, 'O', true, out.offset) && text.empty());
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
        ok = ok && ReadFraction(text, min, max, out.micros);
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

// Rounds down to the millisecond, as Elasticsearch keeps dates.
bool ReadEpoch(std::string_view text, int64_t unit, int64_t& step,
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
  step = unit;
  if (point != text.size()) {
    text.remove_prefix(point + 1);
    int32_t micros = 0;
    if (!ReadFraction(text, 1, 9, micros) || !text.empty()) {
      return false;
    }
    const int64_t part = micros / (Interval::MICROS_PER_SEC / unit);
    out.value = FloorMillis(out.value + (negative ? -part : part));
    step = Interval::MICROS_PER_MSEC;
  }
  return true;
}

enum class OldForm : uint8_t {
  None,
  Iso,
  Slash,
};

struct OldDate {
  OldForm form = OldForm::None;
  duckdb::timestamp_t value;
};

// What date fields read before formats were supported.
OldDate ParseOldDate(std::string_view text) {
  const auto digits = [&](size_t count, int32_t& out) {
    if (text.size() < count ||
        !absl::c_all_of(text.substr(0, count), absl::ascii_isdigit)) {
      return false;
    }
    out = 0;
    for (const char c : text.substr(0, count)) {
      out = out * 10 + (c - '0');
    }
    text.remove_prefix(count);
    return true;
  };
  const bool negative = absl::ConsumePrefix(&text, "-");
  int32_t year = 0;
  int32_t month = 0;
  int32_t day = 1;
  if (!digits(4, year) || text.empty()) {
    return {};
  }
  const bool slash = text.front() == '/';
  const std::string_view separator = slash ? "/" : "-";
  if ((slash && negative) || !absl::ConsumePrefix(&text, separator) ||
      !digits(2, month)) {
    return {};
  }
  const bool has_day = absl::ConsumePrefix(&text, separator);
  if ((slash && !has_day) || (has_day && !digits(2, day))) {
    return {};
  }
  year = negative ? -year : year;
  if (!duckdb::Date::IsValid(year, month, day)) {
    return {};
  }
  int32_t hour = 0;
  int32_t minute = 0;
  int32_t second = 0;
  int32_t micros = 0;
  int32_t offset = 0;
  if (!text.empty()) {
    if (!has_day || !absl::ConsumePrefix(&text, slash ? " " : "T")) {
      return {};
    }
    if (slash || !text.empty()) {
      if (!digits(2, hour)) {
        return {};
      }
      const bool has_minute = absl::ConsumePrefix(&text, ":");
      if (has_minute && !digits(2, minute)) {
        return {};
      }
      const bool has_second = has_minute && absl::ConsumePrefix(&text, ":");
      if ((slash && !has_second) || (has_second && !digits(2, second))) {
        return {};
      }
      if (has_second && !slash &&
          (absl::ConsumePrefix(&text, ".") ||
           absl::ConsumePrefix(&text, ","))) {
        constexpr size_t kMaxFraction = 9;
        size_t given = 0;
        for (int32_t digit = 0; given < kMaxFraction && digits(1, digit);
             ++given) {
          if (given < 6) {
            micros = micros * 10 + digit;
          }
        }
        if (given == 0) {
          return {};
        }
        for (; given < 6; ++given) {
          micros *= 10;
        }
      }
      if (!slash && !absl::ConsumePrefix(&text, "Z") && !text.empty()) {
        const bool west = text.front() == '-';
        int32_t hours = 0;
        int32_t minutes = 0;
        if ((!west && text.front() != '+') ||
            (text.remove_prefix(1), !digits(2, hours))) {
          return {};
        }
        if (!text.empty()) {
          absl::ConsumePrefix(&text, ":");
          if (!digits(2, minutes)) {
            return {};
          }
        }
        offset = hours * 60 + minutes;
        if (minutes > 59 || offset > 18 * 60) {
          return {};
        }
        offset = west ? -offset : offset;
      }
    }
  }
  if (!text.empty() || hour > 23 || minute > 59 || second > 59) {
    return {};
  }
  const auto local = duckdb::Timestamp::FromDatetime(
    duckdb::Date::FromDate(year, month, day),
    duckdb::Time::FromTime(hour, minute, second, micros));
  return {.form = slash ? OldForm::Slash : OldForm::Iso,
          .value = duckdb::timestamp_t{
            local.value - offset * duckdb::Interval::MICROS_PER_MINUTE}};
}

bool ReadOldDate(std::string_view text, duckdb::timestamp_t& out) {
  bool has_offset = false;
  duckdb::string_t zone{nullptr, 0};
  if (duckdb::Timestamp::TryConvertTimestampTZ(
        text.data(), text.size(), out, /*use_offset=*/true, has_offset, zone) ==
      duckdb::TimestampCastResult::SUCCESS) [[likely]] {
    return zone.GetSize() == 0;
  }
  const auto date = ParseOldDate(text);
  out = date.value;
  return date.form != OldForm::None;
}

bool ReadOption(const Option& option, std::string_view text, Fields& fields,
                duckdb::timestamp_t& out) {
  switch (option.kind) {
    case Option::Kind::Iso:
      return ReadIso(text, fields) && ToInstant(fields, out);
    case Option::Kind::Old:
      return ReadOldDate(text, out);
    case Option::Kind::EpochMillis:
      return ReadEpoch(text, Interval::MICROS_PER_MSEC, fields.step, out);
    case Option::Kind::EpochSecond:
      return ReadEpoch(text, Interval::MICROS_PER_SEC, fields.step, out);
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
  {"basic_date_time", "yyyyMMdd'T'HHmmss.SSSXX"},
  {"basic_date_time_no_millis", "yyyyMMdd'T'HHmmssXX"},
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
  {"strict_date_optional_time_nanos", "yyyy[-MM[-dd['T'HH:mm:ss[F][O]]]]"},
  {"strict_date_time", "yyyy-MM-dd'T'HH:mm:ss[F]O"},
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

// `named` patterns also have F and O.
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

EsDate WholeStep(duckdb::timestamp_t value, int64_t step) {
  return {value, duckdb::timestamp_t{value.value + step - 1}};
}

}  // namespace

std::optional<EsDate> EsDateFromEpochMs(int64_t ms) {
  duckdb::timestamp_t value;
  if (!duckdb::Timestamp::TryFromEpochUnits(ms, Interval::MICROS_PER_MSEC,
                                            value.value)) {
    return std::nullopt;
  }
  return WholeStep(value, Interval::MICROS_PER_MSEC);
}

EsDateFormat::EsDateFormat(std::string_view format) {
  for (const std::string_view option :
       absl::StrSplit(format.empty() ? kEsDateFormat : format, "||")) {
    _options.push_back(ParseOption(option));
  }
}

std::optional<EsDateFormat> EsDateFormat::OfField(std::string_view format,
                                                  bool old_index) {
  if (old_index && (format.empty() || format == kEsSlashDateFormat)) {
    EsDateFormat result;
    result._options.push_back({.kind = Option::Kind::Old});
    return result;
  }
  return format.empty() ? std::nullopt : std::optional{EsDateFormat{format}};
}

bool EsDateFormat::IsOld() const {
  return _options.front().kind == Option::Kind::Old;
}

bool EsDateFormat::Read(std::string_view text, duckdb::timestamp_t& out) const {
  return absl::c_any_of(_options, [&](const Option& option) {
    Fields fields;
    return ReadOption(option, text, fields, out);
  });
}

std::optional<EsDate> EsDateFormat::ReadQuery(std::string_view text) const {
  for (const auto& option : _options) {
    Fields fields;
    if (duckdb::timestamp_t value; ReadOption(option, text, fields, value)) {
      return WholeStep(duckdb::timestamp_t{FloorMillis(value.value)},
                       fields.step);
    }
  }
  return std::nullopt;
}

std::string EsDateFormat::Write(duckdb::timestamp_t value) const {
  const auto& option = _options.front();
  const auto micros = FloorMillis(value.value);
  const auto ms = micros / Interval::MICROS_PER_MSEC;
  if (option.kind == Option::Kind::EpochMillis) {
    return absl::StrCat(ms);
  }
  duckdb::date_t date;
  duckdb::dtime_t time;
  duckdb::Timestamp::Convert(duckdb::timestamp_t{micros}, date, time);
  int32_t year = 0;
  int32_t month = 0;
  int32_t day = 0;
  duckdb::Date::Convert(date, year, month, day);
  int32_t hour = 0;
  int32_t minute = 0;
  int32_t second = 0;
  int32_t fraction = 0;
  duckdb::Time::Convert(time, hour, minute, second, fraction);
  if (option.kind == Option::Kind::EpochSecond) {
    auto text =
      absl::StrFormat("%d.%03d", (micros - fraction) / Interval::MICROS_PER_SEC,
                      fraction / Interval::MICROS_PER_MSEC);
    while (text.ends_with('0')) {
      text.pop_back();
    }
    if (text.ends_with('.')) {
      text.pop_back();
    }
    return text;
  }
  if (option.kind == Option::Kind::Iso) {
    return absl::StrFormat("%04d-%02d-%02dT%02d:%02d:%02d.%03dZ", year, month,
                           day, hour, minute, second,
                           fraction / Interval::MICROS_PER_MSEC);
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
        absl::StrAppendFormat(&text, ".%03d",
                              fraction / Interval::MICROS_PER_MSEC);
        break;
      case 'S':
        absl::StrAppend(
          &text, absl::StrFormat("%06d000", fraction).substr(0, piece.max));
        break;
      case '[':
      case ']':
        break;
      default:
        absl::StrAppend(&text, piece.max != 0      ? "Z"
                               : piece.kind == 'C' ? "+00:00"
                               : piece.kind == 'X' ? "+00"
                                                   : "+0000");
    }
  }
  return text;
}

bool ReadEsDate(std::string_view text, duckdb::timestamp_t& out) {
  Fields fields;
  if (ReadIso(text, fields)) [[likely]] {
    return ToInstant(fields, out);
  }
  return ReadEpoch(text, Interval::MICROS_PER_MSEC, fields.step, out);
}

std::optional<std::string_view> DetectEsDate(std::string_view text,
                                             bool old_index) {
  if (old_index) {
    const auto form = ParseOldDate(text).form;
    return form == OldForm::None    ? std::nullopt
           : form == OldForm::Slash ? std::optional{kEsSlashDateFormat}
                                    : std::optional{std::string_view{}};
  }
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
