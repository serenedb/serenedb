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

#include "connector/functions/es_date_math.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>
#include <absl/strings/match.h>
#include <absl/strings/numbers.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/strip.h>
#include <absl/time/clock.h>
#include <absl/time/time.h>

#include <iresearch/common/operator/date_trunc_operators.hpp>
#include <iresearch/common/types/date.hpp>
#include <iresearch/common/types/interval.hpp>

namespace sdb::connector {
namespace {

using duckdb::DateTrunc;
using duckdb::Interval;
using duckdb::datetime::TimeZone;

constexpr int64_t kSecond = Interval::MSECS_PER_SEC;
constexpr int64_t kMinute = Interval::SECS_PER_MINUTE * kSecond;
constexpr int64_t kHour = Interval::MINS_PER_HOUR * kMinute;
constexpr int64_t kDay = Interval::HOURS_PER_DAY * kHour;

constexpr std::string_view kNow = "now";

struct Instant {
  int64_t millis;
  int32_t nanos = 0;  // after the millisecond
};

int64_t OffsetAt(int64_t millis, const TimeZone* zone) {
  int32_t raw = 0;
  int32_t dst = 0;
  if (zone) {
    zone->GetOffset(millis, raw, dst);
  }
  return raw + dst;
}

// A step of days or more keeps the time on the clock, and the offset too where
// the zone has the time twice.
int64_t AtLocal(int64_t local, int64_t offset, const TimeZone* zone) {
  const auto millis = local - offset;
  return OffsetAt(millis, zone) == offset ? millis : EsInstant(local, *zone);
}

int64_t RoundDays(char unit, int64_t days) {
  const auto day = static_cast<int32_t>(days);
  switch (unit) {
    case 'w':
      return DateTrunc::WeekOperator::Days(day);
    case 'M':
      return DateTrunc::MonthOperator::Days(day);
    case 'y':
      return DateTrunc::YearOperator::Days(day);
    default:
      return days;
  }
}

// False = the result is out of range.
bool AddDays(char unit, int64_t count, int64_t& days) {
  if (unit == 'd' || unit == 'w') {
    days += count * (unit == 'w' ? Interval::DAYS_PER_WEEK : 1);
    return true;
  }
  constexpr int64_t kMaxMonths = 300'000 * Interval::MONTHS_PER_YEAR;
  const auto months = count * (unit == 'y' ? Interval::MONTHS_PER_YEAR : 1);
  if (std::abs(months) > kMaxMonths) {
    return false;
  }
  days = Interval::Add(duckdb::date_t{static_cast<int32_t>(days)},
                       {static_cast<int32_t>(months), 0, 0})
           .days;
  return true;
}

int64_t LengthOf(char unit) {
  return unit == 's' ? kSecond : unit == 'm' ? kMinute : kHour;
}

// up = rounds to the last millisecond instead of the first.
std::expected<Instant, std::string> Apply(std::string_view steps, Instant from,
                                          bool up, const TimeZone* zone) {
  constexpr int64_t kMaxDays = 100'000'000;
  auto [millis, nanos] = from;
  const auto fail = [&](auto... reason) {
    return std::unexpected{absl::StrCat(reason..., " [", steps, "]")};
  };
  for (auto rest = steps; !rest.empty(); rest.remove_prefix(1)) {
    const char op = rest.front();
    if (op != '/' && op != '+' && op != '-') {
      return fail("operator not supported for date math");
    }
    rest.remove_prefix(1);
    const auto digits = rest.substr(
      0, absl::c_find_if_not(rest, absl::ascii_isdigit) - rest.begin());
    rest.remove_prefix(digits.size());
    if (rest.empty()) {
      return fail("truncated date math");
    }
    int32_t number = 1;
    if (!digits.empty() && !absl::SimpleAtoi(digits, &number)) {
      return fail("invalid number in date math");
    }
    const bool rounds = op == '/';
    if (rounds && number != 1) {
      return fail("rounding `/` can only be used on single unit types");
    }
    const char unit = rest.front() == 'H' ? 'h' : rest.front();
    if (!absl::StrContains("yMwdhms", unit)) {
      return fail("unit [", std::string_view{&unit, 1},
                  "] not supported for date math");
    }
    const auto count = op == '-' ? -int64_t{number} : number;
    const auto offset = OffsetAt(millis, zone);
    const auto local = millis + offset;
    bool fits = true;
    if (absl::StrContains("hms", unit)) {
      const auto length = LengthOf(unit);
      millis += rounds ? (up ? length : 0) - DateTrunc::FloorMod(local, length)
                       : count * length;
    } else {
      auto days = DateTrunc::FloorDiv(local, kDay);
      if (rounds) {
        days = RoundDays(unit, days);
      }
      if (!rounds || up) {
        fits = AddDays(unit, count, days);
      }
      if (fits && std::abs(days) < kMaxDays) {
        const auto time = rounds ? 0 : DateTrunc::FloorMod(local, kDay);
        millis = AtLocal(days * kDay + time, offset, zone);
      } else {
        fits = false;
      }
    }
    if (rounds) {
      nanos = 0;
      millis -= up;
    }
    if (!fits || std::abs(millis) >= kMaxDays * kDay) {
      return fail("the date is out of range after the date math");
    }
  }
  return Instant{millis, nanos};
}

struct Math {
  std::string_view base;
  std::string_view steps;
};

// nullopt = the text is a date without math.
std::optional<Math> SplitMath(std::string_view text) {
  if (text.starts_with(kNow)) {
    return Math{kNow, text.substr(kNow.size())};
  }
  const auto split = text.find("||");
  if (split == std::string_view::npos) {
    return std::nullopt;
  }
  return Math{text.substr(0, split), text.substr(split + 2)};
}

// read gives the date of a text in the format, make one of two instants.
template<typename Date>
std::expected<Date, std::string> ReadQueryDate(std::string_view text,
                                               std::string_view format,
                                               const EsDateContext& context,
                                               auto read, auto from,
                                               auto make) {
  const auto math = SplitMath(text);
  const auto base = math ? math->base : text;
  Instant start{};
  if (math && base == kNow) {
    start.millis = context.clock ? context.clock->Now() : 0;
  } else {
    if (format.empty()) {
      format = kEsDateFormat;
    }
    const std::optional<Date> date =
      (EsDateFormat{format}.*read)(base, context.zone);
    if (!date) {
      return std::unexpected{
        base.empty() ? std::string{"cannot parse empty datetime"}
                     : absl::StrCat("failed to parse date field [", base,
                                    "] with format [", format, "]")};
    }
    if (!math) {
      return *date;
    }
    start = from(*date);
  }
  const auto first = Apply(math->steps, start, /*up=*/false, context.zone);
  if (!first) {
    return std::unexpected{first.error()};
  }
  const auto last = Apply(math->steps, start, /*up=*/true, context.zone);
  if (!last) {
    return std::unexpected{last.error()};
  }
  return make(*first, *last);
}

}  // namespace

int64_t EsClock::Now() {
  if (!_now) {
    _now = absl::ToUnixMillis(absl::Now());
  }
  return *_now;
}

std::expected<std::unique_ptr<TimeZone>, std::string> ReadEsTimeZone(
  std::string_view text) {
  constexpr int32_t kMaxOffset = 18 * kHour;
  auto offset = text;
  if (!absl::ConsumePrefix(&offset, "UTC") &&
      !absl::ConsumePrefix(&offset, "GMT")) {
    absl::ConsumePrefix(&offset, "UT");
  }
  auto zone = offset.starts_with('+') || offset.starts_with('-')
                ? TimeZone::TryCreate(absl::StrCat("GMT", offset))
                : TimeZone::TryCreate(text == "Z" ? "UTC" : text);
  if (!zone) {
    return std::unexpected{absl::StrCat("Unknown time-zone ID: ", text)};
  }
  if (offset.size() != text.size() || text.starts_with('+') ||
      text.starts_with('-')) {
    if (std::abs(OffsetAt(0, zone.get())) > kMaxOffset) {
      return std::unexpected{absl::StrCat(
        "Zone offset not in valid range: -18:00 to +18:00: ", text)};
    }
  }
  return zone;
}

std::expected<EsDate, std::string> ReadEsQueryDate(
  std::string_view text, std::string_view format,
  const EsDateContext& context) {
  constexpr auto kMicros = Interval::MICROS_PER_MSEC;
  return ReadQueryDate<EsDate>(
    text, format, context, &EsDateFormat::ReadQuery,
    [](const EsDate& date) {
      return Instant{DateTrunc::FloorDiv(date.first.value, kMicros)};
    },
    [](const Instant& first, const Instant& last) {
      return EsDate{
        duckdb::timestamp_t{first.millis * kMicros},
        duckdb::timestamp_t{last.millis * kMicros + kMicros - 1},
      };
    });
}

std::expected<EsNanos, std::string> ReadEsQueryNanos(
  std::string_view text, std::string_view format,
  const EsDateContext& context) {
  constexpr auto kNanos = Interval::NANOS_PER_MSEC;
  return ReadQueryDate<EsNanos>(
    text, format, context, &EsDateFormat::ReadNanos,
    [](const EsNanos& date) {
      auto nanos = static_cast<int64_t>(date.first % kNanos);
      nanos += nanos < 0 ? kNanos : 0;
      return Instant{static_cast<int64_t>((date.first - nanos) / kNanos),
                     static_cast<int32_t>(nanos)};
    },
    [](const Instant& first, const Instant& last) {
      const auto nanos = [](const Instant& at) {
        return absl::int128{at.millis} * kNanos + at.nanos;
      };
      return EsNanos{nanos(first), nanos(last)};
    });
}

}  // namespace sdb::connector
