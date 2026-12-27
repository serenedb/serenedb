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
#include "network/http/es/histogram.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>
#include <absl/strings/match.h>
#include <absl/strings/numbers.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/strip.h>

#include <cmath>
#include <iresearch/common/operator/date_trunc_operators.hpp>
#include <iresearch/common/types/date.hpp>
#include <iresearch/common/types/interval.hpp>

#include "connector/functions/es_date_math.hpp"
#include "connector/functions/es_number.hpp"
#include "network/http/es/common.hpp"

namespace sdb::network::http::es {
namespace {

using duckdb::DateTrunc;
using duckdb::Interval;

constexpr int64_t kSecond = Interval::MSECS_PER_SEC;
constexpr int64_t kMinute = Interval::SECS_PER_MINUTE * kSecond;
constexpr int64_t kHour = Interval::MINS_PER_HOUR * kMinute;
constexpr int64_t kDay = Interval::HOURS_PER_DAY * kHour;

std::string MillisSql(int64_t millis) {
  return absl::StrCat("INTERVAL '", millis, " milliseconds'");
}

// "90d" in milliseconds, nullopt = it is no time.
std::optional<int64_t> ReadTime(std::string_view text) {
  struct Unit {
    std::string_view name;
    int64_t millis;
  };
  static constexpr Unit kUnits[] = {
    {"ms", 1}, {"s", kSecond}, {"m", kMinute}, {"h", kHour}, {"d", kDay},
  };
  const auto digits =
    absl::c_find_if_not(text, absl::ascii_isdigit) - text.begin();
  const auto unit = absl::c_find_if(
    kUnits, [&](const Unit& each) { return text.substr(digits) == each.name; });
  int32_t count = 0;
  if (unit == std::end(kUnits) ||
      !absl::SimpleAtoi(text.substr(0, digits), &count)) {
    return std::nullopt;
  }
  return count * unit->millis;
}

[[noreturn]] void FailTime(std::string_view text) {
  Fail(absl::StrCat("failed to parse [", text,
                    "] as a time value: unit is missing or unrecognized"));
}

}  // namespace

bool Histogram::HasFixedOffset() const {
  return !zone || zone->GetId() == "UTC" || zone->GetId().starts_with("GMT");
}

bool Histogram::InUtc() const {
  return step != 0 && step <= kHour && !HasFixedOffset();
}

int64_t Histogram::OffsetAt(int64_t millis) const {
  int32_t raw = 0;
  int32_t dst = 0;
  if (zone) {
    zone->GetOffset(millis, raw, dst);
  }
  return raw + dst;
}

std::string Histogram::KeySql(std::string_view value) const {
  if (interval != 0) {
    return absl::StrCat("floor((", value, "::DOUBLE - ",
                        connector::EsShortText(offset), ") / ",
                        connector::EsShortText(interval), "::DOUBLE)");
  }
  const auto moment =
    shift == 0 ? std::string{value}
               : absl::StrCat("(", value, " - ", MillisSql(shift), ")");
  const auto local = [&] {
    if (!HasFixedOffset()) {
      return absl::StrCat("timezone(", SqlLiteral(zone->GetId()),
                          ", timezone('UTC', ", moment, "))");
    }
    const auto ahead = OffsetAt(0);
    return ahead == 0 ? moment
                      : absl::StrCat("(", moment, " + ", MillisSql(ahead), ")");
  }();
  const auto start = unit.empty()
                       ? absl::StrCat("time_bucket(", MillisSql(step), ", ",
                                      local, ", TIMESTAMP '1970-01-01')")
                       : absl::StrCat("date_trunc('", unit, "', ", local, ")");
  return InUtc() ? absl::StrCat("(", moment, " - (", local, " - ", start, "))")
                 : start;
}

int64_t Histogram::Truncate(int64_t millis) const {
  if (step != 0) {
    return millis - DateTrunc::FloorMod(millis, step);
  }
  const auto day = static_cast<int32_t>(DateTrunc::FloorDiv(millis, kDay));
  return kDay * (unit == "week"      ? DateTrunc::WeekOperator::Days(day)
                 : unit == "month"   ? DateTrunc::MonthOperator::Days(day)
                 : unit == "quarter" ? DateTrunc::QuarterOperator::Days(day)
                                     : DateTrunc::YearOperator::Days(day));
}

double Histogram::KeyOf(double value) const {
  if (interval != 0) {
    return std::floor((value - offset) / interval);
  }
  const auto moment = static_cast<int64_t>(value) - shift;
  const auto ahead = OffsetAt(moment);
  const auto start = Truncate(moment + ahead);
  return static_cast<double>(InUtc() ? start - ahead : start);
}

double Histogram::Next(double key) const {
  if (interval != 0) {
    return key + 1;
  }
  if (step != 0) {
    return key + static_cast<double>(step);
  }
  const auto day = static_cast<int32_t>(static_cast<int64_t>(key) / kDay);
  const int32_t months = unit == "week"      ? 0
                         : unit == "month"   ? 1
                         : unit == "quarter" ? Interval::MONTHS_PER_QUARTER
                                             : Interval::MONTHS_PER_YEAR;
  const int32_t days = months == 0 ? Interval::DAYS_PER_WEEK : 0;
  return static_cast<double>(
    kDay * Interval::Add(duckdb::date_t{day}, {months, days, 0}).days);
}

double Histogram::Start(double key) const {
  if (interval != 0) {
    return key * interval + offset;
  }
  const auto millis = static_cast<int64_t>(key);
  return static_cast<double>(
    (zone && !InUtc() ? connector::EsInstant(millis, *zone) : millis) + shift);
}

void ReadCalendarInterval(std::string_view text, Histogram& out) {
  struct Unit {
    std::string_view name;
    std::string_view symbol;
    int64_t step;
  };
  static constexpr Unit kUnits[] = {
    {"second", "1s", kSecond}, {"minute", "1m", kMinute}, {"hour", "1h", kHour},
    {"day", "1d", kDay},       {"week", "1w", 0},         {"month", "1M", 0},
    {"quarter", "1q", 0},      {"year", "1y", 0},
  };
  const auto unit = absl::c_find_if(kUnits, [&](const Unit& each) {
    return text == each.name || text == each.symbol;
  });
  if (unit == std::end(kUnits)) {
    Fail(absl::StrCat("The supplied interval [", text,
                      "] could not be parsed as a calendar interval."));
  }
  out.unit = unit->name;
  out.step = unit->step;
}

void ReadFixedInterval(std::string_view text, Histogram& out) {
  const auto step = ReadTime(text);
  if (!step) {
    FailTime(text);
  }
  if (*step == 0) {
    Fail("Zero or negative time interval not supported");
  }
  out.step = *step;
}

int64_t ReadDateOffset(JsonValue value) {
  if (Type(value, "offset") == simdjson::ondemand::json_type::number) {
    return Int(value, "offset");
  }
  const auto text = String(value, "offset");
  std::string_view time = text;
  const bool negative = absl::ConsumePrefix(&time, "-");
  if (!negative) {
    absl::ConsumePrefix(&time, "+");
  }
  const auto millis = ReadTime(time);
  if (!millis) {
    FailTime(text);
  }
  return negative ? -*millis : *millis;
}

std::shared_ptr<const duckdb::datetime::TimeZone> ReadZone(JsonValue value) {
  auto text = Text(value, "time_zone");
  // A number is in hours.
  if (absl::ascii_isdigit(text.empty() ? '\0' : text.front())) {
    text.insert(text.begin(), '+');
  }
  auto zone = connector::ReadEsTimeZone(text);
  if (!zone) {
    Fail(zone.error());
  }
  return *std::move(zone);
}

}  // namespace sdb::network::http::es
