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
#include <iresearch/icu/datetime/timezone.hpp>
#include <memory>
#include <optional>
#include <string>
#include <string_view>

#include "network/http/es/json_value.hpp"

namespace sdb::network::http::es {

// The buckets of a histogram or date_histogram. SQL groups by a key that has no
// gaps to the next one but those of the documents: for a number how many
// intervals it is from the offset, for a date the start of the bucket as a
// clock in the zone shows it. Dates are in milliseconds since 1970.
struct Histogram {
  // Of a number, 0 = of a date.
  double interval = 0;
  double offset = 0;

  std::string unit;   // of date_trunc, empty = only `step`
  int64_t step = 0;   // 0 = as long as the unit is
  int64_t shift = 0;  // the `offset` of a date
  std::shared_ptr<const duckdb::datetime::TimeZone> zone;  // null = UTC

  // The extended_bounds, as values.
  std::optional<double> least;
  std::optional<double> most;

  std::string KeySql(std::string_view value) const;
  double KeyOf(double value) const;
  double Next(double key) const;
  // What the answer calls the key.
  double Start(double key) const;
  int64_t OffsetAt(int64_t millis) const;

 private:
  bool HasFixedOffset() const;
  // An hour that the zone has twice is two buckets, so the key is in UTC.
  bool InUtc() const;
  int64_t Truncate(int64_t millis) const;
};

void ReadCalendarInterval(std::string_view text, Histogram& out);
void ReadFixedInterval(std::string_view text, Histogram& out);
// "+6h", or milliseconds.
int64_t ReadDateOffset(JsonValue value);
std::shared_ptr<const duckdb::datetime::TimeZone> ReadZone(JsonValue value);

}  // namespace sdb::network::http::es
